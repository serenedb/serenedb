#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/role_entry.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/catalog/role_graph.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_foreign_server_info.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

static idx_t GranteeId(Binder &binder, const RoleSpec &grantee) {
	return grantee.IsPublic() ? ACL_ID_PUBLIC : binder.BindRole(grantee)->oid;
}

static bool GrantsPublicAnOption(const AlterPermissionsInfo &info) {
	SDB_IF_FAILURE("public_grant_option_unchecked") {
		return false;
	}
	return info.with_grant_option && !info.revoke && absl::c_linear_search(info.grantee_ids, ACL_ID_PUBLIC);
}

static void WarnUngranted(ClientContext &context, const AlterPermissionsInfo &info, AclMode requested,
                          AclMode grantable, bool all, std::string_view object) {
	const auto applied = requested & grantable;
	if (requested == AclMode::NoRights || applied == requested || (all && applied != AclMode::NoRights)) {
		return;
	}
	const auto amount = applied == AclMode::NoRights ? "no" : "not all";
	if (info.revoke) {
		context.WarnUser(absl::StrCat(amount, " privileges could be revoked for ", object), "PRIVILEGE_NOT_REVOKED");
	} else {
		context.WarnUser(absl::StrCat(amount, " privileges were granted for ", object), "PRIVILEGE_NOT_GRANTED");
	}
}

static const Permissions &TargetPermissions(idx_t overload_oid, CatalogEntry &target) {
	if (overload_oid) {
		auto &macro = target.Cast<MacroCatalogEntry>();
		return macro.OverloadPermissions(*macro.FindOverload(overload_oid));
	}
	return target.permissions;
}

struct RelationColumn {
	std::reference_wrapper<const Identifier> name;
	std::span<const AclItem> acl;
};

static void RequireGrantable(Binder &binder, const AlterPermissionsInfo &info, const ObjectReference &object,
                             const RoleAccess &role, CatalogEntry &entry) {
	auto &context = binder.context;
	auto &permissions = TargetPermissions(object.overload_oid, entry);
	const auto owner = permissions.owner;
	const bool checked = !Check<AclMode::Own>(context, role, {entry, permissions});
	std::vector<AclItem> defaults;
	std::span<const AclItem> stored = permissions.acl;
	if (checked && permissions.UsesDefaultAcl()) {
		defaults = Permissions::AclDefault(ObjectKindOf(object.type).acl_class, owner);
		stored = defaults;
	}
	auto &name = entry.name.GetIdentifierName();
	if (checked && info.privileges != AclMode::NoRights) {
		const auto options = BestGrantor(info.grantors, owner, info.privileges, stored).options;
		if (options == AclMode::NoRights) {
			const StatementNaming naming {ObjectKindOf(object.type).noun, {&entry.name, 1}};
			Check(context, role, {entry, permissions}, ObjectKindOf(object.type).privileges | AclMode::Any)
			    .Require(naming);
		}
		WarnUngranted(context, info, info.privileges, options, info.privileges == ObjectKindOf(object.type).privileges,
		              absl::StrCat("\"", name, "\""));
	}
	const auto implied = info.revoke ? info.privileges & ACL_COLUMN_PRIVILEGES : AclMode::NoRights;
	if ((entry.type != CatalogType::TABLE_ENTRY && entry.type != CatalogType::VIEW_ENTRY) ||
	    (info.column_privileges.empty() && (!checked || implied == AclMode::NoRights))) {
		return;
	}
	std::vector<RelationColumn> columns;
	if (entry.type == CatalogType::TABLE_ENTRY) {
		for (auto &column : entry.Cast<TableCatalogEntry>().GetColumns().Logical()) {
			columns.push_back({column.Name(), column.Acl()});
		}
	} else {
		auto &view = entry.Cast<ViewCatalogEntry>();
		view.BindView(context);
		auto column_info = view.GetColumnInfo();
		for (idx_t i = 0; i < column_info->names.size(); i++) {
			auto &column = i < view.aliases.size() ? view.aliases[i] : column_info->names[i];
			columns.push_back({column, FindColumnAcl(view.column_acls, column)});
		}
	}
	for (auto &privilege : info.column_privileges) {
		if (absl::c_none_of(columns,
		                    [&](const RelationColumn &column) { return column.name.get() == privilege.column; })) {
			throw CatalogException("column \"%s\" of relation \"%s\" does not exist",
			                       privilege.column.GetIdentifierName(), name);
		}
	}
	if (!checked) {
		return;
	}
	for (idx_t i = 0; i < columns.size(); i++) {
		auto &column = columns[i];
		auto requested = implied;
		for (auto &privilege : info.column_privileges) {
			if (privilege.column == column.name.get()) {
				requested |= privilege.privileges & ACL_COLUMN_PRIVILEGES;
			}
		}
		if (requested == AclMode::NoRights) {
			continue;
		}
		auto &column_name = column.name.get().GetIdentifierName();
		const auto options = BestGrantor(info.grantors, owner, requested, stored, column.acl).options;
		const LogicalIndex index(i);
		if (options == AclMode::NoRights && !Check<ACL_COLUMN_PRIVILEGES | AclMode::Any>(context, role, entry) &&
		    !Check<ACL_COLUMN_PRIVILEGES | AclMode::Any>(context, role, PrivilegeTarget::Columns(entry, {&index, 1}))) {
			throw PermissionException("permission denied for column \"%s\" of relation \"%s\"", column_name, name);
		}
		WarnUngranted(context, info, requested, options, requested == ACL_COLUMN_PRIVILEGES,
		              absl::StrCat("column \"", column_name, "\" of relation \"", name, "\""));
	}
}

static optional_ptr<CatalogEntry> OwnedRelationOfOtherKind(Binder &binder, CatalogType declared,
                                                           const QualifiedName &name) {
	if (declared == CatalogType::TABLE_ENTRY) {
		return binder.GetCatalogEntry(AclMode::Own, EntryLookupInfo(CatalogType::SEQUENCE_ENTRY, name),
		                              OnEntryNotFound::RETURN_NULL);
	}
	for (const auto kind : RELATION_KINDS) {
		if (kind != declared &&
		    binder.GetCatalogEntry(AclMode::NoRights, EntryLookupInfo(kind, name), OnEntryNotFound::RETURN_NULL)) {
			throw CatalogException(
			    Exception::InitializeExtraInfo("WRONG_OBJECT_TYPE", optional_idx()),
			    absl::StrCat("\"", name.Name().GetIdentifierName(), "\" is not a ", ObjectKindOf(declared).noun));
		}
	}
	return nullptr;
}

static void RefuseGrantOnOtherKind(Binder &binder, CatalogType declared, const QualifiedName &name) {
	const auto exists = [&](CatalogType kind) {
		return kind != declared &&
		       binder.GetCatalogEntry(AclMode::NoRights, EntryLookupInfo(kind, name), OnEntryNotFound::RETURN_NULL);
	};
	auto &relation = name.Name().GetIdentifierName();
	if (declared == CatalogType::PROPERTY_GRAPH_ENTRY) {
		if (absl::c_any_of(RELATION_KINDS, exists)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("\"", relation, "\" is not a property graph"));
		}
		return;
	}
	if (!exists(CatalogType::PROPERTY_GRAPH_ENTRY)) {
		return;
	}
	if (declared == CatalogType::TABLE_ENTRY) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("\"", relation, "\" is a property graph"),
		                ERR_HINT("Use GRANT ... ON PROPERTY GRAPH instead."));
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
	                ERR_MSG("\"", relation, "\" is not a ", ObjectKindOf(declared).noun));
}

static optional_ptr<CatalogEntry> ResolvePermissionsTarget(Binder &binder, const AlterPermissionsInfo &info,
                                                           ObjectReference &object, AclMode relation_use) {
	auto &context = binder.context;
	auto &name = object.name;
	object.type = info.entry_catalog_type;
	if (object.type == CatalogType::SCHEMA_ENTRY) {
		auto &path = name.Path();
		auto schema = binder.EntryRetriever().GetSchema(
		    AclMode::NoRights, path.front(), std::vector<Identifier>(path.begin() + 1, path.end()), info.if_not_found);
		if (!schema) {
			return nullptr;
		}
		object.name = QualifiedName::FromCatalogSchema(
		    schema->ParentCatalog().GetName(),
		    schema->GetParentSchemaPath(schema->ParentCatalog().GetCatalogTransaction(context)), schema->name);
		return schema.get();
	}
	if (IsCatalogLevel(object.type)) {
		auto &entry = *binder.EntryRetriever().GetEntry(AclMode::NoRights, EntryLookupInfo(object.type, name));
		object.name = QualifiedName(entry.ParentCatalog().GetName(), Identifier(), entry.name);
		return &entry;
	}
	optional_ptr<CatalogEntry> entry;
	if (object.type == CatalogType::MACRO_ENTRY) {
		object.include_functions = info.include_functions;
		object.include_procedures = info.include_procedures;
		entry = binder.BindRoutine(name, object, AclMode::NoRights, OnEntryNotFound::THROW_EXCEPTION);
		if (PermissionsOf(*entry).owner == 0) {
			object.overload_oid = 0;
		}
	} else {
		const bool relation = Catalog::InRelationNamespace(object.type);
		const auto use = relation ? relation_use : AclMode::NoRights;
		entry = binder.GetCatalogEntry(use, EntryLookupInfo(object.type, name), OnEntryNotFound::RETURN_NULL);
		if (!entry && relation && !info.new_owner.empty()) {
			entry = OwnedRelationOfOtherKind(binder, object.type, name);
		}
		if (!entry && relation && info.new_owner.empty()) {
			RefuseGrantOnOtherKind(binder, object.type, name);
		}
	}
	if (!entry) {
		if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
			return nullptr;
		}
		throw CatalogException::MissingEntry(EntryLookupInfo(object.type, name), "");
	}
	if (object.type == CatalogType::VIEW_ENTRY && entry->type != CatalogType::VIEW_ENTRY) {
		throw CatalogException(Exception::InitializeExtraInfo("WRONG_OBJECT_TYPE", optional_idx()),
		                       absl::StrCat("\"", name.Name().GetIdentifierName(), "\" is not a view"));
	}
	if (info.is_domain && !entry->Cast<TypeCatalogEntry>().IsDomain()) {
		throw BinderException("%s is not a domain", entry->name.GetIdentifierName());
	}
	object.type = entry->type == CatalogType::VIEW_ENTRY ? CatalogType::TABLE_ENTRY : entry->type;
	object.name = QualifiedName::FromCatalogSchema(
	    entry->ParentCatalog().GetName(),
	    entry->ParentSchemaPath(entry->ParentCatalog().GetCatalogTransaction(context)), entry->name);
	return entry;
}

static void RefuseOwnedSequence(ClientContext &context, CatalogEntry &sequence) {
	auto &catalog = sequence.ParentCatalog();
	auto table = catalog.OwnerOf(catalog.GetCatalogTransaction(context), sequence);
	if (!table) {
		return;
	}
	auto &name = sequence.name.GetIdentifierName();
	throw NotImplementedException(
	    irs::containers::NodeHashMap<std::string, std::string> {{"detail", absl::StrCat("Sequence \"", name, "\" is linked to table \"",
	                                                           table->name.GetIdentifierName(), "\".")}},
	    absl::StrCat("cannot change owner of sequence \"", name, "\""));
}

static std::vector<idx_t> GrantorRoles(ClientContext &context, const RoleAccess &acting, std::string_view database) {
	if (acting.is_superuser) {
		return {};
	}
	auto snapshot = context.security.SnapshotIn(database);
	return snapshot ? snapshot->InheritedRoles(acting.role) : std::vector<idx_t> {acting.role};
}

static const RoleAccess &GrantingRole(Binder &binder, const AlterPermissionsInfo &info) {
	auto &role = binder.CheckAs();
	if (auto &roles = binder.context.security.snapshot; !role.IsSystem() && roles && !roles->Access(role.role)) {
		throw CatalogException("role %llu was concurrently dropped", role.role);
	}
	if (info.granted_by.empty()) {
		return role;
	}
	auto &granted_by = *binder.BindRole(info.granted_by);
	if (!Check<AclMode::Usage>(binder.context, role, granted_by)) {
		throw PermissionException("must be member of role \"%s\"", granted_by.name.GetIdentifierName());
	}
	auto &grantor = duckdb::Role(binder.context, granted_by.oid);
	if (grantor.is_superuser && !role.is_superuser) {
		throw BinderException(Exception::InitializeExtraInfo("FEATURE_NOT_SUPPORTED", optional_idx()),
		                      "grantor must be current user");
	}
	return grantor;
}

static const RoleAccess &ResolveGrantors(Binder &binder, AlterPermissionsInfo &info) {
	for (auto &grantee : info.grantees) {
		info.grantee_ids.push_back(GranteeId(binder, grantee));
	}
	auto &role = GrantingRole(binder, info);
	info.best_grantor = true;
	SDB_IF_FAILURE("grant_first_grantor_with_an_option") {
		info.best_grantor = false;
	}
	return role;
}

static std::vector<idx_t> ObjectGrantors(ClientContext &context, const AlterPermissionsInfo &info, const RoleAccess &role,
                                    std::string_view database) {
	auto &acting = context.security.AccessIn(role, database);
	if (info.best_grantor || acting.is_superuser) {
		return GrantorRoles(context, acting, database);
	}
	std::vector<idx_t> grantors {acting.role};
	grantors.insert(grantors.end(), acting.closure.begin(), acting.closure.end());
	return grantors;
}

static void ResolveGrant(Binder &binder, AlterPermissionsInfo &info, const RoleAccess &role, ObjectReference &object) {
	auto &target = *ResolvePermissionsTarget(binder, info, object, AclMode::NoRights);
	Binder::RefuseSystemTablespace(target);
	if (target.internal) {
		throw PermissionException("Cannot alter entry \"%s\" because it is an internal system entry",
		                          target.name.GetIdentifierName());
	}
	if (!role.is_superuser && PermissionsOf(target).owner == 0) {
		throw PermissionException("permission denied for %s %s", ObjectKindOf(object.type).noun,
		                          target.name.GetIdentifierName());
	}
	auto &database = ObjectKindOf(target.type).container == ObjectContainer::CLUSTER
	                     ? ClientData::Get(binder.context).default_database
	                     : target.ParentCatalog().GetName();
	auto grantors = ObjectGrantors(binder.context, info, role, database.GetIdentifierName());
	if (&object != &info.objects.front() && grantors != info.grantors) {
		throw NotImplementedException("GRANT and REVOKE cannot name objects of databases with different grantors");
	}
	info.grantors = std::move(grantors);
	RequireGrantable(binder, info, object, role, target);
	RecordInheritance(binder.context, info, TargetPermissions(object.overload_oid, target), target,
	                  database.GetIdentifierName());
	if (GrantsPublicAnOption(info)) {
		throw Exception({{"error_subtype", "INVALID_GRANT_OPERATION"}}, ExceptionType::INVALID_INPUT,
		                "grant options can only be granted to roles");
	}
}

static void RequireNewOwner(Binder &binder, CatalogEntry &entry, const RoleEntry &new_owner,
                            optional_ptr<const irs::containers::NodeHashSet<idx_t>> reassigned_schemas) {
	auto &role = binder.CheckAs();
	if (role.is_superuser) {
		return;
	}
	auto &context = binder.context;
	if (entry.type == CatalogType::SUBSCRIPTION_ENTRY) {
		entry.ParentCatalog().RequireSubscription(context, role, entry, nullptr);
	}
	if (!reassigned_schemas) {
		Check<AclMode::SetRole>(context, AccessIn(context, role, entry), new_owner).Require();
	}
	const auto container = ObjectKindOf(entry.type).container;
	if (entry.type == CatalogType::DATABASE_ENTRY) {
		Check<StatementRule::AlterDatabaseOwner>(role).Require();
	} else if (entry.type == CatalogType::FOREIGN_SERVER_ENTRY) {
		auto &wrapper =
		    Catalog::GetEntry(NoCheck, context, CatalogType::FOREIGN_DATA_WRAPPER_ENTRY,
		                      QualifiedName(entry.ParentCatalog().GetName(), Identifier(),
		                                    Identifier(entry.GetInfo()->Cast<CreateForeignServerInfo>().fdw_name)));
		Check<AclMode::Usage>(context, duckdb::Role(binder.context, new_owner.oid), wrapper).Require();
	} else if (container == ObjectContainer::DATABASE) {
		binder.EntryRetriever().GetEntry(
		    AclMode::Create,
		    EntryLookupInfo(CatalogType::DATABASE_ENTRY, QualifiedName(entry.ParentCatalog().GetName())),
		    OnEntryNotFound::RETURN_NULL);
		if (entry.type == CatalogType::SCHEMA_ENTRY) {
			binder.RequireParentCreate(entry.Cast<SchemaCatalogEntry>());
		}
	} else if (container == ObjectContainer::SCHEMA &&
	           (!reassigned_schemas ||
	            (!Catalog::InRelationNamespace(entry.type) && entry.type != CatalogType::TYPE_ENTRY))) {
		auto &schema = entry.ParentSchema(context);
		if ((!reassigned_schemas || !reassigned_schemas->count(schema.oid)) &&
		    !Check<AclMode::Create>(context, duckdb::Role(binder.context, new_owner.oid), schema)) {
			throw PermissionException("permission denied for schema %s", schema.name.GetIdentifierName());
		}
	}
}

static bool ResolveOwner(Binder &binder, AlterPermissionsInfo &info, ObjectReference &object) {
	auto &context = binder.context;
	auto target = ResolvePermissionsTarget(binder, info, object, AclMode::Own);
	if (!target) {
		return false;
	}
	auto &entry = *target;
	Binder::RefuseSystemTablespace(entry);
	auto &permissions = TargetPermissions(object.overload_oid, entry);
	auto &new_owner = *binder.BindRole(info.new_owner);
	info.new_owner_id = new_owner.oid;
	auto &role = binder.CheckAs();
	if (info.new_owner_id == permissions.owner) {
		return true;
	}
	if (entry.type == CatalogType::SEQUENCE_ENTRY) {
		RefuseOwnedSequence(context, entry);
	}
	if (!Catalog::InRelationNamespace(entry.type)) {
		Check<AclMode::Own>(context, role, {entry, permissions}).Require();
	}
	RequireNewOwner(binder, entry, new_owner, nullptr);
	return true;
}

static void ResolveDefaultPrivileges(Binder &binder, AlterPermissionsInfo &info) {
	auto &context = binder.context;
	for (auto &grantee : info.grantees) {
		info.grantee_ids.push_back(GranteeId(binder, grantee));
	}
	if (GrantsPublicAnOption(info)) {
		throw Exception({{"error_subtype", "INVALID_GRANT_OPERATION"}}, ExceptionType::INVALID_INPUT,
		                "grant options can only be granted to roles");
	}
	const auto database = DatabaseManager::GetDefaultDatabase(context);
	auto &acting = context.security.AccessIn(binder.CheckAs(), database.GetIdentifierName());
	const auto add_role = [&](idx_t role) {
		if (auto &roles = context.security.snapshot; roles && !roles->Access(role)) {
			throw CatalogException("role %llu was concurrently dropped", role);
		}
		if (!Check<AclMode::Usage>(context, acting, PrivilegeTarget::Role(role))) {
			throw PermissionException("permission denied to change default privileges");
		}
		info.target_roles.push_back(role);
	};
	if (info.for_roles.empty()) {
		add_role(context.security.current_role_id);
	}
	for (auto &for_role : info.for_roles) {
		add_role(binder.BindRole(for_role)->oid);
	}
	if (info.default_schemas.empty()) {
		info.default_scopes.push_back(0);
	}
	for (auto &schema : info.default_schemas) {
		info.default_scopes.push_back(
		    binder.EntryRetriever()
		        .GetSchema(AclMode::NoRights, database, {Identifier(schema)}, OnEntryNotFound::THROW_EXCEPTION)
		        ->oid);
	}
	binder.EntryRetriever().GetEntry(AclMode::NoRights,
	                                 EntryLookupInfo(CatalogType::DATABASE_ENTRY, QualifiedName(database)));
	info.SetQualifiedName(Identifier(), Identifier(), database);
}

static std::vector<idx_t> ResolveOwnedRoles(Binder &binder, const RoleAccess &acting, const std::vector<RoleSpec> &names,
                                       const std::string &action) {
	std::vector<idx_t> result;
	for (auto &name : names) {
		auto &role = *binder.BindRole(name);
		if (!Check<AclMode::Usage>(binder.context, acting, role)) {
			throw PermissionException::WithDetail(
			    absl::StrCat("Only roles with privileges of role \"", role.name.GetIdentifierName(), "\" may ", action,
			                 " objects owned by it."),
			    "permission denied to %s objects", action);
		}
		result.push_back(role.oid);
	}
	return result;
}

static void RefuseBootstrapRole(Binder &binder, const std::vector<idx_t> &roles, const std::string &action) {
	if (absl::c_linear_search(roles, BOOTSTRAP_ROLE_OID)) {
		throw DependencyException("cannot %s owned by role %s because they are required by the database system", action,
		                          binder.RoleName(BOOTSTRAP_ROLE_OID));
	}
}

static void ListReassigned(Binder &binder, AlterOwnedInfo &info, const RoleEntry &new_owner) {
	auto &context = binder.context;
	const auto reassigned = [&](idx_t owner) {
		return owner != info.new_owner_id && absl::c_linear_search(info.role_ids, owner);
	};
	irs::containers::NodeHashSet<idx_t> schemas;
	const auto add = [&](CatalogTransaction transaction, CatalogEntry &entry, idx_t overload) {
		RequireNewOwner(binder, entry, new_owner, schemas);
		if (entry.type == CatalogType::SCHEMA_ENTRY) {
			schemas.insert(entry.oid);
		}
		ObjectReference object(QualifiedName::FromCatalogSchema(
		    entry.ParentCatalog().GetName(), GetSchemaPath(transaction, entry), entry.name));
		object.type = entry.type;
		object.overload_oid = overload;
		info.objects.push_back(std::move(object));
	};
	const auto scan = [&](Catalog &catalog) {
		const auto transaction = catalog.GetCatalogTransaction(context);
		catalog.ScanOwned(transaction, [&](CatalogEntry &entry) {
			AnyRoleReference(entry, [&](const RoleReference &reference) {
				if (reference.use == RoleUse::Owner && !reference.default_acl && reassigned(reference.role)) {
					add(transaction, entry, reference.overload_oid);
				}
				return false;
			});
		});
	};
	scan(Catalog::GetCatalog(context, DatabaseManager::GetDefaultDatabase(context)));
	scan(Catalog::GetSystemCatalog(context));
}

void Binder::ResolveOwned(AlterOwnedInfo &info) {
	const bool drop = info.new_owner.empty();
	const auto database = DatabaseManager::GetDefaultDatabase(context);
	auto &acting = context.security.AccessIn(CheckAs(), database.GetIdentifierName());
	info.role_ids = ResolveOwnedRoles(*this, acting, info.roles, drop ? "drop" : "reassign");
	if (drop) {
		info.grantors = GrantorRoles(context, acting, database.GetIdentifierName());
		RefuseBootstrapRole(*this, info.role_ids, "drop objects");
		return;
	}
	auto &new_owner = *BindRole(info.new_owner);
	Check<AclMode::SetRole>(context, acting, new_owner).Require();
	info.new_owner_id = new_owner.oid;
	RefuseBootstrapRole(*this, info.role_ids, "reassign ownership of objects");
	ListReassigned(*this, info, new_owner);
}

static void ExpandAllInSchema(Binder &binder, AlterPermissionsInfo &grant) {
	const auto kind = grant.entry_catalog_type;
	std::vector<ObjectReference> objects;
	for (auto &listed : grant.objects) {
		const auto name = Binder::ResolveCatalog(binder.EntryRetriever(), listed.name);
		auto &path = name.Path();
		auto &schema = *binder.EntryRetriever().GetSchema(AclMode::NoRights, path.front(),
		                                                  std::vector<Identifier>(path.begin() + 1, path.end()),
		                                                  OnEntryNotFound::THROW_EXCEPTION);
		const CatalogEntryRetriever retriever(binder.context, binder.CheckAs());
		const auto scan = [&](CatalogType type) {
			schema.Scan(binder.context, type, [&](CatalogEntry &entry) {
				if (entry.internal || !retriever.Shows(entry)) {
					return;
				}
				if (kind != CatalogType::MACRO_ENTRY) {
					if (entry.type == kind ||
					    (kind == CatalogType::TABLE_ENTRY && entry.type == CatalogType::VIEW_ENTRY)) {
						objects.push_back(ObjectReference {schema.GetQualifiedName(entry.name)});
					}
					return;
				}
				auto &macro = entry.Cast<MacroCatalogEntry>();
				for (auto &overload : macro.macros) {
					if ((overload->is_procedure ? grant.include_procedures : grant.include_functions) &&
					    retriever.ShowsOverload(macro, *overload)) {
						ObjectReference object(schema.GetQualifiedName(entry.name));
						object.func_parameters = overload->ParameterTypes();
						object.has_func_args = true;
						objects.push_back(std::move(object));
					}
				}
			});
		};
		scan(kind);
		if (kind == CatalogType::MACRO_ENTRY) {
			scan(CatalogType::TABLE_MACRO_ENTRY);
		}
	}
	grant.objects = std::move(objects);
	grant.all_in_schema = false;
}

bool Binder::BindAlterPermissions(AlterPermissionsInfo &info, StatementProperties &properties) {
	if (info.default_objtype != CatalogType::INVALID) {
		ResolveDefaultPrivileges(*this, info);
		return true;
	}
	if (info.all_in_schema) {
		ExpandAllInSchema(*this, info);
	}
	const auto catalog_type = info.entry_catalog_type;
	optional_ptr<const RoleAccess> granting;
	if (info.new_owner.empty()) {
		granting = ResolveGrantors(*this, info);
	}
	for (auto &object : info.objects) {
		if (catalog_type == CatalogType::SCHEMA_ENTRY) {
			object.name = ResolveCatalog(entry_retriever, object.name);
			properties.RegisterDBModify(Catalog::GetCatalog(context, object.name.Path().front()), context,
			                            DatabaseModificationType::ALTER_TABLE);
		} else if (catalog_type != CatalogType::DATABASE_ENTRY && catalog_type != CatalogType::ROLE_ENTRY &&
		           catalog_type != CatalogType::TABLESPACE_ENTRY &&
		           catalog_type != CatalogType::FOREIGN_DATA_WRAPPER_ENTRY) {
			object.name = BindTableName(object.name);
			properties.RegisterDBModify(Catalog::GetCatalog(context, object.name.Catalog()), context,
			                            DatabaseModificationType::ALTER_TABLE);
		}
		if (granting) {
			ResolveGrant(*this, info, *granting, object);
		} else if (!ResolveOwner(*this, info, object)) {
			return false;
		}
	}
	return true;
}

} // namespace duckdb
