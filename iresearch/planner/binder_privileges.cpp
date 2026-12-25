#include "iresearch/planner/binder.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/index_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry_retriever.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/catalog/privileges.hpp"
#include "iresearch/common/extension_type_info.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/parser/parsed_data/create_macro_info.hpp"
#include "iresearch/parser/parsed_data/create_sequence_info.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/planner/table_binding.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

const RoleAccess &Binder::CheckAs() const {
	return acting.unchecked ? RoleAccess::System() : ActsAs();
}

const RoleAccess &Binder::ActsAs() const {
	return acting.privileges ? *acting.privileges : duckdb::Role(context);
}

const RoleAccess &Binder::Role() const {
	return acting.current_user ? *acting.current_user : duckdb::Role(context);
}

optional_idx Binder::BoundRole() const {
	auto &caller = Role();
	return &caller != &duckdb::Role(context) && !caller.IsSystem() ? optional_idx(caller.role) : optional_idx();
}

std::shared_ptr<const std::vector<CatalogSearchEntry>> Binder::BoundSearchPath() const {
	auto &path = entry_retriever.FunctionSearchPath();
	if (!path) {
		return nullptr;
	}
	return std::shared_ptr<const std::vector<CatalogSearchEntry>>(path, &path->GetSetPaths());
}

const RoleAccess &Binder::FunctionBodyRole(optional_idx owner, const CatalogEntry &routine) {
	return owner.IsValid() ? duckdb::Role(context, owner.GetIndex(), routine) : Role();
}

void Binder::BindAsFunctionBody(const RoleAccess &role) {
	acting.lookups = &role;
	if (ActsAs().IsSystem()) {
		return;
	}
	acting.privileges = &role;
	acting.current_user = &role;
}

void Binder::BindUnchecked() {
	acting.unchecked = true;
}

void Binder::BindStoredDefinition() {
	acting.lookups = &RoleAccess::System();
}

void Binder::Execute(const CatalogEntry &function) {
	if (acting.unchecked && PermissionsOf(function).owner) {
		return;
	}
	Check<AclMode::Execute>(context, Role(), function).Require();
}

void Binder::Execute(const MacroCatalogEntry &function, const MacroFunction &overload) {
	if (acting.unchecked && function.OverloadPermissions(overload).owner) {
		return;
	}
	const StatementNaming procedure {"procedure", {&function.name, 1}};
	Check<AclMode::Execute>(context, Role(), function.OverloadTarget(overload))
	    .Require(overload.is_procedure ? &procedure : nullptr);
}

void Binder::RequireIndexCalls(TableCatalogEntry &table, const RelationChecks &checks,
                               optional_ptr<const std::vector<PhysicalIndex>> changed) {
	if (!checks.role) {
		return;
	}
	auto &catalog = table.ParentCatalog();
	auto transaction = catalog.GetCatalogTransaction(context);
	auto &columns = table.GetColumns();
	const auto changes = [&](column_t column) {
		return absl::c_any_of(
		    *changed, [&](PhysicalIndex index) { return columns.GetColumn(index).Logical() == LogicalIndex(column); });
	};
	catalog.ScanIndexes(context, table, [&](IndexCatalogEntry &index) {
		if (changed && !absl::c_any_of(index.column_ids, changes)) {
			return;
		}
		catalog.ScanSubjects(transaction, index, [&](CatalogEntry &subject) {
			if (subject.type != CatalogType::MACRO_ENTRY && subject.type != CatalogType::TABLE_MACRO_ENTRY) {
				return;
			}
			auto &function = subject.Cast<MacroCatalogEntry>();
			for (auto &overload : function.macros) {
				Deny(Check<AclMode::Execute>(context, *checks.role, function.OverloadTarget(*overload)), checks);
			}
		});
	});
}

void Binder::RequirePlacement(Catalog &catalog, const CreateInfo &info, optional_ptr<const CatalogEntry> indexed) {
	if (auto tablespace = catalog.PlacementTablespace(context, info, indexed)) {
		Check<AclMode::Create>(context, context.security.AccessIn(CheckAs(), catalog.GetName().GetIdentifierName()),
		                       *tablespace)
		    .Require();
	}
}

BinderScope::BinderScope(Binder &binder_p)
    : binder(binder_p), acting(binder.acting), binds_function_body(binder.binds_function_body) {
}

BinderScope::~BinderScope() {
	if (caller_path) {
		binder.EntryRetriever().SwapSearchPath(*caller_path);
	}
	binder.acting = acting;
	binder.binds_function_body = binds_function_body;
}

void BinderScope::UseFunctionSearchPath(const std::vector<std::string> &config, const Catalog &catalog) {
	caller_path.emplace(binder.context);
	binder.EntryRetriever().SwapSearchPath(*caller_path);
	binder.UseFunctionSearchPath(config, catalog, *caller_path);
}

static bool SessionCatalog(const Catalog &catalog) {
	return catalog.IsSystemCatalog() || catalog.IsTemporaryCatalog();
}

static bool OtherDatabase(ClientContext &context, const CatalogSearchEntry &entry, const Identifier &database) {
	auto &catalog = entry.GetCatalog();
	return !IsInvalidCatalog(catalog) && catalog != database && !DatabaseManager::Get(context).IsReservedName(catalog);
}

bool Binder::OwnsSearchPath(const std::vector<std::string> &config, const Catalog &catalog, optional_idx owner) {
	const bool anchored =
	    (owner.IsValid() || catalog.IsSereneDBCatalog()) && !SessionCatalog(catalog);
	const bool other_user = owner.IsValid() && owner.GetIndex() != Role().role;
	auto &database = catalog.GetName();
	auto other = [&](const CatalogSearchEntry &entry) {
		return OtherDatabase(context, entry, database);
	};
	return !config.empty() || (anchored && (other_user || database != entry_retriever.DefaultCatalog() ||
	                                        absl::c_any_of(entry_retriever.GetSearchPath().GetSetPaths(), other)));
}

void Binder::UseFunctionSearchPath(const std::vector<std::string> &config, const Catalog &catalog,
                                   const CatalogEntryRetriever &caller) {
	const auto session = caller.DefaultCatalog();
	const auto database = SessionCatalog(catalog) ? session : catalog.GetName();
	std::vector<CatalogSearchEntry> paths;
	if (config.empty()) {
		for (auto path : caller.GetSearchPath().GetSetPaths()) {
			if (IsInvalidCatalog(path.GetCatalog()) || path.GetCatalog() == session) {
				path.SetCatalog(database);
			} else if (OtherDatabase(context, path, database)) {
				continue;
			}
			paths.push_back(std::move(path));
		}
	}
	if (!config.empty()) {
		paths = CatalogSearchEntry::ParseList(Settings::ConfigValue(config.front()));
		for (auto &path : paths) {
			if (path.GetCatalog().empty()) {
				path.SetCatalog(database);
			}
		}
	}
	if (auto role = BoundRole(); role.IsValid()) {
		const Identifier user(RoleName(role.GetIndex()));
		for (auto &path : paths) {
			if (path.GetSchema() == "$user") {
				path.SetSchema(user);
			}
		}
	}
	entry_retriever.ReplaceSearchPath(std::move(paths), database);
}

bool Binder::BindsBodiesAsOwner(const Catalog &catalog) {
	return catalog.IsSereneDBCatalog() && !catalog.IsTemporaryCatalog();
}

void Binder::BindAsTriggerBody(const TriggerCatalogEntry &trigger) {
	acting.trigger_body = true;
	cte_barrier = true;
	auto &catalog = trigger.ParentCatalog();
	SetBodySearchPath(catalog, trigger.ParentSchemaName(), BindsBodiesAsOwner(catalog));
}

BoundStatement Binder::BindTarget(TableRef &ref, TableRefUse use, AclMode target) {
	return ref.type == TableReferenceType::BASE_TABLE ? Bind(ref.Cast<BaseTableRef>(), use, target) : Bind(ref);
}

RelationChecks Binder::NewRelationChecks() {
	auto &role = CheckAs();
	if (role.is_superuser) {
		return {};
	}
	return {&role, global_binder_state->relation_references++};
}

RelationChecks Binder::ReadChecks(const StandardEntry &relation, RelationChecks checks) {
	if (!checks.role || Check<AclMode::Select>(context, *checks.role, relation)) {
		return {};
	}
	return checks;
}

RelationChecks Binder::ReadChecks(const StandardEntry &relation, TableRefUse use, AclMode target) {
	if (use == TableRefUse::UTILITY_TARGET) {
		return {};
	}
	const auto relation_checks = NewRelationChecks();
	if (relation_checks.role && target != AclMode::NoRights) {
		Deny(Check(context, *relation_checks.role, relation, target), relation_checks);
	}
	auto checks = ReadChecks(relation, relation_checks);
	if (checks.role && use == TableRefUse::READ) {
		auto check = Check<AclMode::Select>(context, *checks.role, PrivilegeTarget::Columns(relation, {}));
		if (!check) {
			Deny(check, checks);
			return {};
		}
	}
	return checks;
}

void Binder::Deny(const PrivilegeCheck &check, const RelationChecks &checks) {
	auto &state = *global_binder_state;
	if (!check && (state.relation_check || checks.reference < state.denied_reference)) {
		state.relation_check = check;
		state.denied_reference = checks.reference;
	}
}

void Binder::CheckRowRead(Binding &binding) {
	for (const auto &column : binding.GetColumnNames()) {
		CheckColumnRead(binding, column);
	}
}

void Binder::CheckColumnRead(Binding &binding, const Identifier &column) {
	column_t index;
	if (!binding.checks.role || !binding.TryGetBindingIndex(column, index)) {
		return;
	}
	auto &relation = *binding.GetStandardEntry();
	if (index >= VIRTUAL_COLUMN_START) {
		Deny(Check<AclMode::Select>(context, *binding.checks.role, relation), binding.checks);
		return;
	}
	const LogicalIndex read(index);
	Deny(Check<AclMode::Select>(context, *binding.checks.role, PrivilegeTarget::Columns(relation, {&read, 1})),
	     binding.checks);
}

void Binder::AdoptPrivilegeChecks(Binder &other) {
	auto &source = *other.global_binder_state;
	D_ASSERT(&source != global_binder_state.get());
	Deny(source.relation_check, {nullptr, source.denied_reference});
	source.relation_check = PrivilegeCheck();
}

void Binder::CheckPrivileges() {
	global_binder_state->relation_check.Require();
}

idx_t Binder::CreationOwner(const CreateInfo &info, const Catalog &catalog) {
	if (info.type == CatalogType::SEQUENCE_ENTRY) {
		auto &sequence = info.Cast<CreateSequenceInfo>();
		if (sequence.serial) {
			auto table = Catalog::GetEntry(
			    NoCheck, context,
			    EntryLookupInfo(CatalogType::TABLE_ENTRY,
			                    QualifiedName::FromPath({sequence.owned_by.begin(), sequence.owned_by.end() - 1})),
			    OnEntryNotFound::RETURN_NULL);
			if (table) {
				return table->permissions.owner;
			}
		}
	}
	auto &database = catalog.GetName().GetIdentifierName();
	auto &owner = context.security.AccessIn(CheckAs(), database);
	if (owner.role == DConstants::INVALID_INDEX) {
		throw PermissionException("permission denied for database %s", database);
	}
	return owner.role;
}

void Binder::RequireReplacedOwner(SchemaCatalogEntry &schema, const CreateInfo &info, const Identifier &name) {
	const bool merges_overloads =
	    info.on_conflict == OnCreateConflict::ALTER_ON_CONFLICT &&
	    (info.type == CatalogType::MACRO_ENTRY || info.type == CatalogType::TABLE_MACRO_ENTRY);
	const bool replaces = info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ||
	                      (info.on_conflict == OnCreateConflict::ALTER_ON_CONFLICT && !merges_overloads);
	auto &role = CheckAs();
	if (role.is_superuser || !replaces) {
		return;
	}
	auto existing = schema.GetEntry(schema.catalog.GetCatalogTransaction(context), info.type, name);
	if (!existing) {
		return;
	}
	if (existing->type != CatalogType::MACRO_ENTRY && existing->type != CatalogType::TABLE_MACRO_ENTRY) {
		Check<AclMode::Own>(context, role, *existing).Require();
		return;
	}
	auto &macro = existing->Cast<MacroCatalogEntry>();
	for (auto &overload : macro.macros) {
		Check<AclMode::Own>(context, role, macro.OverloadTarget(*overload)).Require();
	}
}

void Binder::RequireUserSchema(const SchemaCatalogEntry &schema, const Identifier &name) {
	if (schema.internal) {
		throw PermissionException::WithDetail("System catalog modifications are currently disallowed.",
		                                      "permission denied to create \"%s.%s\"", schema.name.GetIdentifierName(),
		                                      name.GetIdentifierName());
	}
}

void Binder::RequireParentCreate(SchemaCatalogEntry &schema) {
	auto parents = schema.GetParentSchemaPath(schema.ParentCatalog().GetCatalogTransaction(context));
	if (!parents.empty()) {
		entry_retriever.GetSchema(AclMode::Create, schema.ParentCatalog().GetName(), parents,
		                          OnEntryNotFound::THROW_EXCEPTION);
	}
}

void Binder::RefuseSystemTablespace(const CatalogEntry &entry) {
	if (entry.type == CatalogType::TABLESPACE_ENTRY && entry.internal) {
		throw NotImplementedException(
		    irs::containers::NodeHashMap<std::string, std::string> {
		        {"detail", "A system tablespace cannot be renamed, given to another owner or granted on."}},
		    absl::StrCat("tablespace \"", entry.name.GetIdentifierName(), "\" is a system tablespace"));
	}
}

void Binder::RequireIndexCreate(StandardEntry &relation, const CreateIndexInfo &info) {
	auto &schema = relation.ParentSchema(context);
	Check<AclMode::Create>(context, CheckAs(), schema).Require();
	RequireReplacedOwner(schema, info, info.GetIndexName());
	RequirePlacement(relation.catalog, info, relation);
}

void Binder::OwnDefinedOverloads(CreateInfo &info, idx_t defined) {
	auto &macros = info.Cast<CreateMacroInfo>().macros;
	for (idx_t i = 0; i < defined; i++) {
		macros[i]->permissions = info.permissions;
	}
}

void Binder::RequireTypeUsage(const LogicalType &type, Catalog &catalog) {
	if (CheckAs().is_superuser) {
		return;
	}
	if (auto extension = type.GetExtensionInfo()) {
		auto oid = extension->properties.find(ExtensionTypeInfo::CATALOG_OID_PROPERTY);
		if (oid != extension->properties.end()) {
			auto entry = catalog.LookupOwner(catalog.GetCatalogTransaction(context), oid->second.GetValue<idx_t>());
			if (entry && entry->type == CatalogType::TYPE_ENTRY) {
				Check<AclMode::Usage>(context, CheckAs(), *entry).Require();
			}
			return;
		}
	}
	if (!type.HasParameters()) {
		return;
	}
	switch (type.id()) {
	case LogicalTypeId::LIST:
		return RequireTypeUsage(ListType::GetChildType(type), catalog);
	case LogicalTypeId::ARRAY:
		return RequireTypeUsage(ArrayType::GetChildType(type), catalog);
	case LogicalTypeId::MAP:
		RequireTypeUsage(MapType::KeyType(type), catalog);
		return RequireTypeUsage(MapType::ValueType(type), catalog);
	case LogicalTypeId::STRUCT:
		for (auto &child : StructType::GetChildTypes(type)) {
			RequireTypeUsage(child.second, catalog);
		}
		return;
	case LogicalTypeId::UNION:
		for (idx_t i = 0; i < UnionType::GetMemberCount(type); i++) {
			RequireTypeUsage(UnionType::GetMemberType(type, i), catalog);
		}
		return;
	default:
		return;
	}
}

void Binder::RequireStoredTypes(const CreateInfo &info, Catalog &catalog, idx_t defined) {
	const auto require = [&](const LogicalType &type) {
		RequireTypeUsage(type, catalog);
	};
	switch (info.type) {
	case CatalogType::TABLE_ENTRY:
		for (auto &column : info.Cast<CreateTableInfo>().columns.Logical()) {
			require(column.Type());
		}
		return;
	case CatalogType::VIEW_ENTRY:
		for (auto &type : info.Cast<CreateViewInfo>().types) {
			require(type);
		}
		return;
	case CatalogType::TYPE_ENTRY:
		if (auto &type = info.Cast<CreateTypeInfo>().type; type.id() == LogicalTypeId::STRUCT) {
			for (auto &attribute : StructType::GetChildTypes(type)) {
				require(attribute.second);
			}
		}
		return;
	default:
		break;
	}
	auto &macros = info.Cast<CreateMacroInfo>().macros;
	for (idx_t i = 0; i < (defined ? defined : macros.size()); i++) {
		absl::c_for_each(macros[i]->types, require);
		absl::c_for_each(macros[i]->return_types, require);
	}
}

} // namespace duckdb
