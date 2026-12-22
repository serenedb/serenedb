#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/database_entry.hpp"
#include "iresearch/catalog/catalog_entry/role_entry.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_role_info.hpp"
#include "iresearch/planner/binder.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/substitute.h>

namespace duckdb {

static SettingAccess AccessOf(ClientContext &context, const Identifier &name) {
	auto access = Settings::GetAccess(context, name);
	return access ? *access : SettingAccess();
}

static void CheckConfig(ClientContext &context, const std::vector<std::string> &set_config, const std::vector<std::string> &reset_config) {
	for (auto &entry : set_config) {
		Settings::CheckValue(context, Identifier(Settings::ConfigKey(entry)),
		                     entry.find('=') == std::string::npos ? Value() : Value(Settings::ConfigValue(entry)));
	}
	for (auto &key : reset_config) {
		Settings::CheckCustomName(Identifier(key));
	}
}

static void CheckConfigChange(ClientContext &context, const RoleAccess &caller, const std::vector<std::string> &set_config,
                              std::vector<std::string> &reset_config, bool &reset_all_config, const std::vector<std::string> &current) {
	for (auto &entry : set_config) {
		const Identifier name(Settings::ConfigKey(entry));
		Settings::CheckChange(caller, name, AccessOf(context, name), SetScope::SESSION);
	}
	for (auto &key : reset_config) {
		const Identifier name(key);
		Settings::CheckChange(caller, name, AccessOf(context, name), SetScope::SESSION);
	}
	if (!reset_all_config) {
		return;
	}
	reset_all_config = false;
	for (auto &entry : current) {
		const auto key = Settings::ConfigKey(entry);
		const Identifier name {key};
		if (Settings::MayChange(caller, AccessOf(context, name), SetScope::SESSION)) {
			reset_config.emplace_back(key);
		}
	}
}

enum class RoleChange : uint8_t { ALTER, RENAME, DROP, MEMBERS, GRANT, REVOKE };

static void RequireAdminOf(ClientContext &context, const RoleAccess &caller, const RoleEntry &role, RoleChange change) {
	if (caller.is_superuser) {
		return;
	}
	static constexpr const char *VERBS[] = {"alter", "rename", "drop", "alter", "grant", "revoke"};
	const auto verb = VERBS[static_cast<uint8_t>(change)];
	auto &name = role.name.GetIdentifierName();
	const bool grant = change == RoleChange::GRANT || change == RoleChange::REVOKE;
	const bool membership = grant || change == RoleChange::MEMBERS;
	const auto message = [&] {
		return grant ? absl::StrCat("permission denied to ", verb, " role \"", name, "\"")
		             : absl::StrCat("permission denied to ", verb, " role");
	};
	if (role.IsSuperuser()) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG(message()),
		    ERR_DETAIL("Only roles with the SUPERUSER attribute may ", verb, " roles with the SUPERUSER attribute."));
	}
	if (membership) {
		auto &snapshot = context.security.snapshot;
		if (snapshot && snapshot->BestAdmin(caller.role, role.oid).IsValid()) {
			return;
		}
	} else if (Check<AclMode::Own>(context, caller, role)) {
		return;
	}
	if (change == RoleChange::MEMBERS) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG(message()),
		                ERR_DETAIL("Only roles with the ADMIN option on role \"", name, "\" may add or drop members."));
	}
	if (membership) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG(message()),
		                ERR_DETAIL("Only roles with the ADMIN option on role \"", name, "\" may ", verb, " this role."));
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG(message()),
	                ERR_DETAIL("Only roles with the CREATEROLE attribute and the ADMIN option on role \"", name,
	                           "\" may ", verb, " this role."));
}

static void CheckMembershipAuthorization(ClientContext &context, const RoleAccess &caller, const RoleEntry &granted,
                                         bool revoke) {
	if (!revoke && granted.oid == PredefinedRoleOid(RoleCapability::DatabaseOwner)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("role \"", granted.name.GetIdentifierName(), "\" cannot have explicit members"));
	}
	RequireAdminOf(context, caller, granted, revoke ? RoleChange::REVOKE : RoleChange::GRANT);
}

optional_ptr<RoleEntry> Binder::BindRole(const RoleSpec &role, OnEntryNotFound if_not_found) {
	if (role.type == RoleSpecType::NAME) {
		auto entry = entry_retriever.GetEntry(
		    AclMode::NoRights, EntryLookupInfo(CatalogType::ROLE_ENTRY, QualifiedName(role.name)), if_not_found);
		return entry ? &entry->Cast<RoleEntry>() : nullptr;
	}
	auto &system = Catalog::GetSystemCatalog(context);
	auto entry = system.LookupOwner(system.GetCatalogTransaction(context), role.type == RoleSpecType::SESSION_USER
	                                                                           ? context.security.session_role
	                                                                           : context.security.current_role_id);
	if (entry && entry->type == CatalogType::ROLE_ENTRY) {
		return &entry->Cast<RoleEntry>();
	}
	THROW_SQL_ERROR_FROM_DATA(MissingObjectError(CatalogType::ROLE_ENTRY, Identifier(role.ToString())));
}

std::string Binder::RoleName(idx_t role) {
	auto &system = Catalog::GetSystemCatalog(context);
	auto entry = system.LookupOwner(system.GetCatalogTransaction(context), role);
	return entry && entry->type == CatalogType::ROLE_ENTRY ? entry->name.GetIdentifierName() : std::string();
}

static idx_t ResolveMembershipGrantor(Binder &binder, const RoleAccess &caller, const RoleEntry &granted,
                                      const AlterRoleInfo &info) {
	auto &context = binder.context;
	const auto best_admin = [&](idx_t member) {
		auto &snapshot = context.security.snapshot;
		return snapshot ? snapshot->BestAdmin(member, granted.oid) : optional_idx();
	};
	if (info.granted_by.empty()) {
		if (caller.is_superuser) {
			return BOOTSTRAP_ROLE_OID;
		}
		auto grantor = best_admin(caller.role);
		if (!grantor.IsValid()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("no possible grantors"));
		}
		return grantor.GetIndex();
	}
	auto &grantor = *binder.BindRole(info.granted_by);
	auto &grantor_name = grantor.name.GetIdentifierName();
	if (!Check<AclMode::Usage>(context, caller, grantor)) {
		if (info.revoke) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
			                ERR_MSG("permission denied to revoke privileges granted by role \"", grantor_name, "\""),
			                ERR_DETAIL("Only roles with privileges of role \"", grantor_name,
			                           "\" may revoke privileges granted by this role."));
		}
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
		    ERR_MSG("permission denied to grant privileges as role \"", grantor_name, "\""),
		    ERR_DETAIL("Only roles with privileges of role \"", grantor_name, "\" may grant privileges as this role."));
	}
	if (!info.revoke && grantor.oid != BOOTSTRAP_ROLE_OID) {
		auto admin = best_admin(grantor.oid);
		if (!admin.IsValid() || admin.GetIndex() != grantor.oid) {
			THROW_SQL_ERROR(
			    ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
			    ERR_MSG("permission denied to grant privileges as role \"", grantor_name, "\""),
			    ERR_DETAIL("The grantor must have the ADMIN option on role \"", granted.name.GetIdentifierName(), "\"."));
		}
	}
	return grantor.oid;
}

static void BindMemberships(Binder &binder, const RoleAccess &caller, AlterRoleInfo &info) {
	auto &context = binder.context;
	std::vector<std::reference_wrapper<RoleEntry>> members;
	for (auto &spec : info.members) {
		if (auto member = binder.BindRole(spec, OnEntryNotFound::RETURN_NULL)) {
			spec = RoleSpec(member->name);
			members.push_back(*member);
		}
	}
	for (auto &spec : info.granted_roles) {
		optional_ptr<RoleEntry> granted;
		if (!members.empty() && !caller.IsSystem()) {
			granted = binder.BindRole(spec, OnEntryNotFound::RETURN_NULL);
		}
		if (!granted) {
			info.grantor_ids.push_back(0);
			continue;
		}
		if (spec.type != RoleSpecType::NAME) {
			spec = RoleSpec(granted->name);
		}
		if (info.alter_group) {
			if (granted->IsPredefined()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_RESERVED_NAME),
				                ERR_MSG("role name \"", granted->name.GetIdentifierName(), "\" is reserved"),
				                ERR_DETAIL("Cannot alter reserved roles."));
			}
			RequireAdminOf(context, caller, *granted, RoleChange::MEMBERS);
		} else {
			CheckMembershipAuthorization(context, caller, *granted, info.revoke);
		}
		info.grantor_ids.push_back(ResolveMembershipGrantor(binder, caller, *granted, info));
		for (auto &member : members) {
			if (!info.revoke && member.get().oid == PredefinedRoleOid(RoleCapability::DatabaseOwner)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("role \"", member.get().name.GetIdentifierName(),
				                        "\" cannot be a member of any role"));
			}
		}
	}
}

static void CheckAlterRole(ClientContext &context, const RoleAccess &caller, const RoleEntry &role,
                           const AlterRoleInfo &info) {
	auto &name = role.name.GetIdentifierName();
	const bool rename = !info.new_name.empty();
	if (rename && role.oid == context.security.session_role) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("session user cannot be renamed"));
	}
	if (rename && role.oid == context.security.current_role_id) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("current user cannot be renamed"));
	}
	if (role.IsPredefined()) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_RESERVED_NAME), ERR_MSG("role name \"", name, "\" is reserved"),
		    ERR_DETAIL(rename ? "Role names starting with \"pg_\" are reserved." : "Cannot alter reserved roles."));
	}
	if (rename) {
		RequireAdminOf(context, caller, role, RoleChange::RENAME);
		return;
	}
	if (caller.is_superuser) {
		return;
	}
	const bool admin = static_cast<bool>(Check<AclMode::Own>(context, caller, role));
	if (role.IsSuperuser()) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG("permission denied to alter role"),
		    ERR_DETAIL("Only roles with the SUPERUSER attribute may alter roles with the SUPERUSER attribute."));
	}
	const auto changed = info.set_options | info.clear_options;
	if (HasOption(changed, RoleOption::Superuser)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG("permission denied to alter role"),
		                ERR_DETAIL("Only roles with the SUPERUSER attribute may change the SUPERUSER attribute."));
	}
	const bool other = role.oid != caller.role;
	if (!admin && (changed != RoleOption::None || info.set_conn_limit || info.set_valid_until)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG("permission denied to alter role"),
		                ERR_DETAIL("Only roles with the CREATEROLE attribute and the ADMIN option on role \"", name,
		                           "\" may alter this role."));
	}
	if (!admin && other && (info.set_password || info.null_password)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG("permission denied to alter role"),
		                ERR_DETAIL("To change another role's password, the current user must have the CREATEROLE "
		                           "attribute and the ADMIN option on the role."));
	}
	if (!admin && other) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG("permission denied to alter role"),
		                ERR_DETAIL("Only roles with the CREATEROLE attribute and the ADMIN option on role \"", name,
		                           "\" may alter this role."));
	}
	const auto attributes = changed & (RoleOption::CreateDb | RoleOption::Replication | RoleOption::BypassRls);
	for (auto &named : ROLE_OPTIONS) {
		if (HasOption(attributes, named.option) && !caller.Has(named.option)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG("permission denied to alter role"),
			                ERR_DETAIL("Only roles with the ", named.keyword, " attribute may change the ",
			                           named.keyword, " attribute."));
		}
	}
}

void Binder::BindCreateRole(CreateRoleInfo &info) {
	auto &caller = CheckAs();
	Check<StatementRule::CreateRole>(caller).Require();
	struct AttributeRule {
		RoleOption option;
		StatementRule rule;
	};
	static constexpr AttributeRule ATTRIBUTE_RULES[] = {
	    {RoleOption::Superuser, StatementRule::CreateSuperuserRole},
	    {RoleOption::CreateDb, StatementRule::CreateCreateDbRole},
	    {RoleOption::Replication, StatementRule::CreateReplicationRole},
	    {RoleOption::BypassRls, StatementRule::CreateBypassRlsRole},
	};
	for (auto &attribute : ATTRIBUTE_RULES) {
		if (HasOption(info.options, attribute.option)) {
			Check(caller, attribute.rule).Require();
		}
	}
	const auto resolve = [&](RoleSpec &spec) {
		auto role = BindRole(spec, OnEntryNotFound::RETURN_NULL);
		if (role && spec.type != RoleSpecType::NAME) {
			spec = RoleSpec(role->name);
		}
		return role;
	};
	for (auto &spec : info.in_roles) {
		if (auto granted = resolve(spec)) {
			CheckMembershipAuthorization(context, caller, *granted, false);
		}
	}
	for (auto members : {&info.role_members, &info.admin_members}) {
		for (auto &spec : *members) {
			auto member = resolve(spec);
			if (member && member->oid == PredefinedRoleOid(RoleCapability::DatabaseOwner)) {
				THROW_SQL_ERROR(
				    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				    ERR_MSG("role \"", member->name.GetIdentifierName(), "\" cannot be a member of any role"));
			}
		}
	}
}

void Binder::BindAlterRole(AlterRoleInfo &info) {
	auto &caller = CheckAs();
	if (!info.granted_roles.empty()) {
		BindMemberships(*this, caller, info);
		return;
	}
	auto role = BindRole(info.Target(), OnEntryNotFound::RETURN_NULL);
	if (role) {
		info.SetQualifiedName(Identifier(), Identifier(), role->name);
		info.role_type = RoleSpecType::NAME;
	}
	if (role && !caller.IsSystem()) {
		CheckAlterRole(context, caller, *role, info);
	}
	const bool settings = !info.set_config.empty() || !info.reset_config.empty() || info.reset_all_config;
	if (settings && !caller.IsSystem()) {
		CheckConfig(context, info.set_config, info.reset_config);
	}
	if (settings && role && !caller.is_superuser) {
		CheckConfigChange(context, caller, info.set_config, info.reset_config, info.reset_all_config,
		                  role->GetInfo()->Cast<CreateRoleInfo>().config);
	}
	Settings::ResolveCurrentValues(context, info.set_config);
}

static void CheckDatabaseSettings(ClientContext &context, const RoleAccess &caller, optional_ptr<RoleEntry> role,
                                  DatabaseEntry &database, AlterDatabaseSettingsInfo &info) {
	if (role && role->IsPredefined()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_RESERVED_NAME),
		                ERR_MSG("role name \"", role->name.GetIdentifierName(), "\" is reserved"),
		                ERR_DETAIL("Cannot alter reserved roles."));
	}
	if (role && role->oid != caller.role) {
		RequireAdminOf(context, caller, *role, RoleChange::ALTER);
	}
	CheckConfig(context, info.set_config, info.reset_config);
	if (caller.is_superuser) {
		return;
	}
	auto current = database.SettingsOf(info.role_id);
	CheckConfigChange(context, caller, info.set_config, info.reset_config, info.reset_all_config,
	                  current ? *current : std::vector<std::string>());
}

void Binder::BindAlterDatabaseSettings(AlterDatabaseSettingsInfo &info) {
	auto &caller = CheckAs();
	optional_ptr<RoleEntry> role;
	if (!info.role.empty()) {
		role = BindRole(info.role);
		info.role_id = role->oid;
	}
	auto database = entry_retriever.GetEntry(role ? AclMode::NoRights : AclMode::Own,
	                                         EntryLookupInfo(CatalogType::DATABASE_ENTRY, info.GetQualifiedName()));
	if (!caller.IsSystem()) {
		CheckDatabaseSettings(context, caller, role, database->Cast<DatabaseEntry>(), info);
	}
	Settings::ResolveCurrentValues(context, info.set_config);
}

void Binder::BindDropRole(const Identifier &name) {
	auto &caller = CheckAs();
	optional_ptr<RoleEntry> role;
	if (!caller.IsSystem()) {
		role = BindRole(RoleSpec(name), OnEntryNotFound::RETURN_NULL);
	}
	if (role) {
		if (role->oid == caller.role || role->oid == context.security.current_role_id) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_IN_USE), ERR_MSG("current user cannot be dropped"));
		}
		if (role->oid == context.security.session_role) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_IN_USE), ERR_MSG("session user cannot be dropped"));
		}
		RequireAdminOf(context, caller, *role, RoleChange::DROP);
	}
	if (role && role->IsPredefined()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
		                ERR_MSG("cannot drop role ", role->name.GetIdentifierName(),
		                        " because it is required by the database system"));
	}
}

} // namespace duckdb
