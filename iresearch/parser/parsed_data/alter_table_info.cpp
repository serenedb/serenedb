#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include <absl/container/inlined_vector.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/logical_type_info.hpp"
#include "iresearch/function/macro_function.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/constraint.hpp"

namespace duckdb {

static std::string IdentifierPathToSQL(const std::vector<Identifier> &path) {
	return absl::StrJoin(path, ".", SQLIdentifierFormatter());
}

static std::string DottedNameToSQL(std::string_view name) {
	if (name.empty()) {
		return {};
	}
	return absl::StrJoin(absl::StrSplit(absl::StripSuffix(name, "."), '.'), ".", SQLIdentifierFormatter());
}

static std::string_view TargetKeywordToSQL(CatalogType type, bool include_functions, bool include_procedures,
                                           bool is_domain) {
	if (type == CatalogType::MACRO_ENTRY) {
		return ParseInfo::RoutineKeyword(include_functions, include_procedures);
	}
	if (is_domain) {
		return "DOMAIN";
	}
	return ParseInfo::TypeToString(type);
}

static std::string PrivilegesToSQL(AclMode privileges, const std::vector<ColumnPrivilege> &columns) {
	std::vector<std::string> items;
	for (auto &named : ACL_PRIVILEGES) {
		if ((privileges & named.mode) != AclMode::NoRights) {
			items.emplace_back(named.keyword);
		}
		std::vector<std::string> names;
		for (auto &column : columns) {
			if ((column.privileges & named.mode) != AclMode::NoRights) {
				names.push_back(SQLIdentifier::ToString(column.column));
			}
		}
		if (!names.empty()) {
			items.push_back(absl::StrCat(named.keyword, " (", absl::StrJoin(names, ", "), ")"));
		}
	}
	return absl::StrJoin(items, ", ");
}

static std::string ConfigClauseToSQL(const std::vector<std::string> &set_config, const std::vector<std::string> &reset_config,
                                bool reset_all_config) {
	if (reset_all_config) {
		return " RESET ALL";
	}
	if (!reset_config.empty()) {
		return absl::StrCat(" RESET ", Settings::ConfigNameToSQL(reset_config[0]));
	}
	if (set_config.empty()) {
		return {};
	}
	return absl::StrCat(" SET ", Settings::ConfigToSQL(set_config[0]));
}

//===--------------------------------------------------------------------===//
// ChangeOwnershipInfo
//===--------------------------------------------------------------------===//
ChangeOwnershipInfo::ChangeOwnershipInfo(CatalogType entry_catalog_type, AlterEntryData data, Identifier owner_schema_p,
                                         Identifier owner_name_p)
    : AlterInfo(AlterType::CHANGE_OWNERSHIP, std::move(data.qualified_name), data.if_not_found),
      entry_catalog_type(entry_catalog_type), owner_schema(std::move(owner_schema_p)),
      owner_name(std::move(owner_name_p)) {
}

ChangeOwnershipInfo::ChangeOwnershipInfo() : AlterInfo(AlterType::CHANGE_OWNERSHIP) {
}

CatalogType ChangeOwnershipInfo::GetCatalogType() const {
	return entry_catalog_type;
}

std::unique_ptr<AlterInfo> ChangeOwnershipInfo::Copy() const {
	auto result = std::make_unique<ChangeOwnershipInfo>(entry_catalog_type, GetAlterEntryData(), owner_schema, owner_name);
	result->owner_path = owner_path;
	return std::move(result);
}

std::string ChangeOwnershipInfo::ToString() const {
	const auto owner = [&]() -> std::string {
		if (!owner_path.empty()) {
			return IdentifierPathToSQL(owner_path);
		}
		if (owner_name.empty()) {
			return "NONE";
		}
		return QualifiedName(GetQualifiedName().Catalog(), owner_schema, owner_name)
		    .ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
	}();
	return absl::StrCat("ALTER ", TypeToString(entry_catalog_type), " ",
	                    if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " OWNED BY ",
	                    owner, ";");
}

//===--------------------------------------------------------------------===//
// SetCommentInfo
//===--------------------------------------------------------------------===//
SetCommentInfo::SetCommentInfo(CatalogType entry_catalog_type, Identifier entry_catalog_p, Identifier entry_schema_p,
                               Identifier entry_name_p, Value new_comment_value_p, OnEntryNotFound if_not_found)
    : AlterInfo(AlterType::SET_COMMENT,
                QualifiedName(std::move(entry_catalog_p), std::move(entry_schema_p), std::move(entry_name_p)),
                if_not_found),
      entry_catalog_type(entry_catalog_type), comment_value(std::move(new_comment_value_p)) {
}

CatalogType SetCommentInfo::GetCatalogType() const {
	return entry_catalog_type;
}

std::unique_ptr<AlterInfo> SetCommentInfo::Copy() const {
	auto result =
	    std::make_unique<SetCommentInfo>(entry_catalog_type, GetQualifiedName().Catalog(), GetQualifiedName().Schema(),
	                              GetQualifiedName().Name(), comment_value, if_not_found);
	static_cast<RoutineReference &>(*result) = *this;
	result->is_domain = is_domain;
	return std::move(result);
}

std::string SetCommentInfo::ToString() const {
	const auto args = has_func_args ? MacroFunction::ParameterTypesToString(func_parameters) : std::string();
	return absl::StrCat("COMMENT ON ",
	                    TargetKeywordToSQL(entry_catalog_type, include_functions, include_procedures, is_domain), " ",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
	                    has_func_args ? "(" : "", args, has_func_args ? ")" : "", " IS ", comment_value.ToSQLString(),
	                    ";");
}

SetCommentInfo::SetCommentInfo() : AlterInfo(AlterType::SET_COMMENT) {
}

//===--------------------------------------------------------------------===//
// SetSchemaInfo
//===--------------------------------------------------------------------===//
SetSchemaInfo::SetSchemaInfo(CatalogType entry_catalog_type, const AlterEntryData &data, Identifier new_schema_p)
    : AlterInfo(AlterType::SET_SCHEMA, data.qualified_name, data.if_not_found), entry_catalog_type(entry_catalog_type),
      new_schema(std::move(new_schema_p)) {
}

CatalogType SetSchemaInfo::GetCatalogType() const {
	return entry_catalog_type;
}

std::unique_ptr<AlterInfo> SetSchemaInfo::Copy() const {
	auto result = std::make_unique<SetSchemaInfo>(entry_catalog_type, GetAlterEntryData(), new_schema);
	static_cast<RoutineReference &>(*result) = *this;
	result->is_domain = is_domain;
	return std::move(result);
}

std::string SetSchemaInfo::ToString() const {
	const auto args = has_func_args ? MacroFunction::ParameterTypesToString(func_parameters) : std::string();
	return absl::StrCat("ALTER ",
	                    TargetKeywordToSQL(entry_catalog_type, include_functions, include_procedures, is_domain), " ",
	                    if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
	                    has_func_args ? "(" : "", args, has_func_args ? ")" : "", " SET SCHEMA ",
	                    SQLIdentifier::ToString(new_schema), ";");
}

SetSchemaInfo::SetSchemaInfo() : AlterInfo(AlterType::SET_SCHEMA) {
}

//===--------------------------------------------------------------------===//
// AlterPermissionsInfo
//===--------------------------------------------------------------------===//
AlterPermissionsInfo::AlterPermissionsInfo(CatalogType entry_catalog_type, QualifiedName entry_name)
    : AlterInfo(AlterType::ALTER_PERMISSIONS, std::move(entry_name), OnEntryNotFound::THROW_EXCEPTION),
      entry_catalog_type(entry_catalog_type) {
}

CatalogType AlterPermissionsInfo::GetCatalogType() const {
	return entry_catalog_type;
}

std::unique_ptr<AlterInfo> AlterPermissionsInfo::Copy() const {
	auto result = std::make_unique<AlterPermissionsInfo>(entry_catalog_type, GetQualifiedName());
	result->if_not_found = if_not_found;
	result->new_owner = new_owner;
	result->new_owner_id = new_owner_id;
	result->privileges = privileges;
	result->column_privileges = column_privileges;
	result->grantee = grantee;
	result->grantee_id = grantee_id;
	result->granted_by = granted_by;
	result->grantors = grantors;
	result->best_grantor = best_grantor;
	result->inheriting_roles = inheriting_roles;
	result->inherited_roles = inherited_roles;
	result->revoke = revoke;
	result->with_grant_option = with_grant_option;
	result->option_only = option_only;
	result->cascade = cascade;
	result->default_objtype = default_objtype;
	result->target_role = target_role;
	result->default_scope = default_scope;
	result->default_acl_oid = default_acl_oid;
	result->all_in_schema = all_in_schema;
	static_cast<RoutineReference &>(*result) = *this;
	result->drop_owned_role_id = drop_owned_role_id;
	result->objects = objects;
	result->grantees = grantees;
	result->grantee_ids = grantee_ids;
	result->for_roles = for_roles;
	result->target_roles = target_roles;
	result->default_schemas = default_schemas;
	result->default_scopes = default_scopes;
	result->is_domain = is_domain;
	return std::move(result);
}

static std::string_view GrantTargetToSQL(const AlterPermissionsInfo &info) {
	switch (info.entry_catalog_type) {
	case CatalogType::VIEW_ENTRY:
		return "TABLE";
	case CatalogType::FOREIGN_SERVER_ENTRY:
		return "FOREIGN SERVER";
	default:
		return TargetKeywordToSQL(info.entry_catalog_type, info.include_functions, info.include_procedures,
		                          info.is_domain);
	}
}

static std::string PermissionsTargetToSQL(const AlterPermissionsInfo &info, const QualifiedName &name,
                                     const std::vector<LogicalType> &func_parameters, bool has_func_args) {
	if (info.all_in_schema) {
		return name.ToString();
	}
	auto target = name.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
	if (has_func_args) {
		absl::StrAppend(&target, "(", MacroFunction::ParameterTypesToString(func_parameters), ")");
	}
	return target;
}

std::string AlterPermissionsInfo::ToString() const {
	const auto targets =
	    objects.empty() ? PermissionsTargetToSQL(*this, GetQualifiedName(), func_parameters, has_func_args)
	                    : absl::StrJoin(objects, ", ", [this](std::string *out, const ObjectReference &object) {
		                      absl::StrAppend(out, PermissionsTargetToSQL(*this, object.name, object.func_parameters,
		                                                                  object.has_func_args));
	                      });
	if (!new_owner.empty()) {
		return absl::StrCat("ALTER ",
		                    TargetKeywordToSQL(entry_catalog_type, include_functions, include_procedures, is_domain),
		                    if_not_found == OnEntryNotFound::RETURN_NULL ? " IF EXISTS " : " ", targets, " OWNER TO ",
		                    new_owner.ToString(), ";");
	}
	const bool default_privileges = default_objtype != CatalogType::INVALID;
	const bool for_role = default_privileges && !for_roles.empty();
	const bool in_schema = default_privileges && !default_schemas.empty();
	const auto roles = for_role ? RoleSpec::ToString(for_roles) : std::string();
	std::string schemas;
	if (in_schema) {
		schemas = absl::StrJoin(default_schemas, ", ", [](std::string *out, const std::string &schema) {
			absl::StrAppend(out, DottedNameToSQL(schema));
		});
	}
	std::string_view all;
	std::string_view object_keyword;
	std::string_view object_suffix;
	std::string_view object_targets;
	if (default_privileges) {
		object_keyword = TargetKeywordToSQL(default_objtype, true, false, false);
		object_suffix = "S";
	} else if (all_in_schema) {
		all = "ALL ";
		object_keyword = TargetKeywordToSQL(entry_catalog_type, include_functions, include_procedures, is_domain);
		object_suffix = "S IN SCHEMA ";
		object_targets = targets;
	} else {
		object_keyword = GrantTargetToSQL(*this);
		object_suffix = " ";
		object_targets = targets;
	}
	return absl::StrCat(
	    default_privileges ? "ALTER DEFAULT PRIVILEGES " : "", for_role ? "FOR ROLE " : "", roles, for_role ? " " : "",
	    in_schema ? "IN SCHEMA " : "", schemas, in_schema ? " " : "", revoke ? "REVOKE " : "GRANT ",
	    revoke && option_only ? "GRANT OPTION FOR " : "", PrivilegesToSQL(privileges, column_privileges), " ON ", all,
	    object_keyword, object_suffix, object_targets, revoke ? " FROM " : " TO ",
	    grantees.empty() && !grantee.empty() ? grantee.ToString() : RoleSpec::ToString(grantees),
	    !revoke && with_grant_option ? " WITH GRANT OPTION" : "", granted_by.empty() ? "" : " GRANTED BY ",
	    granted_by.empty() ? std::string() : granted_by.ToString(), revoke && cascade ? " CASCADE" : "", ";");
}

ReplaceDefinitionInfo::ReplaceDefinitionInfo(std::unique_ptr<CreateInfo> definition_p)
    : AlterInfo(AlterType::REPLACE_DEFINITION, definition_p->GetQualifiedName(), OnEntryNotFound::THROW_EXCEPTION),
      definition(std::move(definition_p)) {
	new_dependencies = std::make_unique<LogicalDependencyList>(definition->dependencies);
}

ReplaceDefinitionInfo::~ReplaceDefinitionInfo() {
}

CatalogType ReplaceDefinitionInfo::GetCatalogType() const {
	return definition->type;
}

std::unique_ptr<AlterInfo> ReplaceDefinitionInfo::Copy() const {
	auto result = std::make_unique<ReplaceDefinitionInfo>(definition->Copy());
	result->if_not_found = if_not_found;
	return std::move(result);
}

std::string ReplaceDefinitionInfo::ToString() const {
	return definition->ToString();
}

AlterPermissionsInfo::AlterPermissionsInfo()
    : AlterInfo(AlterType::ALTER_PERMISSIONS), entry_catalog_type(CatalogType::INVALID) {
}

//===--------------------------------------------------------------------===//
// AlterRoleInfo
//===--------------------------------------------------------------------===//
AlterRoleInfo::AlterRoleInfo(Identifier role)
    : AlterInfo(AlterType::ALTER_ROLE, QualifiedName(Identifier(), Identifier(), std::move(role)),
                OnEntryNotFound::THROW_EXCEPTION) {
}

AlterRoleInfo::AlterRoleInfo() : AlterInfo(AlterType::ALTER_ROLE) {
}

CatalogType AlterRoleInfo::GetCatalogType() const {
	return CatalogType::ROLE_ENTRY;
}

std::unique_ptr<AlterInfo> AlterRoleInfo::Copy() const {
	auto result = std::make_unique<AlterRoleInfo>(GetQualifiedName().Name());
	result->if_not_found = if_not_found;
	result->set_options = set_options;
	result->clear_options = clear_options;
	result->set_password = set_password;
	result->null_password = null_password;
	result->password = password;
	result->set_conn_limit = set_conn_limit;
	result->conn_limit = conn_limit;
	result->set_valid_until = set_valid_until;
	result->valid_until = valid_until;
	result->new_name = new_name;
	result->reset_all_config = reset_all_config;
	result->reset_config = reset_config;
	result->set_config = set_config;
	result->grant_role = grant_role;
	result->granted_roles = granted_roles;
	result->grantor_ids = grantor_ids;
	result->members = members;
	result->revoke = revoke;
	result->option_only = option_only;
	result->admin_option = admin_option;
	result->inherit_option = inherit_option;
	result->set_option = set_option;
	result->grant_role_id = grant_role_id;
	result->grantor_id = grantor_id;
	result->grantor_specific = grantor_specific;
	result->granted_by = granted_by;
	result->cascade = cascade;
	result->alter_group = alter_group;
	result->role_type = role_type;
	return std::move(result);
}

RoleSpec AlterRoleInfo::Target() const {
	RoleSpec target(GetQualifiedName().Name());
	target.type = role_type;
	return target;
}

static std::string MembershipToSQL(const AlterRoleInfo &info) {
	auto roles = info.granted_roles.empty() ? info.grant_role.ToString() : RoleSpec::ToString(info.granted_roles);
	auto members = info.members.empty() ? info.Target().ToString() : RoleSpec::ToString(info.members);
	if (info.alter_group) {
		return absl::StrCat("ALTER GROUP ", roles, info.revoke ? " DROP USER " : " ADD USER ", members, ";");
	}
	std::string_view option_for;
	if (info.revoke && info.option_only) {
		option_for = info.admin_option == 0     ? "ADMIN OPTION FOR "
		             : info.inherit_option == 0 ? "INHERIT OPTION FOR "
		                                        : "SET OPTION FOR ";
	}
	absl::InlinedVector<std::string_view, 3> options;
	if (!info.revoke) {
		auto option = [&](int8_t value, std::string_view if_true, std::string_view if_false) {
			if (value >= 0) {
				options.push_back(value ? if_true : if_false);
			}
		};
		option(info.admin_option, "ADMIN TRUE", "ADMIN FALSE");
		option(info.inherit_option, "INHERIT TRUE", "INHERIT FALSE");
		option(info.set_option, "SET TRUE", "SET FALSE");
	}
	return absl::StrCat(info.revoke ? "REVOKE " : "GRANT ", option_for, roles, info.revoke ? " FROM " : " TO ", members,
	                    options.empty() ? "" : " WITH ", absl::StrJoin(options, ", "),
	                    info.granted_by.empty() ? "" : " GRANTED BY ",
	                    info.granted_by.empty() ? std::string() : info.granted_by.ToString(),
	                    info.revoke && info.cascade ? " CASCADE" : "", ";");
}

std::string AlterRoleInfo::ToString() const {
	if (!grant_role.empty() || !granted_roles.empty()) {
		return MembershipToSQL(*this);
	}
	const auto target = Target().ToString();
	if (!new_name.empty()) {
		return absl::StrCat("ALTER ROLE ", target, " RENAME TO ", SQLIdentifier::ToString(new_name), ";");
	}
	const auto config = ConfigClauseToSQL(set_config, reset_config, reset_all_config);
	if (!config.empty()) {
		return absl::StrCat("ALTER ROLE ", target, config, ";");
	}
	return absl::StrCat(
	    "ALTER ROLE ", target, " WITH", RoleOptionsToSQL(set_options, clear_options),
	    set_conn_limit ? " CONNECTION LIMIT " : "", set_conn_limit ? absl::StrCat(conn_limit) : std::string(),
	    set_valid_until ? " VALID UNTIL " : "",
	    set_valid_until ? SQLString::ToString(Value::TIMESTAMPTZ(timestamp_tz_t(valid_until)).ToString()) : std::string(),
	    !set_password ? "" : null_password ? " PASSWORD NULL" : " PASSWORD ",
	    set_password && !null_password ? SQLString::ToString(password) : std::string(), ";");
}

AlterDatabaseSettingsInfo::AlterDatabaseSettingsInfo(Identifier database)
    : AlterInfo(AlterType::ALTER_DATABASE_SETTINGS, QualifiedName(Identifier(), Identifier(), std::move(database)),
                OnEntryNotFound::THROW_EXCEPTION) {
}

AlterDatabaseSettingsInfo::AlterDatabaseSettingsInfo() : AlterInfo(AlterType::ALTER_DATABASE_SETTINGS) {
}

CatalogType AlterDatabaseSettingsInfo::GetCatalogType() const {
	return CatalogType::DATABASE_ENTRY;
}

std::unique_ptr<AlterInfo> AlterDatabaseSettingsInfo::Copy() const {
	auto result = std::make_unique<AlterDatabaseSettingsInfo>();
	result->SetQualifiedName(GetQualifiedName());
	result->if_not_found = if_not_found;
	result->role = role;
	result->role_id = role_id;
	result->all_roles = all_roles;
	result->reset_all_config = reset_all_config;
	result->reset_config = reset_config;
	result->set_config = set_config;
	result->set_connection_limit = set_connection_limit;
	result->connection_limit = connection_limit;
	result->set_allow_connections = set_allow_connections;
	result->allow_connections = allow_connections;
	return std::move(result);
}

std::string AlterDatabaseSettingsInfo::ToString() const {
	const auto database = SQLIdentifier::ToString(GetQualifiedName().Name());
	const auto config = ConfigClauseToSQL(set_config, reset_config, reset_all_config);
	if (all_roles) {
		return absl::StrCat("ALTER ROLE ALL IN DATABASE ", database, config, ";");
	}
	if (!role.empty()) {
		return absl::StrCat("ALTER ROLE ", role.ToString(), " IN DATABASE ", database, config, ";");
	}
	if (!config.empty()) {
		return absl::StrCat("ALTER DATABASE ", database, config, ";");
	}
	return absl::StrCat("ALTER DATABASE ", database,
	                    !set_allow_connections ? ""
	                    : allow_connections    ? " ALLOW_CONNECTIONS TRUE"
	                                           : " ALLOW_CONNECTIONS FALSE",
	                    set_connection_limit ? " CONNECTION LIMIT " : "",
	                    set_connection_limit ? absl::StrCat(connection_limit) : std::string(), ";");
}

AlterOwnedInfo::AlterOwnedInfo() : AlterInfo(AlterType::ALTER_OWNED) {
}

CatalogType AlterOwnedInfo::GetCatalogType() const {
	return CatalogType::INVALID;
}

std::unique_ptr<AlterInfo> AlterOwnedInfo::Copy() const {
	auto result = std::make_unique<AlterOwnedInfo>();
	result->SetQualifiedName(GetQualifiedName());
	result->roles = roles;
	result->new_owner = new_owner;
	result->cascade = cascade;
	result->role_ids = role_ids;
	result->new_owner_id = new_owner_id;
	result->grantors = grantors;
	result->objects = objects;
	return std::move(result);
}

std::string AlterOwnedInfo::ToString() const {
	if (new_owner.empty()) {
		return absl::StrCat("DROP OWNED BY ", RoleSpec::ToString(roles), cascade ? " CASCADE;" : ";");
	}
	return absl::StrCat("REASSIGN OWNED BY ", RoleSpec::ToString(roles), " TO ", new_owner.ToString(), ";");
}

//===--------------------------------------------------------------------===//
// AlterTableInfo
//===--------------------------------------------------------------------===//
AlterTableInfo::AlterTableInfo(AlterTableType type) : AlterInfo(AlterType::ALTER_TABLE), alter_table_type(type) {
}

AlterTableInfo::AlterTableInfo(AlterTableType type, const AlterEntryData &data)
    : AlterInfo(AlterType::ALTER_TABLE, data.GetQualifiedName(), data.if_not_found), alter_table_type(type) {
}
AlterTableInfo::~AlterTableInfo() {
}

CatalogType AlterTableInfo::GetCatalogType() const {
	return CatalogType::TABLE_ENTRY;
}
//===--------------------------------------------------------------------===//
// RenameColumnInfo
//===--------------------------------------------------------------------===//
RenameColumnInfo::RenameColumnInfo(const AlterEntryData &data, Identifier old_name_p, Identifier new_name_p)
    : AlterTableInfo(AlterTableType::RENAME_COLUMN, data), old_name(std::move(old_name_p)),
      new_name(std::move(new_name_p)) {
}

RenameColumnInfo::RenameColumnInfo() : AlterTableInfo(AlterTableType::RENAME_COLUMN) {
}

RenameColumnInfo::~RenameColumnInfo() {
}

std::unique_ptr<AlterInfo> RenameColumnInfo::Copy() const {
	return std::make_unique<RenameColumnInfo>(GetAlterEntryData(), old_name, new_name);
}

std::string RenameColumnInfo::ToString() const {
	return absl::StrCat("ALTER TABLE ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " RENAME COLUMN ",
	                    SQLIdentifier::ToString(old_name), " TO ", SQLIdentifier::ToString(new_name), ";");
}

//===--------------------------------------------------------------------===//
// RenameFieldInfo
//===--------------------------------------------------------------------===//
RenameFieldInfo::RenameFieldInfo(const AlterEntryData &data, std::vector<Identifier> column_path_p, Identifier new_name_p)
    : AlterTableInfo(AlterTableType::RENAME_FIELD, data), column_path(std::move(column_path_p)),
      new_name(std::move(new_name_p)) {
}

RenameFieldInfo::RenameFieldInfo() : AlterTableInfo(AlterTableType::RENAME_FIELD) {
}

RenameFieldInfo::~RenameFieldInfo() {
}

std::unique_ptr<AlterInfo> RenameFieldInfo::Copy() const {
	return std::make_unique<RenameFieldInfo>(GetAlterEntryData(), column_path, new_name);
}

std::string RenameFieldInfo::ToString() const {
	return absl::StrCat("ALTER TABLE ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " RENAME COLUMN ",
	                    IdentifierPathToSQL(column_path), " TO ", SQLIdentifier::ToString(new_name), ";");
}

//===--------------------------------------------------------------------===//
// RenameTableInfo
//===--------------------------------------------------------------------===//
RenameTableInfo::RenameTableInfo() : AlterTableInfo(AlterTableType::RENAME_TABLE) {
}

RenameTableInfo::RenameTableInfo(const AlterEntryData &data, Identifier new_name_p)
    : AlterTableInfo(AlterTableType::RENAME_TABLE, data), new_table_name(std::move(new_name_p)) {
}

RenameTableInfo::~RenameTableInfo() {
}

std::unique_ptr<AlterInfo> RenameTableInfo::Copy() const {
	return std::make_unique<RenameTableInfo>(GetAlterEntryData(), new_table_name);
}

std::string RenameTableInfo::ToString() const {
	return absl::StrCat("ALTER TABLE ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " RENAME TO ",
	                    SQLIdentifier::ToString(new_table_name), ";");
}

//===--------------------------------------------------------------------===//
// AddColumnInfo
//===--------------------------------------------------------------------===//
AddColumnInfo::AddColumnInfo(ColumnDefinition new_column_p)
    : AlterTableInfo(AlterTableType::ADD_COLUMN), new_column(std::move(new_column_p)) {
}

AddColumnInfo::AddColumnInfo(const AlterEntryData &data, ColumnDefinition new_column_p, bool if_column_not_exists_p,
                             AddColumnConstraints add_column_constraints_p)
    : AlterTableInfo(AlterTableType::ADD_COLUMN, data), if_column_not_exists(if_column_not_exists_p),
      add_column_constraints(add_column_constraints_p), new_column(std::move(new_column_p)) {
}

AddColumnInfo::~AddColumnInfo() {
}

std::unique_ptr<AlterInfo> AddColumnInfo::Copy() const {
	return std::make_unique<AddColumnInfo>(GetAlterEntryData(), new_column.Copy(), if_column_not_exists,
	                                                add_column_constraints);
}

std::string AddColumnInfo::ToString() const {
	const bool has_default = new_column.HasDefaultValue();
	const auto compression = new_column.CompressionType();
	const bool has_compression = compression != CompressionType::COMPRESSION_AUTO;
	return absl::StrCat(
	    "ALTER TABLE ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " ADD COLUMN",
	    if_column_not_exists ? " IF NOT EXISTS" : "", " ", SQLIdentifier::ToString(new_column.Name()), " ",
	    new_column.Type().ToString(), add_column_constraints.add_not_null ? " NOT NULL" : "",
	    add_column_constraints.add_primary_key ? " PRIMARY KEY"
	    : add_column_constraints.add_unique    ? " UNIQUE"
	                                           : "",
	    has_default ? " DEFAULT " : "", has_default ? new_column.DefaultValue().ToString() : std::string(),
	    has_compression ? " USING COMPRESSION " : "",
	    has_compression ? CompressionTypeToString(compression) : "", ";");
}

//===--------------------------------------------------------------------===//
// AddFieldInfo
//===--------------------------------------------------------------------===//
AddFieldInfo::AddFieldInfo(ColumnDefinition new_field_p)
    : AlterTableInfo(AlterTableType::ADD_FIELD), new_field(std::move(new_field_p)) {
}

AddFieldInfo::AddFieldInfo(const AlterEntryData &data, std::vector<Identifier> column_path_p, ColumnDefinition new_field_p,
                           bool if_field_not_exists)
    : AlterTableInfo(AlterTableType::ADD_FIELD, data), if_field_not_exists(if_field_not_exists),
      column_path(std::move(column_path_p)), new_field(std::move(new_field_p)) {
}

AddFieldInfo::~AddFieldInfo() {
}

std::unique_ptr<AlterInfo> AddFieldInfo::Copy() const {
	return std::make_unique<AddFieldInfo>(GetAlterEntryData(), column_path, new_field.Copy(),
	                                               if_field_not_exists);
}

std::string AddFieldInfo::ToString() const {
	auto parents = absl::StrJoin(column_path, "", [](std::string *out, const Identifier &part) {
		absl::StrAppend(out, SQLIdentifier::ToString(part), ".");
	});
	return absl::StrCat("ALTER TABLE ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " ADD COLUMN ",
	                    if_field_not_exists ? "IF NOT EXISTS " : "", parents, new_field.ToSQLString(), ";");
}

//===--------------------------------------------------------------------===//
// RemoveColumnInfo
//===--------------------------------------------------------------------===//
RemoveColumnInfo::RemoveColumnInfo() : AlterTableInfo(AlterTableType::REMOVE_COLUMN) {
}

RemoveColumnInfo::RemoveColumnInfo(const AlterEntryData &data, std::string removed_column, bool if_column_exists,
                                   bool cascade)
    : AlterTableInfo(AlterTableType::REMOVE_COLUMN, data), if_column_exists(if_column_exists), cascade(cascade),
      removed_column(std::move(removed_column)) {
}
RemoveColumnInfo::~RemoveColumnInfo() {
}

std::unique_ptr<AlterInfo> RemoveColumnInfo::Copy() const {
	return std::make_unique<RemoveColumnInfo>(GetAlterEntryData(), removed_column.GetIdentifierName(),
	                                                   if_column_exists, cascade);
}

std::string RemoveColumnInfo::ToString() const {
	return absl::StrCat("ALTER TABLE ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " DROP COLUMN ",
	                    if_column_exists ? "IF EXISTS " : "", SQLIdentifier::ToString(removed_column),
	                    cascade ? " CASCADE" : "", ";");
}

//===--------------------------------------------------------------------===//
// RemoveFieldInfo
//===--------------------------------------------------------------------===//
RemoveFieldInfo::RemoveFieldInfo() : AlterTableInfo(AlterTableType::REMOVE_FIELD) {
}

RemoveFieldInfo::RemoveFieldInfo(const AlterEntryData &data, std::vector<Identifier> column_path_p, bool if_column_exists,
                                 bool cascade)
    : AlterTableInfo(AlterTableType::REMOVE_FIELD, data), if_column_exists(if_column_exists), cascade(cascade),
      column_path(std::move(column_path_p)) {
}
RemoveFieldInfo::~RemoveFieldInfo() {
}

std::unique_ptr<AlterInfo> RemoveFieldInfo::Copy() const {
	return std::make_unique<RemoveFieldInfo>(GetAlterEntryData(), column_path, if_column_exists, cascade);
}

std::string RemoveFieldInfo::ToString() const {
	return absl::StrCat("ALTER TABLE ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " DROP COLUMN ",
	                    if_column_exists ? "IF EXISTS " : "", IdentifierPathToSQL(column_path),
	                    cascade ? " CASCADE" : "", ";");
}

//===--------------------------------------------------------------------===//
// ChangeColumnTypeInfo
//===--------------------------------------------------------------------===//
ChangeColumnTypeInfo::ChangeColumnTypeInfo() : AlterTableInfo(AlterTableType::ALTER_COLUMN_TYPE) {
}

ChangeColumnTypeInfo::ChangeColumnTypeInfo(const AlterEntryData &data, std::vector<Identifier> column_path,
                                           LogicalType target_type, std::unique_ptr<ParsedExpression> expression,
                                           idx_t catalog_oid_p)
    : AlterTableInfo(AlterTableType::ALTER_COLUMN_TYPE, data), column_path(std::move(column_path)),
      target_type(std::move(target_type)), expression(std::move(expression)), catalog_oid(catalog_oid_p) {
}
ChangeColumnTypeInfo::~ChangeColumnTypeInfo() {
}

std::unique_ptr<AlterInfo> ChangeColumnTypeInfo::Copy() const {
	return std::make_unique<ChangeColumnTypeInfo>(GetAlterEntryData(), column_path, target_type,
	                                                       expression ? expression->Copy() : nullptr, catalog_oid);
}

std::string ChangeColumnTypeInfo::ToString() const {
	std::string_view collation;
	auto &type_info = target_type.GetTypeInfo();
	if (type_info.type == LogicalTypeInfoType::STRING_TYPE_INFO) {
		collation = type_info.Cast<StringTypeInfo>().collation;
	}
	return absl::StrCat("ALTER TABLE ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " ALTER COLUMN ",
	                    IdentifierPathToSQL(column_path), " TYPE ",
	                    target_type.IsValid() ? target_type.ToString() : std::string(), collation.empty() ? "" : " COLLATE ",
	                    collation.empty() ? std::string() : SQLIdentifier::ToString(collation),
	                    expression ? " USING " : "", expression ? expression->ToString() : std::string(), ";");
}

//===--------------------------------------------------------------------===//
// SetDefaultInfo
//===--------------------------------------------------------------------===//
SetDefaultInfo::SetDefaultInfo() : AlterTableInfo(AlterTableType::SET_DEFAULT) {
}

SetDefaultInfo::SetDefaultInfo(const AlterEntryData &data, std::vector<Identifier> column_path,
                               std::unique_ptr<ParsedExpression> new_default)
    : AlterTableInfo(AlterTableType::SET_DEFAULT, data), column_path(std::move(column_path)),
      expression(std::move(new_default)) {
}
SetDefaultInfo::~SetDefaultInfo() {
}

std::unique_ptr<AlterInfo> SetDefaultInfo::Copy() const {
	return std::make_unique<SetDefaultInfo>(GetAlterEntryData(), column_path,
	                                                 expression ? expression->Copy() : nullptr);
}

std::string SetDefaultInfo::ToString() const {
	return absl::StrCat("ALTER TABLE ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " ALTER COLUMN ",
	                    IdentifierPathToSQL(column_path), expression ? " SET DEFAULT " : " DROP DEFAULT",
	                    expression ? expression->ToString() : std::string(), ";");
}

//===--------------------------------------------------------------------===//
// SetColumnCompressionInfo
//===--------------------------------------------------------------------===//
SetColumnCompressionInfo::SetColumnCompressionInfo()
    : AlterTableInfo(AlterTableType::SET_COLUMN_COMPRESSION), compression_type(CompressionType::COMPRESSION_AUTO),
      compression_level(0) {
}

SetColumnCompressionInfo::SetColumnCompressionInfo(const AlterEntryData &data, Identifier column_name_p,
                                                   CompressionType compression_type_p, uint8_t compression_level_p)
    : AlterTableInfo(AlterTableType::SET_COLUMN_COMPRESSION, data), compression_type(compression_type_p),
      compression_level(compression_level_p), column_name(std::move(column_name_p)) {
}

SetColumnCompressionInfo::~SetColumnCompressionInfo() {
}

std::unique_ptr<AlterInfo> SetColumnCompressionInfo::Copy() const {
	return std::make_unique<SetColumnCompressionInfo>(GetAlterEntryData(), column_name, compression_type,
	                                                           compression_level);
}

std::string SetColumnCompressionInfo::ToString() const {
	const bool auto_compression = compression_type == CompressionType::COMPRESSION_AUTO;
	const bool has_level = !auto_compression && compression_level != 0;
	return absl::StrCat("ALTER TABLE ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " ALTER COLUMN ",
	                    SQLIdentifier::ToString(column_name), " SET COMPRESSION ",
	                    auto_compression ? "DEFAULT" : CompressionTypeToString(compression_type),
	                    has_level ? "(compression_level = " : "",
	                    has_level ? absl::StrCat(compression_level) : std::string(), has_level ? ")" : "", ";");
}

//===--------------------------------------------------------------------===//
// SetNotNullInfo
//===--------------------------------------------------------------------===//
SetNotNullInfo::SetNotNullInfo() : AlterTableInfo(AlterTableType::SET_NOT_NULL) {
}

SetNotNullInfo::SetNotNullInfo(const AlterEntryData &data, std::vector<Identifier> column_path)
    : AlterTableInfo(AlterTableType::SET_NOT_NULL, data), column_path(std::move(column_path)) {
}
SetNotNullInfo::~SetNotNullInfo() {
}

std::unique_ptr<AlterInfo> SetNotNullInfo::Copy() const {
	return std::make_unique<SetNotNullInfo>(GetAlterEntryData(), column_path);
}

std::string SetNotNullInfo::ToString() const {
	return absl::StrCat("ALTER TABLE ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " ALTER COLUMN ",
	                    IdentifierPathToSQL(column_path), " SET NOT NULL;");
}

//===--------------------------------------------------------------------===//
// DropNotNullInfo
//===--------------------------------------------------------------------===//
DropNotNullInfo::DropNotNullInfo() : AlterTableInfo(AlterTableType::DROP_NOT_NULL) {
}

DropNotNullInfo::DropNotNullInfo(const AlterEntryData &data, std::vector<Identifier> column_path)
    : AlterTableInfo(AlterTableType::DROP_NOT_NULL, data), column_path(std::move(column_path)) {
}
DropNotNullInfo::~DropNotNullInfo() {
}

std::unique_ptr<AlterInfo> DropNotNullInfo::Copy() const {
	return std::make_unique<DropNotNullInfo>(GetAlterEntryData(), column_path);
}

std::string DropNotNullInfo::ToString() const {
	return absl::StrCat("ALTER TABLE ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " ALTER COLUMN ",
	                    IdentifierPathToSQL(column_path), " DROP NOT NULL;");
}

//===--------------------------------------------------------------------===//
// AlterForeignKeyInfo
//===--------------------------------------------------------------------===//
AlterForeignKeyInfo::AlterForeignKeyInfo() : AlterTableInfo(AlterTableType::FOREIGN_KEY_CONSTRAINT) {
}

AlterForeignKeyInfo::AlterForeignKeyInfo(const AlterEntryData &data, Identifier fk_table, std::vector<Identifier> pk_columns,
                                         std::vector<Identifier> fk_columns, std::vector<PhysicalIndex> pk_keys,
                                         std::vector<PhysicalIndex> fk_keys, AlterForeignKeyType type_p)
    : AlterTableInfo(AlterTableType::FOREIGN_KEY_CONSTRAINT, data), type(type_p), fk_table(std::move(fk_table)),
      pk_columns(std::move(pk_columns)), fk_columns(std::move(fk_columns)), pk_keys(std::move(pk_keys)),
      fk_keys(std::move(fk_keys)) {
}
AlterForeignKeyInfo::~AlterForeignKeyInfo() {
}

std::unique_ptr<AlterInfo> AlterForeignKeyInfo::Copy() const {
	return std::make_unique<AlterForeignKeyInfo>(GetAlterEntryData(), fk_table, pk_columns, fk_columns,
	                                                      pk_keys, fk_keys, type);
}

std::string AlterForeignKeyInfo::ToString() const {
	throw NotImplementedException("NOT PARSABLE CURRENTLY");
}

//===--------------------------------------------------------------------===//
// Alter View
//===--------------------------------------------------------------------===//
AlterViewInfo::AlterViewInfo(AlterViewType type) : AlterInfo(AlterType::ALTER_VIEW), alter_view_type(type) {
}

AlterViewInfo::AlterViewInfo(AlterViewType type, const AlterEntryData &data)
    : AlterInfo(AlterType::ALTER_VIEW, data.GetQualifiedName(), data.if_not_found), alter_view_type(type) {
}
AlterViewInfo::~AlterViewInfo() {
}

CatalogType AlterViewInfo::GetCatalogType() const {
	return CatalogType::VIEW_ENTRY;
}

//===--------------------------------------------------------------------===//
// RenameViewInfo
//===--------------------------------------------------------------------===//
RenameViewInfo::RenameViewInfo() : AlterViewInfo(AlterViewType::RENAME_VIEW) {
}
RenameViewInfo::RenameViewInfo(const AlterEntryData &data, Identifier new_name_p)
    : AlterViewInfo(AlterViewType::RENAME_VIEW, data), new_view_name(std::move(new_name_p)) {
}
RenameViewInfo::~RenameViewInfo() {
}

std::unique_ptr<AlterInfo> RenameViewInfo::Copy() const {
	return std::make_unique<RenameViewInfo>(GetAlterEntryData(), new_view_name);
}

std::string RenameViewInfo::ToString() const {
	return absl::StrCat("ALTER VIEW ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " RENAME TO ",
	                    SQLIdentifier::ToString(new_view_name), ";");
}

//===--------------------------------------------------------------------===//
// AlterIndexInfo
//===--------------------------------------------------------------------===//
AlterIndexInfo::AlterIndexInfo(AlterIndexType type) : AlterInfo(AlterType::ALTER_INDEX), alter_index_type(type) {
}

AlterIndexInfo::AlterIndexInfo(AlterIndexType type, const AlterEntryData &data)
    : AlterInfo(AlterType::ALTER_INDEX, data.GetQualifiedName(), data.if_not_found), alter_index_type(type) {
}
AlterIndexInfo::~AlterIndexInfo() {
}

CatalogType AlterIndexInfo::GetCatalogType() const {
	return CatalogType::INDEX_ENTRY;
}

//===--------------------------------------------------------------------===//
// SetIndexOptionsInfo
//===--------------------------------------------------------------------===//
SetIndexOptionsInfo::SetIndexOptionsInfo() : AlterIndexInfo(AlterIndexType::SET_INDEX_OPTIONS) {
}
SetIndexOptionsInfo::SetIndexOptionsInfo(const AlterEntryData &data, case_insensitive_map_t<Value> options_p)
    : AlterIndexInfo(AlterIndexType::SET_INDEX_OPTIONS, data), options(std::move(options_p)) {
}
SetIndexOptionsInfo::~SetIndexOptionsInfo() {
}

std::unique_ptr<AlterInfo> SetIndexOptionsInfo::Copy() const {
	return std::make_unique<SetIndexOptionsInfo>(GetAlterEntryData(), options);
}

std::string SetIndexOptionsInfo::ToString() const {
	auto list = absl::StrJoin(options, ", ", [](std::string *out, const auto &option) {
		absl::StrAppend(out, SQLString::ToString(option.first), "=", option.second.ToSQLString());
	});
	return absl::StrCat("ALTER INDEX ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " SET (", list,
	                    ");");
}

//===--------------------------------------------------------------------===//
// ResetIndexOptionsInfo
//===--------------------------------------------------------------------===//
ResetIndexOptionsInfo::ResetIndexOptionsInfo() : AlterIndexInfo(AlterIndexType::RESET_INDEX_OPTIONS) {
}
ResetIndexOptionsInfo::ResetIndexOptionsInfo(const AlterEntryData &data, identifier_set_t options_p)
    : AlterIndexInfo(AlterIndexType::RESET_INDEX_OPTIONS, data), options(std::move(options_p)) {
}
ResetIndexOptionsInfo::~ResetIndexOptionsInfo() {
}

std::unique_ptr<AlterInfo> ResetIndexOptionsInfo::Copy() const {
	auto result = std::make_unique<ResetIndexOptionsInfo>(GetAlterEntryData(), options);
	result->values = values;
	return std::move(result);
}

std::string ResetIndexOptionsInfo::ToString() const {
	auto list = absl::StrJoin(options, ", ", SQLStringFormatter());
	return absl::StrCat("ALTER INDEX ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), " RESET (", list,
	                    ");");
}

//===--------------------------------------------------------------------===//
// AddConstraintInfo
//===--------------------------------------------------------------------===//
AddConstraintInfo::AddConstraintInfo() : AlterTableInfo(AlterTableType::ADD_CONSTRAINT) {
}

AddConstraintInfo::AddConstraintInfo(const AlterEntryData &data, std::unique_ptr<Constraint> constraint_p)
    : AlterTableInfo(AlterTableType::ADD_CONSTRAINT, data), constraint(std::move(constraint_p)) {
}

AddConstraintInfo::~AddConstraintInfo() {
}

std::unique_ptr<AlterInfo> AddConstraintInfo::Copy() const {
	return std::make_unique<AddConstraintInfo>(GetAlterEntryData(), constraint->Copy());
}

std::string AddConstraintInfo::ToString() const {
	return absl::StrCat("ALTER TABLE ", GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
	                    " ADD ", constraint->NameToString(), constraint->ToString(), ";");
}

//===--------------------------------------------------------------------===//
// DropConstraintInfo
//===--------------------------------------------------------------------===//
DropConstraintInfo::DropConstraintInfo() : AlterTableInfo(AlterTableType::DROP_CONSTRAINT) {
}

DropConstraintInfo::DropConstraintInfo(AlterEntryData data, std::string constraint_name_p, bool if_constraint_not_found_p,
                                       bool cascade_p)
    : AlterTableInfo(AlterTableType::DROP_CONSTRAINT, std::move(data)),
      if_constraint_not_found(if_constraint_not_found_p), cascade(cascade_p),
      constraint_name(std::move(constraint_name_p)) {
}

DropConstraintInfo::~DropConstraintInfo() {
}

std::unique_ptr<AlterInfo> DropConstraintInfo::Copy() const {
	return std::make_unique<DropConstraintInfo>(GetAlterEntryData(), constraint_name, if_constraint_not_found,
	                                                     cascade);
}

std::string DropConstraintInfo::ToString() const {
	return absl::StrCat("ALTER TABLE ", GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
	                    " DROP CONSTRAINT ", if_constraint_not_found ? "IF EXISTS " : "",
	                    SQLIdentifier::ToString(constraint_name), cascade ? " CASCADE" : "", ";");
}

//===--------------------------------------------------------------------===//
// RenameConstraintInfo
//===--------------------------------------------------------------------===//
RenameConstraintInfo::RenameConstraintInfo() : AlterTableInfo(AlterTableType::RENAME_CONSTRAINT) {
}

RenameConstraintInfo::RenameConstraintInfo(const AlterEntryData &data, std::string old_name_p, std::string new_name_p)
    : AlterTableInfo(AlterTableType::RENAME_CONSTRAINT, data), old_name(std::move(old_name_p)),
      new_name(std::move(new_name_p)) {
}

RenameConstraintInfo::~RenameConstraintInfo() {
}

std::unique_ptr<AlterInfo> RenameConstraintInfo::Copy() const {
	return std::make_unique<RenameConstraintInfo>(GetAlterEntryData(), old_name, new_name);
}

std::string RenameConstraintInfo::ToString() const {
	return absl::StrCat("ALTER TABLE ", GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
	                    " RENAME CONSTRAINT ", SQLIdentifier::ToString(old_name), " TO ",
	                    SQLIdentifier::ToString(new_name), ";");
}

//===--------------------------------------------------------------------===//
// SetTriggerFiringInfo
//===--------------------------------------------------------------------===//
SetTriggerFiringInfo::SetTriggerFiringInfo()
    : AlterTableInfo(AlterTableType::SET_TRIGGER_FIRING), firing(TriggerFiring::ORIGIN) {
}

SetTriggerFiringInfo::SetTriggerFiringInfo(const AlterEntryData &data, Identifier trigger_name_p,
                                           TriggerFiring firing_p)
    : AlterTableInfo(AlterTableType::SET_TRIGGER_FIRING, data), firing(firing_p),
      trigger_name(std::move(trigger_name_p)) {
}

SetTriggerFiringInfo::~SetTriggerFiringInfo() {
}

std::unique_ptr<AlterInfo> SetTriggerFiringInfo::Copy() const {
	return std::make_unique<SetTriggerFiringInfo>(GetAlterEntryData(), trigger_name, firing);
}

std::string SetTriggerFiringInfo::ToString() const {
	const auto action = [&]() -> std::string_view {
		switch (firing) {
		case TriggerFiring::ORIGIN:
			return " ENABLE TRIGGER ";
		case TriggerFiring::REPLICA:
			return " ENABLE REPLICA TRIGGER ";
		case TriggerFiring::ALWAYS:
			return " ENABLE ALWAYS TRIGGER ";
		case TriggerFiring::DISABLED:
			return " DISABLE TRIGGER ";
		}
		return {};
	}();
	return absl::StrCat("ALTER TABLE ", GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
	                    action, trigger_name.empty() ? "ALL" : "",
	                    trigger_name.empty() ? std::string() : SQLIdentifier::ToString(trigger_name), ";");
}

//===--------------------------------------------------------------------===//
// SetPartitionedByInfo
//===--------------------------------------------------------------------===//
SetPartitionedByInfo::SetPartitionedByInfo() : AlterTableInfo(AlterTableType::SET_PARTITIONED_BY) {
}

SetPartitionedByInfo::SetPartitionedByInfo(const AlterEntryData &data,
                                           std::vector<std::unique_ptr<ParsedExpression>> partition_keys_p)
    : AlterTableInfo(AlterTableType::SET_PARTITIONED_BY, data), partition_keys(std::move(partition_keys_p)) {
}

SetPartitionedByInfo::~SetPartitionedByInfo() {
}

std::unique_ptr<AlterInfo> SetPartitionedByInfo::Copy() const {
	std::vector<std::unique_ptr<ParsedExpression>> copied_partition_keys;
	for (auto &partition_key : partition_keys) {
		copied_partition_keys.push_back(partition_key->Copy());
	}
	return std::make_unique<SetPartitionedByInfo>(GetAlterEntryData(), std::move(copied_partition_keys));
}

std::string SetPartitionedByInfo::ToString() const {
	const bool reset = partition_keys.empty();
	auto keys = absl::StrJoin(partition_keys, ", ", ToStringFormatter());
	return absl::StrCat("ALTER TABLE ", GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
	                    reset ? " RESET PARTITIONED BY" : " SET PARTITIONED BY (", keys, reset ? "" : ")");
}

//===--------------------------------------------------------------------===//
// SetSortedByInfo
//===--------------------------------------------------------------------===//
SetSortedByInfo::SetSortedByInfo() : AlterTableInfo(AlterTableType::SET_SORTED_BY) {
}

SetSortedByInfo::SetSortedByInfo(const AlterEntryData &data, std::vector<OrderByNode> orders_p)
    : AlterTableInfo(AlterTableType::SET_SORTED_BY, data), orders(std::move(orders_p)) {
}

SetSortedByInfo::~SetSortedByInfo() {
}

std::unique_ptr<AlterInfo> SetSortedByInfo::Copy() const {
	std::vector<OrderByNode> copied_orders;
	for (auto &order_key : orders) {
		copied_orders.emplace_back(order_key.type, order_key.null_order, order_key.expression->Copy());
	}
	return std::make_unique<SetSortedByInfo>(GetAlterEntryData(), std::move(copied_orders));
}

std::string SetSortedByInfo::ToString() const {
	const bool reset = orders.empty();
	auto keys = absl::StrJoin(orders, ", ", ToStringFormatter());
	return absl::StrCat("ALTER TABLE ", GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
	                    reset ? " RESET SORTED BY" : " SET SORTED BY (", keys, reset ? "" : ")");
}

//===--------------------------------------------------------------------===//
// SetTblPropertiesInfo
//===--------------------------------------------------------------------===//
SetTableOptionsInfo::SetTableOptionsInfo() : AlterTableInfo(AlterTableType::SET_TABLE_OPTIONS) {
}

SetTableOptionsInfo::SetTableOptionsInfo(const AlterEntryData &data,
                                         case_insensitive_map_t<std::unique_ptr<ParsedExpression>> table_options)
    : AlterTableInfo(AlterTableType::SET_TABLE_OPTIONS, data), table_options(std::move(table_options)) {
}

SetTableOptionsInfo::~SetTableOptionsInfo() {
}

std::unique_ptr<AlterInfo> SetTableOptionsInfo::Copy() const {
	case_insensitive_map_t<std::unique_ptr<ParsedExpression>> table_options_copy;
	for (auto &option : table_options) {
		table_options_copy.emplace(option.first, option.second->Copy());
	}
	return std::make_unique<SetTableOptionsInfo>(GetAlterEntryData(), std::move(table_options_copy));
}

std::string SetTableOptionsInfo::ToString() const {
	auto list = absl::StrJoin(table_options, ", ", [](std::string *out, const auto &entry) {
		absl::StrAppend(out, SQLString::ToString(entry.first), "=", entry.second->ToString());
	});
	return absl::StrCat("ALTER TABLE ", GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
	                    " SET (", list, ")");
}

//===--------------------------------------------------------------------===//
// SetTblPropertiesInfo
//===--------------------------------------------------------------------===//
ResetTableOptionsInfo::ResetTableOptionsInfo() : AlterTableInfo(AlterTableType::RESET_TABLE_OPTIONS) {
}

ResetTableOptionsInfo::ResetTableOptionsInfo(const AlterEntryData &data, identifier_set_t table_options)
    : AlterTableInfo(AlterTableType::RESET_TABLE_OPTIONS, data), table_options(std::move(table_options)) {
}

ResetTableOptionsInfo::~ResetTableOptionsInfo() {
}

std::unique_ptr<AlterInfo> ResetTableOptionsInfo::Copy() const {
	auto result = std::make_unique<ResetTableOptionsInfo>(GetAlterEntryData(), table_options);
	result->values = values;
	return std::move(result);
}

std::string ResetTableOptionsInfo::ToString() const {
	auto list = absl::StrJoin(table_options, ", ", SQLStringFormatter());
	return absl::StrCat("ALTER TABLE ", GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
	                    " RESET (", list, ")");
}

} // namespace duckdb
