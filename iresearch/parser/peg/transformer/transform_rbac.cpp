////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/strip.h>

#include <iterator>
#include <limits>

#include "catalog/rights.h"
#include "catalog/search_path.h"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/parsed_data/alter_role_info.hpp"
#include "iresearch/parser/parsed_data/create_role_info.hpp"
#include "iresearch/parser/parsed_data/grant_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/alter_statement.hpp"
#include "iresearch/parser/statement/set_statement.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using sdb::catalog::AclMode;
using sdb::catalog::Kind;
using sdb::catalog::RoleOption;

Identifier NewRoleName(const RoleSpec& role) {
  if (role.type != RoleSpecType::NAME) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_RESERVED_NAME),
      ERR_MSG(role.ToString(), " cannot be used as a role name here"));
  }
  return role.name;
}

void Add(RoleAttributes& merged, const RoleAttributes& added) {
  const auto given = merged.set | merged.clear;
  if ((given & (added.set | added.clear)) != RoleOption::None ||
      (merged.connection_limit && added.connection_limit) ||
      (merged.valid_until && added.valid_until) ||
      (merged.password && added.password)) {
    PEGTransformerFactory::ThrowRedundantOptions();
  }
  merged.set = merged.set | added.set;
  merged.clear = merged.clear | added.clear;
  if (added.connection_limit) {
    merged.connection_limit = added.connection_limit;
  }
  if (added.valid_until) {
    merged.valid_until = added.valid_until;
  }
  if (added.password) {
    merged.password = added.password;
    merged.null_password = added.null_password;
  }
}

std::string SettingText(const ParsedExpression& value) {
  const auto type = value.GetExpressionType();
  return type == ExpressionType::VALUE_CONSTANT ||
             type == ExpressionType::COLUMN_REF
           ? PEGTransformerFactory::ConstantText(value)
           : value.ToString();
}

AclMode RightOf(std::string_view keyword, ObjectType type) {
  const auto right = sdb::catalog::ParsePrivilege(keyword, KindOf(type));
  if (!right) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_GRANT_OPERATION),
      ERR_MSG("invalid privilege type ", keyword, " for ",
              sdb::catalog::RightsOf(KindOf(type)).noun));
  }
  return *right;
}

void AddColumns(std::vector<ColumnRights>& columns,
                const PrivilegeClause& privilege, AclMode right) {
  for (const auto& column : privilege.columns) {
    const auto it = absl::c_find_if(
      columns, [&](const ColumnRights& entry) { return entry.column == column; });
    if (it == columns.end()) {
      columns.push_back({.column = column, .rights = right});
    } else {
      it->rights |= right;
    }
  }
}

ParsedGrant GrantOf(std::span<const PrivilegeClause> privileges,
                    ObjectType type, std::vector<RoleSpec> grantees,
                    bool of_defaults) {
  ParsedGrant grant;
  grant.grantees = std::move(grantees);
  for (const auto& privilege : privileges) {
    const bool all = privilege.keyword == "ALL";
    if (privilege.columns.empty()) {
      grant.all |= all;
      grant.rights |= RightOf(privilege.keyword, type);
      continue;
    }
    if (of_defaults || type != ObjectType::Table) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_GRANT_OPERATION),
        ERR_MSG(of_defaults ? "default privileges cannot be set for columns"
                            : "column privileges are only valid for relations"));
    }
    const auto right =
      sdb::catalog::ParsePrivilege(privilege.keyword, Kind::Table);
    if (!right || (!all && (*right & ~sdb::catalog::kColumnPrivileges) !=
                             AclMode::NoRights)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_GRANT_OPERATION),
        ERR_MSG("invalid privilege type ", privilege.keyword, " for column"));
    }
    AddColumns(grant.columns, privilege,
               *right & sdb::catalog::kColumnPrivileges);
  }
  return grant;
}

std::unique_ptr<GrantInfo> GrantOn(std::span<const PrivilegeClause> privileges,
                                   GrantTargetClause target,
                                   std::vector<RoleSpec> grantees,
                                   const std::optional<RoleSpec>& granted_by) {
  auto info = std::make_unique<GrantInfo>();
  info->type = target.type;
  info->objects = std::move(target.objects);
  info->all_in_schema = target.all_in_schema;
  info->grant = GrantOf(privileges, target.type, std::move(grantees), false);
  info->granted_by = granted_by.value_or(RoleSpec{});
  return info;
}

std::vector<RoleSpec> RolesOf(const std::vector<Identifier>& names) {
  std::vector<RoleSpec> roles;
  roles.reserve(names.size());
  for (const auto& name : names) {
    roles.emplace_back(name);
  }
  return roles;
}

std::optional<bool>& OptionOf(MembershipInfo& info, std::string_view name) {
  return name == "admin"     ? info.admin_option
         : name == "inherit" ? info.inherit_option
                             : info.set_option;
}

[[noreturn]] void ThrowNoRowSecurity() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("row-level security is not supported"));
}

std::unique_ptr<AlterSettingsInfo> SettingsOf(const SettingsClause& change) {
  auto info = std::make_unique<AlterSettingsInfo>();
  info->reset_all = change.reset_all;
  if (!change.reset_all) {
    info->changes.push_back(change.change);
  }
  return info;
}

}  // namespace

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateRoleStmt(
  PEGTransformer& transformer, std::string_view kind, const RoleSpec& role,
  const bool& with, std::optional<std::vector<RoleClause>> clauses) {
  auto info = std::make_unique<CreateRoleInfo>();
  info->name = NewRoleName(role);
  if (clauses) {
    for (auto& clause : *clauses) {
      Add(info->attributes, clause.attributes);
      absl::c_move(clause.in_roles, std::back_inserter(info->in_roles));
      absl::c_move(clause.members, std::back_inserter(info->members));
      absl::c_move(clause.admins, std::back_inserter(info->admins));
    }
  }
  auto& attributes = info->attributes;
  auto defaults = RoleOption::Inherit;
  if (kind == "user") {
    defaults = defaults | RoleOption::Login;
  }
  attributes.set = attributes.set | (defaults & ~attributes.clear);
  return info;
}

RoleClause PEGTransformerFactory::TransformRoleOptionClause(
  PEGTransformer& transformer, const RoleAttributes& attributes) {
  return {.attributes = attributes};
}

RoleClause PEGTransformerFactory::TransformInRoleClause(
  PEGTransformer& transformer, std::string_view kind,
  const std::vector<RoleSpec>& roles) {
  return {.in_roles = roles};
}

RoleClause PEGTransformerFactory::TransformRoleMembersClause(
  PEGTransformer& transformer, std::string_view kind,
  const std::vector<RoleSpec>& roles) {
  return {.members = roles};
}

RoleClause PEGTransformerFactory::TransformAdminClause(
  PEGTransformer& transformer, const std::vector<RoleSpec>& roles) {
  return {.admins = roles};
}

RoleAttributes PEGTransformerFactory::TransformRoleFlag(
  PEGTransformer& transformer, ParseResult& parse_result) {
  const auto written = KeywordsOf(parse_result);
  std::string_view keyword{written};
  const bool on = !absl::ConsumePrefix(&keyword, "NO");
  const auto* option = absl::c_find_if(
    sdb::catalog::kRoleOptions,
    [&](const auto& candidate) { return candidate.keyword == keyword; });
  RoleAttributes attributes;
  (on ? attributes.set : attributes.clear) = option->option;
  return attributes;
}

RoleAttributes PEGTransformerFactory::TransformConnLimitOption(
  PEGTransformer& transformer, const int64_t& limit) {
  return {.connection_limit = static_cast<int32_t>(limit)};
}

RoleAttributes PEGTransformerFactory::TransformValidUntilOption(
  PEGTransformer& transformer, std::string_view text) {
  timestamp_t until;
  if (Timestamp::TryConvertTimestamp(text.data(), text.size(), until, true) !=
      TimestampCastResult::SUCCESS) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
      ERR_MSG("invalid input syntax for type timestamp with time zone: \"",
              text, "\""));
  }
  return {.valid_until = timestamp_tz_t{until.value}};
}

RoleAttributes PEGTransformerFactory::TransformSysIdOption(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> number) {
  return {};
}

RoleAttributes PEGTransformerFactory::TransformPasswordNullOption(
  PEGTransformer& transformer) {
  return {.password = std::string{}, .null_password = true};
}

RoleAttributes PEGTransformerFactory::TransformPasswordOption(
  PEGTransformer& transformer, const std::optional<std::string>& encryption,
  std::string password) {
  if (encryption && *encryption == "unencrypted") {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("UNENCRYPTED PASSWORD is no longer supported"),
      ERR_HINT("Remove UNENCRYPTED to store the password in encrypted form "
               "instead."));
  }
  return {.password = std::move(password)};
}

int64_t PEGTransformerFactory::TransformConnectionLimit(
  PEGTransformer& transformer, const bool& negative,
  std::unique_ptr<ParsedExpression> number) {
  const auto& literal = number->Cast<ConstantExpression>().GetLiteral();
  const uint64_t most = negative ? 1 : std::numeric_limits<int32_t>::max();
  if (!literal.holds_magnitude || literal.magnitude > most) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("invalid connection limit: ", negative ? "-" : "",
                            literal.ToString()));
  }
  const auto value = static_cast<int64_t>(literal.magnitude);
  return negative ? -value : value;
}

RoleSpec PEGTransformerFactory::TransformSpecialRole(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return RoleSpec{EnumFromString<RoleSpecType>(KeywordsOf(parse_result))};
}

RoleSpec PEGTransformerFactory::TransformPlainRole(PEGTransformer& transformer,
                                                   const Identifier& name) {
  return RoleSpec{name};
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterRoleRename(
  PEGTransformer& transformer, std::string_view kind, const RoleSpec& role,
  const RoleSpec& new_name) {
  if (role.type != RoleSpecType::NAME) {
    NewRoleName(role);
  }
  auto info = std::make_unique<RenameInfo>();
  info->target = TargetOf(ObjectType::Role, false, role.name);
  info->new_name = NewRoleName(new_name);
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterRoleSettings(
  PEGTransformer& transformer, std::string_view kind, const RoleSpec& role,
  const std::optional<QualifiedName>& database, const SettingsClause& change) {
  auto info = SettingsOf(change);
  info->all_roles = role.empty();
  info->role = role;
  if (database) {
    info->database = database->name;
  }
  return info;
}

std::unique_ptr<AlterInfo>
PEGTransformerFactory::TransformAlterDatabaseSettingsStmt(
  PEGTransformer& transformer, const QualifiedName& database,
  const SettingsClause& change) {
  auto info = SettingsOf(change);
  info->database = database.name;
  return info;
}

RoleSpec PEGTransformerFactory::TransformAllRoles(PEGTransformer& transformer) {
  return {};
}

QualifiedName PEGTransformerFactory::TransformInDatabase(
  PEGTransformer& transformer, const QualifiedName& name) {
  return name;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterRoleAttributes(
  PEGTransformer& transformer, std::string_view kind, const RoleSpec& role,
  const bool& with, const std::vector<RoleAttributes>& options) {
  auto info = std::make_unique<AlterRoleInfo>();
  info->role = role;
  for (const auto& option : options) {
    Add(info->attributes, option);
  }
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterGroupStmt(
  PEGTransformer& transformer, const RoleSpec& group, std::string_view action,
  const std::vector<RoleSpec>& members) {
  auto info = std::make_unique<MembershipInfo>();
  info->group = true;
  info->revoke = action == "drop";
  info->roles.push_back(group);
  info->members = members;
  return info;
}

SettingsClause PEGTransformerFactory::TransformSetFromCurrentClause(
  PEGTransformer& transformer, const Identifier& name) {
  return {.change = {.name = std::string{name}, .from_current = true}};
}

SettingsClause PEGTransformerFactory::TransformSetClause(
  PEGTransformer& transformer, const Identifier& name,
  std::vector<std::unique_ptr<ParsedExpression>> values) {
  SettingChange change{.name = std::string{name}};
  if (values.size() == 1 &&
      values[0]->GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
    return {.change = std::move(change)};
  }
  if (!absl::EqualsIgnoreCase(name, "search_path")) {
    change.value = absl::StrJoin(
      values, ", ", [](std::string* out, const auto& value) {
        out->append(SettingText(*value));
      });
    return {.change = std::move(change)};
  }
  const auto statement =
    TransformStandardAssignment(transformer, {.name = name}, std::move(values));
  const auto& path = *statement->Cast<SetVariableStatement>().value;
  if (path.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("SET search_path: expected identifier or string literal"));
  }
  change.value =
    sdb::catalog::ToString(sdb::catalog::ParseSearchPath(ConstantText(path)));
  return {.change = std::move(change)};
}

SettingsClause PEGTransformerFactory::TransformResetAllClause(
  PEGTransformer& transformer) {
  return {.reset_all = true};
}

SettingsClause PEGTransformerFactory::TransformResetClause(
  PEGTransformer& transformer, const Identifier& name) {
  return {.change = {.name = std::string{name}}};
}

std::unique_ptr<AlterInfo>
PEGTransformerFactory::TransformAlterDefaultPrivilegesStmt(
  PEGTransformer& transformer,
  const std::optional<std::vector<RoleSpec>>& roles,
  const std::optional<std::vector<QualifiedName>>& schemas,
  std::unique_ptr<AlterInfo> action) {
  auto& info = action->Cast<DefaultPrivilegesInfo>();
  if (roles) {
    info.roles = *roles;
  }
  if (schemas) {
    info.schemas.reserve(schemas->size());
    for (const auto& schema : *schemas) {
      info.schemas.push_back(NameOf(ObjectType::Schema, schema).name);
    }
  }
  return action;
}

std::vector<RoleSpec> PEGTransformerFactory::TransformDefaultPrivForRole(
  PEGTransformer& transformer, std::string_view kind,
  const std::vector<RoleSpec>& roles) {
  return roles;
}

std::vector<QualifiedName> PEGTransformerFactory::TransformDefaultPrivInSchema(
  PEGTransformer& transformer, const std::vector<QualifiedName>& schemas) {
  return schemas;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformDefaultPrivGrant(
  PEGTransformer& transformer, const std::vector<PrivilegeClause>& privileges,
  const ObjectType& type, const std::vector<RoleSpec>& grantees,
  const bool& grant_option) {
  auto info = std::make_unique<DefaultPrivilegesInfo>();
  info->type = type;
  info->grant = GrantOf(privileges, type, grantees, true);
  info->grant.grant_option = grant_option;
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformDefaultPrivRevoke(
  PEGTransformer& transformer, const bool& grant_option,
  const std::vector<PrivilegeClause>& privileges, const ObjectType& type,
  const std::vector<RoleSpec>& grantees, const std::optional<bool>& cascade) {
  auto info = std::make_unique<DefaultPrivilegesInfo>();
  info->type = type;
  info->grant = GrantOf(privileges, type, grantees, true);
  info->grant.revoke = true;
  info->grant.grant_option = grant_option;
  info->grant.cascade = cascade.value_or(false);
  return info;
}

ObjectType PEGTransformerFactory::TransformDefaultPrivObjType(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformGrantStatement(
  PEGTransformer& transformer, std::unique_ptr<AlterInfo> info) {
  return std::make_unique<AlterStatement>(std::move(info));
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformRevokeStatement(
  PEGTransformer& transformer, std::unique_ptr<AlterInfo> info) {
  return std::make_unique<AlterStatement>(std::move(info));
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformGrantPrivileges(
  PEGTransformer& transformer, const std::vector<PrivilegeClause>& privileges,
  GrantTargetClause target, const std::vector<RoleSpec>& grantees,
  const bool& grant_option, const std::optional<RoleSpec>& granted_by) {
  auto info = GrantOn(privileges, std::move(target), grantees, granted_by);
  info->grant.grant_option = grant_option;
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformRevokePrivileges(
  PEGTransformer& transformer, const bool& grant_option,
  const std::vector<PrivilegeClause>& privileges, GrantTargetClause target,
  const std::vector<RoleSpec>& grantees,
  const std::optional<RoleSpec>& granted_by,
  const std::optional<bool>& cascade) {
  auto info = GrantOn(privileges, std::move(target), grantees, granted_by);
  info->grant.revoke = true;
  info->grant.grant_option = grant_option;
  info->grant.cascade = cascade.value_or(false);
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformGrantMembership(
  PEGTransformer& transformer, const std::vector<Identifier>& roles,
  const std::vector<RoleSpec>& members,
  const std::optional<std::vector<MemberOptionClause>>& options,
  const std::optional<RoleSpec>& granted_by) {
  auto info = std::make_unique<MembershipInfo>();
  info->roles = RolesOf(roles);
  info->members = members;
  info->granted_by = granted_by.value_or(RoleSpec{});
  if (options) {
    for (const auto& option : *options) {
      OptionOf(*info, option.name) = option.value;
    }
  }
  return info;
}

std::vector<RoleSpec> PEGTransformerFactory::TransformMemberList(
  PEGTransformer& transformer, const std::vector<RoleSpec>& members) {
  return members;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformRevokeMembership(
  PEGTransformer& transformer, const std::vector<Identifier>& roles,
  const std::vector<RoleSpec>& members,
  const std::optional<RoleSpec>& granted_by,
  const std::optional<bool>& cascade) {
  auto info = std::make_unique<MembershipInfo>();
  info->roles = RolesOf(roles);
  info->members = members;
  info->granted_by = granted_by.value_or(RoleSpec{});
  info->revoke = true;
  info->cascade = cascade.value_or(false);
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformRevokeMemberOption(
  PEGTransformer& transformer, std::string_view option,
  std::unique_ptr<AlterInfo> membership) {
  OptionOf(membership->Cast<MembershipInfo>(), option) = false;
  return membership;
}

RoleSpec PEGTransformerFactory::TransformGrantedBy(PEGTransformer& transformer,
                                                   const RoleSpec& role) {
  return role;
}

GrantTargetClause PEGTransformerFactory::TransformGrantAllInSchema(
  PEGTransformer& transformer, const ObjectType& type,
  const std::vector<QualifiedName>& schemas) {
  GrantTargetClause target{.type = type, .all_in_schema = true};
  target.objects.reserve(schemas.size());
  for (const auto& schema : schemas) {
    target.objects.push_back(NameOf(ObjectType::Schema, schema));
  }
  return target;
}

ObjectType PEGTransformerFactory::TransformGrantObjTypePlural(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

GrantTargetClause PEGTransformerFactory::TransformGrantRoutines(
  PEGTransformer& transformer, const ObjectType& type,
  const std::vector<ObjectName>& routines) {
  return {.type = type, .objects = routines};
}

GrantTargetClause PEGTransformerFactory::TransformGrantPlaces(
  PEGTransformer& transformer, const ObjectType& type,
  const std::vector<QualifiedName>& names) {
  return TransformGrantNamed(transformer, type, names);
}

ObjectType PEGTransformerFactory::TransformGrantPlaceType(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

GrantTargetClause PEGTransformerFactory::TransformGrantNamed(
  PEGTransformer& transformer, const std::optional<ObjectType>& type,
  const std::vector<QualifiedName>& names) {
  GrantTargetClause target{.type = type.value_or(ObjectType::Table)};
  target.objects.reserve(names.size());
  for (const auto& name : names) {
    target.objects.push_back(NameOf(target.type, name));
  }
  return target;
}

ObjectType PEGTransformerFactory::TransformGrantNamedType(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

std::vector<MemberOptionClause> PEGTransformerFactory::TransformMemberOptionList(
  PEGTransformer& transformer,
  const std::vector<MemberOptionClause>& options) {
  return options;
}

MemberOptionClause PEGTransformerFactory::TransformMemberOption(
  PEGTransformer& transformer, std::string name,
  const std::optional<bool>& value, const bool& option_keyword) {
  return {.name = std::move(name), .value = value.value_or(true)};
}

bool PEGTransformerFactory::TransformOptionBool(PEGTransformer& transformer,
                                                ParseResult& parse_result) {
  return KeywordsOf(parse_result) == "TRUE";
}

RoleSpec PEGTransformerFactory::TransformPublicGrantee(
  PEGTransformer& transformer) {
  return RoleSpec{Identifier{"public"}};
}

RoleSpec PEGTransformerFactory::TransformGroupGrantee(
  PEGTransformer& transformer, const RoleSpec& role) {
  return role;
}

std::vector<PrivilegeClause> PEGTransformerFactory::TransformAllPrivileges(
  PEGTransformer& transformer, const bool& privileges_keyword,
  const std::optional<std::vector<Identifier>>& columns) {
  PrivilegeClause all{.keyword = "ALL"};
  if (columns) {
    all.columns = *columns;
  }
  return {std::move(all)};
}

std::vector<PrivilegeClause> PEGTransformerFactory::TransformSomePrivileges(
  PEGTransformer& transformer, const std::vector<PrivilegeClause>& privileges) {
  return privileges;
}

PrivilegeClause PEGTransformerFactory::TransformPrivilege(
  PEGTransformer& transformer, std::string_view keyword,
  const std::optional<std::vector<Identifier>>& columns) {
  PrivilegeClause privilege{.keyword = absl::AsciiStrToUpper(keyword)};
  if (columns) {
    privilege.columns = *columns;
  }
  return privilege;
}

std::vector<Identifier> PEGTransformerFactory::TransformPrivilegeColumns(
  PEGTransformer& transformer, const std::vector<Identifier>& columns) {
  return columns;
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformReassignOwnedStatement(
  PEGTransformer& transformer, const std::vector<RoleSpec>& roles,
  const RoleSpec& new_owner) {
  auto info = std::make_unique<AlterOwnedInfo>();
  info->roles = roles;
  info->new_owner = new_owner;
  return std::make_unique<AlterStatement>(std::move(info));
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDropOwnedStatement(
  PEGTransformer& transformer, const std::vector<RoleSpec>& roles,
  const std::optional<bool>& cascade) {
  auto info = std::make_unique<AlterOwnedInfo>();
  info->roles = roles;
  info->cascade = cascade.value_or(false);
  return std::make_unique<AlterStatement>(std::move(info));
}

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreatePolicyStmt(
  PEGTransformer& transformer, ParseResult& parse_result) {
  ThrowNoRowSecurity();
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterPolicyStmt(
  PEGTransformer& transformer, ParseResult& parse_result) {
  ThrowNoRowSecurity();
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterRowSecurityStmt(
  PEGTransformer& transformer, ParseResult& parse_result) {
  ThrowNoRowSecurity();
}

DropInfo PEGTransformerFactory::TransformDropPolicy(
  PEGTransformer& transformer, ParseResult& parse_result) {
  ThrowNoRowSecurity();
}

}  // namespace duckdb
