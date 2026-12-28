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

#include "server/catalog/statement/role.hpp"

#include <absl/strings/str_cat.h>

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/runtime/config.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/session.hpp"
#include "server/network/auth/credentials.hpp"
#include "server/network/auth/scram.hpp"
#include "server/parser/info/alter_role.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/remote/source.hpp"
#include "server/session/settings/config.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Change;
using sdb::catalog::Check;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::Object;
using sdb::catalog::ObjectPtr;
using sdb::catalog::Oid;
using sdb::catalog::RoleAccess;
using sdb::catalog::RoleDefinition;
using sdb::catalog::RoleUse;
using sdb::catalog::SettingsChange;

namespace {

constexpr std::string_view kOneRole =
  "This session has one role, and everything in it belongs to that role.";

bool HashesEmptyPassword(std::string_view role, std::string_view password) {
  if (sdb::network::IsMd5Verifier(password)) {
    return sdb::network::VerifyCleartextAgainstMd5(password, role, {});
  }
  const auto verifier = sdb::network::ParseScramVerifier(password);
  return verifier && sdb::network::VerifyCleartextAgainstScram(*verifier, {});
}

std::string StoredPassword(Change& change, std::string_view role,
                           std::string password) {
  if (password.empty() || HashesEmptyPassword(role, password)) {
    change.Notice("empty string is not a valid password, clearing password");
    return {};
  }
  if (sdb::network::IsScramVerifier(password) ||
      sdb::network::IsMd5Verifier(password)) {
    return password;
  }
  if (Settings::Get<"password_encryption", sdb::PasswordEncryption>(
        change.Context()) == sdb::PasswordEncryption::Md5) {
    return irs::pg::BuildMd5Verifier(role, password);
  }
  auto verifier = sdb::network::BuildScramVerifierString(password);
  if (!verifier) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("could not hash the password"));
  }
  return *std::move(verifier);
}

std::shared_ptr<const RoleDefinition> Defined(Change& change,
                                              std::string_view name,
                                              const RoleDefinition& before,
                                              RoleAttributes attributes) {
  if (auto& password = attributes.password;
      password && !attributes.null_password) {
    password = StoredPassword(change, name, *std::move(password));
  }
  return std::make_shared<const RoleDefinition>(
    WithAttributes(before, attributes));
}

void GrantToCreator(Change& change, const Object& role) {
  const auto& creator = change.Role();
  if (creator.superuser) {
    return;
  }
  const auto& member = change.Get(creator.role);
  ChangeMembership(change, {
                             .role = role,
                             .member = member,
                             .grantor = sdb::catalog::kBootstrapRole,
                             .admin = true,
                             .inherit = false,
                             .set = false,
                           });
  if (const auto self = sdb::GetCreateroleSelfGrant(change.Context());
      self.inherit || self.set) {
    ChangeMembership(change, {
                               .role = role,
                               .member = member,
                               .grantor = creator.role,
                               .admin = false,
                               .inherit = self.inherit,
                               .set = self.set,
                             });
  }
}

void CheckServersOf(const Change& change, Oid role) {
  const auto& after = change.After();
  const auto& owner = *after.Role(role, 0);
  after.Stored().ForEachIn(
    0, NameSet::Places, [&](std::string_view, const ObjectPtr& place) {
      if (place->header.kind == Kind::Server && place->header.owner == role) {
        sdb::catalog::CheckServer(*place, owner);
      }
    });
}

std::vector<Oid> OidsOf(Binder& binder, const std::vector<RoleSpec>& roles) {
  std::vector<Oid> oids;
  oids.reserve(roles.size());
  for (const auto& role : roles) {
    oids.push_back(FindRole(binder, role)->header.oid);
  }
  return oids;
}

std::string CheckedName(ClientContext& context, const RoleAccess& role,
                        std::string_view name) {
  const auto* option = RuntimeConfig::GetOptionByName(name);
  if (!option && !sdb::SessionSettings::IsCustomName(name)) {
    sdb::SessionSettings::ThrowUnrecognized(context, name);
  }
  sdb::SessionSettings::CheckChange(
    role, name, option ? option->access : SettingAccess{}, SetScope::SESSION);
  return std::string{option ? option->name : name};
}

void CheckValue(ClientContext& context, std::string_view name,
                std::string_view value) {
  if (const auto* option = RuntimeConfig::GetOptionByName(name)) {
    static_cast<void>(sdb::SessionSettings::ValueOf(
      context, option->name, option->type, Value{std::string{value}}));
  }
}

void ResetAll(const Change& change, SettingsChange& settings) {
  const auto* now = SettingsOf(change, settings.database, settings.role);
  if (!now) {
    return;
  }
  for (const auto& [name, value] : now->values) {
    if (sdb::SessionSettings::MayChange(
          change.Role(),
          sdb::SessionSettings::GetAccess(name).value_or(SettingAccess{}),
          SetScope::SESSION)) {
      settings.reset.push_back(name);
    }
  }
}

}  // namespace

BoundStatement BindCreateRole(Binder& binder, CreateRoleInfo& info) {
  constexpr std::string_view kCommand = "CREATE_ROLE";
  RequireInstance(binder, "CREATE ROLE", kOneRole);
  const Change checked{binder.context, binder.GetRunScope().get()};
  CheckNewRole(checked, info.attributes.set);
  if (auto skipped = SkipExisting(binder, kCommand, info, 0)) {
    return *std::move(skipped);
  }
  for (const auto* roles : {&info.in_roles, &info.members, &info.admins}) {
    for (const auto& role : *roles) {
      if (role.name == info.name.name) {
        sdb::catalog::ThrowMemberOf(role.name, role.name);
      }
    }
  }
  for (const auto& spec : info.in_roles) {
    CheckAdminOf(checked, *FindRole(binder, spec), RoleUse::Grant);
  }
  const auto oid = checked.NewOid(false);
  Writes(binder, oid);
  return BindChange(
    binder, kCommand,
    [header =
       NewHeader(checked, Kind::Role, oid, 0, std::string{info.name.name}),
     attributes = info.attributes, on_conflict = info.on_conflict,
     in_roles = OidsOf(binder, info.in_roles),
     members = OidsOf(binder, info.members),
     admins = OidsOf(binder, info.admins)](Change& change) {
      const auto* made =
        Create(change, {
                         .object = {.header = header,
                                    .definition = Defined(change, header.name,
                                                          {}, attributes)},
                         .on_conflict = on_conflict,
                       });
      if (!made) {
        return;
      }
      const auto grant = [&](const Object& role, const Object& member,
                             bool admin) {
        ChangeMembership(change, {
                                   .role = role,
                                   .member = member,
                                   .grantor = GrantorOfMembership(
                                     change, role, nullptr, false),
                                   .admin = admin,
                                 });
      };
      for (const auto role : in_roles) {
        grant(change.Get(role), *made, false);
      }
      GrantToCreator(change, *made);
      for (const auto member : members) {
        grant(*made, change.Get(member), false);
      }
      for (const auto admin : admins) {
        grant(*made, change.Get(admin), true);
      }
    });
}

BoundStatement BindAlterRole(Binder& binder, AlterRoleInfo& info) {
  RequireInstance(binder, "ALTER ROLE", kOneRole);
  const auto& role = *FindRole(binder, info.role);
  const auto oid = role.header.oid;
  CheckAlterRole(Change{binder.context, binder.GetRunScope().get()}, role,
                 info.attributes);
  if (oid == sdb::catalog::kBootstrapRole &&
      Has(info.attributes.clear, sdb::catalog::RoleOption::Superuser)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("permission denied to alter role"),
      ERR_DETAIL("The bootstrap superuser must have the SUPERUSER attribute."));
  }
  Writes(binder, oid);
  return BindChange(
    binder, "ALTER_ROLE", [oid, attributes = info.attributes](Change& change) {
      const auto& now = change.Get(oid);
      change.Put(now, Defined(change, now.header.name, now.As<RoleDefinition>(),
                              attributes));
      if (Has(attributes.clear, sdb::catalog::RoleOption::Superuser)) {
        CheckServersOf(change, oid);
      }
    });
}

BoundStatement BindAlterSettings(Binder& binder, AlterSettingsInfo& info) {
  RequireInstance(binder, "ALTER ROLE ... SET",
                  "Use SET to change a setting of this session.");
  auto& context = binder.context;
  const auto& caller = binder.CheckAs();
  SettingsChange settings;
  if (!info.role.empty()) {
    const auto& role = *FindRole(binder, info.role);
    CheckAlterRole(Change{context, binder.GetRunScope().get()}, role, {});
    settings.role = role.header.oid;
  }
  if (!info.database.empty()) {
    const ObjectName name{QualifiedName{info.database}};
    settings.database =
      FindTarget(binder,
                 {
                   .type = ObjectType::Database,
                   .name = name,
                   .use = info.role.empty() ? AclMode::Own : AclMode::NoRights,
                 })
        .object->header.oid;
    if (sdb::catalog::IsSession(settings.database)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("a temporary database has no settings of its own"));
    }
  } else if (info.all_roles && !caller.superuser) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("permission denied to alter setting"),
      ERR_DETAIL("Only roles with the SUPERUSER attribute may alter settings "
                 "globally."));
  }
  for (const auto& change : info.changes) {
    auto name = CheckedName(context, caller, change.name);
    if (change.from_current) {
      auto value = sdb::SessionSettings::CurrentText(
        context, binder.GetRunScope().get(), name);
      settings.set.emplace_back(std::move(name), std::move(value));
    } else if (change.value) {
      CheckValue(context, name, *change.value);
      settings.set.emplace_back(std::move(name), *change.value);
    } else {
      settings.reset.push_back(std::move(name));
    }
  }
  Writes(binder, sdb::catalog::kBootstrapRole);
  return BindChange(binder, "ALTER_SETTINGS",
                    [settings = std::move(settings),
                     reset_all = info.reset_all](Change& change) {
                      auto changed = settings;
                      if (reset_all) {
                        ResetAll(change, changed);
                      }
                      ChangeSettings(change, changed);
                    });
}

BoundStatement BindMembership(Binder& binder, MembershipInfo& info) {
  RequireInstance(binder, info.revoke ? "REVOKE" : "GRANT", kOneRole);
  const Change checked{binder.context, binder.GetRunScope().get()};
  const auto use = info.group    ? RoleUse::Members
                   : info.revoke ? RoleUse::Revoke
                                 : RoleUse::Grant;
  std::vector<Oid> roles;
  roles.reserve(info.roles.size());
  for (const auto& spec : info.roles) {
    const auto& role = *FindRole(binder, spec);
    if (info.group) {
      CheckNotReserved(role, "Cannot alter reserved roles.");
    }
    CheckAdminOf(checked, role, use);
    roles.push_back(role.header.oid);
  }
  const auto granted_by = info.granted_by.empty()
                            ? Oid{0}
                            : FindRole(binder, info.granted_by)->header.oid;
  Writes(binder, sdb::catalog::kBootstrapRole);
  return BindChange(
    binder, info.revoke ? "REVOKE" : "GRANT",
    [roles = std::move(roles), members = OidsOf(binder, info.members),
     granted_by, admin = info.admin_option, inherit = info.inherit_option,
     set = info.set_option, revoke = info.revoke,
     cascade = info.cascade](Change& change) {
      const auto* by = granted_by == 0 ? nullptr : &change.Get(granted_by);
      for (const auto oid : roles) {
        const auto& role = change.Get(oid);
        const auto grantor = GrantorOfMembership(change, role, by, revoke);
        for (const auto member : members) {
          ChangeMembership(change, {
                                     .role = role,
                                     .member = change.Get(member),
                                     .grantor = grantor,
                                     .admin = admin,
                                     .inherit = inherit,
                                     .set = set,
                                     .revoke = revoke,
                                     .cascade = cascade,
                                   });
        }
      }
    });
}

BoundStatement BindAlterOwned(Binder& binder, AlterOwnedInfo& info) {
  RequireInstance(binder, info.new_owner ? "REASSIGN OWNED" : "DROP OWNED",
                  kOneRole);
  const auto& view = binder.View();
  const auto database = CurrentPlace(binder).header.oid;
  const auto& caller = view.Roles().In(binder.CheckAs(), database);
  const std::string_view action = info.new_owner ? "reassign" : "drop";
  std::vector<Oid> roles;
  roles.reserve(info.roles.size());
  for (const auto& spec : info.roles) {
    const auto& role = *FindRole(binder, spec);
    if (!Check(view, caller, role, AclMode::Usage)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
        ERR_MSG("permission denied to ", action, " objects"),
        ERR_DETAIL("Only roles with privileges of role \"", role.header.name,
                   "\" may ", action, " objects owned by it."));
    }
    roles.push_back(role.header.oid);
  }
  Writes(binder, sdb::catalog::kBootstrapRole);
  if (!info.new_owner) {
    return BindChange(
      binder, "DROP_OWNED",
      [roles = std::move(roles), database, cascade = info.cascade](
        Change& change) { DropOwned(change, roles, database, cascade); });
  }
  const auto& new_owner = *FindRole(binder, *info.new_owner);
  Check(view, caller, new_owner, AclMode::SetRole).Require();
  return BindChange(binder, "REASSIGN_OWNED",
                    [roles = std::move(roles), database,
                     to = new_owner.header.oid](Change& change) {
                      ReassignOwned(change, roles, change.Get(to), database);
                    });
}

}  // namespace duckdb
