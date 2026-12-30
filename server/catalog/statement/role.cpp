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

#include <absl/algorithm/container.h>
#include <absl/container/btree_map.h>
#include <absl/container/btree_set.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/substitute.h>

#include <memory>
#include <ranges>
#include <string_view>
#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/rights/role_walk.hpp"
#include "server/catalog/statement/alter.hpp"
#include "server/catalog/statement/describe.hpp"
#include "server/catalog/statement/drop.hpp"
#include "server/catalog/statement/grant.hpp"

namespace sdb::catalog {
namespace {

constexpr RoleOption kGivenByHolders =
  RoleOption::CreateDb | RoleOption::Replication | RoleOption::BypassRls;

[[noreturn]] void ThrowDenied(std::string message, std::string detail) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG(message),
                  ERR_DETAIL(detail));
}

struct Granted {
  const Object* object = nullptr;
  const MembershipDefinition* membership = nullptr;
};

std::vector<Granted> MembershipsIn(const Change& change, Oid role) {
  std::vector<Granted> granted;
  change.View().Stored().ForEachStartingWith(
    0, NameSet::Memberships, FrontOfMembershipName(role), [&](Oid oid) {
      if (const auto* object = change.Find(oid)) {
        granted.emplace_back(object, &object->As<MembershipDefinition>());
      }
    });
  change.ForEachChanged(
    Kind::Membership, [&](const Object* before, const Object* after) {
      const auto* membership =
        before ? nullptr : &after->As<MembershipDefinition>();
      if (membership && membership->role == role) {
        granted.emplace_back(after, membership);
      }
    });
  return granted;
}

const Object* FindMembership(const Change& change, Oid role, Oid member,
                             Oid grantor) {
  const auto name = MembershipName(role, member, grantor);
  return change.Find(
    change.After().Stored().Find(NameView{0, NameSet::Memberships, name}));
}

std::vector<RoleEdge> EdgesOf(const Change& change, Oid member) {
  std::vector<RoleEdge> edges{std::from_range,
                              change.View().Stored().Roles().EdgesOf(member)};
  change.ForEachChanged(
    Kind::Membership, [&](const Object* before, const Object* after) {
      const auto edge =
        EdgeOf((after ? after : before)->As<MembershipDefinition>());
      if (edge.member != member) {
        return;
      }
      std::erase_if(edges, [&](const RoleEdge& known) {
        return known.role == edge.role && known.grantor == edge.grantor;
      });
      if (after) {
        edges.push_back(edge);
      }
    });
  absl::c_sort(edges);
  return edges;
}

bool BelongsTo(const Change& change, Oid role, Oid other) {
  RoleWalk walk;
  return absl::c_linear_search(
    walk.From(role,
              [&](Oid member, const auto& reach) {
                for (const auto& edge : EdgesOf(change, member)) {
                  reach(edge.role);
                }
              }),
    other);
}

Oid BestAdmin(const Change& change, Oid member, Oid role) {
  if (member == role) {
    return 0;
  }
  RoleWalk walk;
  const auto inherited = walk.From(member, [&](Oid current, const auto& reach) {
    for (const auto& edge : EdgesOf(change, current)) {
      if (edge.inherit) {
        reach(edge.role);
      }
    }
  });
  const auto admin = absl::c_find_if(inherited, [&](Oid current) {
    return absl::c_any_of(EdgesOf(change, current), [&](const RoleEdge& edge) {
      return edge.role == role && edge.admin;
    });
  });
  return admin == inherited.end() ? 0 : *admin;
}

enum class RevokePlan : uint8_t {
  Keep,
  AdminOption,
  Whole,
};

class RevokePlanner {
 public:
  RevokePlanner(std::span<const Granted> granted, bool cascade)
    : _granted{granted},
      _cascade{cascade},
      plans(granted.size(), RevokePlan::Keep) {}

  void Revoke(size_t index, bool admin_only) {
    auto& plan = plans[index];
    if (plan == RevokePlan::Whole ||
        (plan == RevokePlan::AdminOption && admin_only)) {
      return;
    }
    const auto& membership = *_granted[index].membership;
    if (!membership.admin_option) {
      if (!admin_only) {
        plan = RevokePlan::Whole;
      }
      return;
    }
    plan = admin_only ? RevokePlan::AdminOption : RevokePlan::Whole;
    const auto holder = membership.member;
    if (Administers(holder)) {
      return;
    }
    for (size_t i = 0; i < _granted.size(); ++i) {
      if (_granted[i].membership->grantor != holder ||
          plans[i] == RevokePlan::Whole) {
        continue;
      }
      if (!_cascade) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
                        ERR_MSG("dependent privileges exist"),
                        ERR_HINT("Use CASCADE to revoke them too."));
      }
      Revoke(i, false);
    }
  }

  void RevokeFrom(Oid member) {
    for (size_t i = 0; i < _granted.size(); ++i) {
      if (_granted[i].membership->member == member) {
        Revoke(i, false);
      }
    }
  }

  bool Administers(Oid member) const {
    for (size_t i = 0; i < _granted.size(); ++i) {
      const auto& membership = *_granted[i].membership;
      if (membership.member == member && membership.admin_option &&
          plans[i] == RevokePlan::Keep) {
        return true;
      }
    }
    return false;
  }

 private:
  std::span<const Granted> _granted;
  bool _cascade;

 public:
  std::vector<RevokePlan> plans;
};

[[noreturn]] void ThrowBackToGrantor() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_GRANT_OPERATION),
    ERR_MSG("ADMIN option cannot be granted back to your own grantor"));
}

void NoticeMembership(Change& change, const MembershipChange& membership,
                      std::string_view what, bool warn) {
  const auto message = absl::StrCat(
    "role \"", membership.member.header.name, "\" ", what,
    " membership in role \"", membership.role.header.name, "\" by role \"",
    change.View().Get(membership.grantor).header.name, "\"");
  if (warn) {
    change.Warn(ERRCODE_WARNING, message);
  } else {
    change.Notice(message);
  }
}

void RevokeMembership(Change& change, const MembershipChange& membership) {
  const auto role = membership.role.header.oid;
  const auto* own = FindMembership(change, role, membership.member.header.oid,
                                   membership.grantor);
  if (!own) {
    NoticeMembership(change, membership, "has not been granted", true);
    return;
  }
  const auto& now = own->As<MembershipDefinition>();
  const auto granted =
    now.admin_option
      ? MembershipsIn(change, role)
      : std::vector<Granted>{{.object = own, .membership = &now}};
  RevokePlanner planner{granted, membership.cascade};
  const bool only_options =
    membership.admin || membership.inherit || membership.set;
  if (!only_options || membership.admin) {
    const auto it = absl::c_find_if(
      granted, [&](const Granted& each) { return each.object == own; });
    planner.Revoke(static_cast<size_t>(it - granted.begin()), only_options);
  }
  for (size_t i = 0; i < granted.size(); ++i) {
    const auto& object = *granted[i].object;
    if (planner.plans[i] == RevokePlan::Whole) {
      change.Drop(object.header.oid);
      continue;
    }
    const bool named = granted[i].object == own;
    if (planner.plans[i] == RevokePlan::Keep && !(named && only_options)) {
      continue;
    }
    auto definition =
      std::make_shared<MembershipDefinition>(*granted[i].membership);
    if (planner.plans[i] == RevokePlan::AdminOption) {
      definition->admin_option = false;
    }
    if (named && membership.inherit) {
      definition->inherit_option = false;
    }
    if (named && membership.set) {
      definition->set_option = false;
    }
    change.Put(object, std::move(definition));
  }
}

void GrantMembership(Change& change, const MembershipChange& membership) {
  const auto role = membership.role.header.oid;
  const auto member = membership.member.header.oid;
  if (BelongsTo(change, role, member)) {
    ThrowMemberOf(membership.role.header.name, membership.member.header.name);
  }
  if (membership.admin.value_or(false) &&
      membership.grantor != kBootstrapRole) {
    if (member == kBootstrapRole) {
      ThrowBackToGrantor();
    }
    const auto granted = MembershipsIn(change, role);
    RevokePlanner planner{granted, true};
    planner.RevokeFrom(member);
    if (!planner.Administers(membership.grantor)) {
      ThrowBackToGrantor();
    }
  }
  const auto* own = FindMembership(change, role, member, membership.grantor);
  auto definition = std::make_shared<MembershipDefinition>();
  if (own) {
    *definition = own->As<MembershipDefinition>();
  } else {
    definition->role = role;
    definition->member = member;
    definition->grantor = membership.grantor;
    definition->inherit_option =
      Has(membership.member.As<RoleDefinition>().options, RoleOption::Inherit);
  }
  definition->admin_option =
    membership.admin.value_or(definition->admin_option);
  definition->inherit_option =
    membership.inherit.value_or(definition->inherit_option);
  definition->set_option = membership.set.value_or(definition->set_option);
  if (!own) {
    change.Put({
      .header = {.oid = change.NewOid(false), .kind = Kind::Membership},
      .definition = std::move(definition),
    });
    return;
  }
  const auto& before = own->As<MembershipDefinition>();
  if (before.admin_option == definition->admin_option &&
      before.inherit_option == definition->inherit_option &&
      before.set_option == definition->set_option) {
    NoticeMembership(change, membership, "has already been granted", false);
    return;
  }
  change.Put(*own, std::move(definition));
}

class RoleUses {
 public:
  RoleUses(const Change& change, Oid role, std::span<const Oid> dropped)
    : _change{change},
      _observer{change.View(), change.Role()},
      _role{role},
      _place{change.Names().Scope().place} {
    absl::btree_set<Oid> users;
    change.View().ForEachReference(
      role, [&](const ReferenceKey& key) { users.insert(key.object); });
    for (const auto user : users) {
      if (const auto* object = change.Find(user)) {
        Add(*object, dropped);
      }
    }
  }

  std::string Describe() {
    for (const auto& [place, count] : _elsewhere) {
      _lines.push_back(absl::StrCat(count, count == 1 ? " object" : " objects",
                                    " in database ",
                                    _change.View().Get(place).header.name));
    }
    if (_hidden != 0) {
      _lines.push_back(OtherObjects(_hidden));
    }
    return absl::StrJoin(_lines, "\n");
  }

 private:
  void Add(const Object& object, std::span<const Oid> dropped) {
    const auto& header = object.header;
    if (header.kind == Kind::Setting) {
      return;
    }
    if (const auto* membership = object.If<MembershipDefinition>()) {
      if (membership->grantor == _role &&
          !absl::c_linear_search(dropped, membership->role) &&
          !absl::c_linear_search(dropped, membership->member)) {
        const auto& view = _change.View();
        _lines.push_back(absl::StrCat("privileges for membership of role ",
                                      view.Get(membership->member).header.name,
                                      " in role ",
                                      view.Get(membership->role).header.name));
      }
      return;
    }
    if (!_observer.Sees(object)) {
      ++_hidden;
      return;
    }
    const auto place = _change.View().PlaceOf(object);
    const bool elsewhere =
      place != 0 && place != _place && !IsPlace(header.kind);
    const auto add = [&](std::string_view how, Oid part) {
      if (elsewhere) {
        ++_elsewhere[place];
        return;
      }
      _lines.push_back(
        absl::StrCat(how, catalog::Describe(_change.Names(), object, part)));
    };
    const auto* privileges = object.If<DefaultPrivilegesDefinition>();
    if (header.owner == _role || (privileges && privileges->role == _role)) {
      add("owner of ", 0);
      return;
    }
    const auto is_named = [&](const Grant& grant) {
      return grant.role == _role || grant.grantor == _role;
    };
    if (absl::c_any_of(header.grants, is_named)) {
      add("privileges for ", 0);
    }
    for (const auto& part : header.parts) {
      if (absl::c_any_of(part.grants, is_named)) {
        add("privileges for ", part.oid);
      }
    }
  }

  const Change& _change;
  Observer _observer;
  Oid _role;
  Oid _place;
  std::vector<std::string> _lines;
  absl::btree_map<Oid, size_t> _elsewhere;
  size_t _hidden = 0;
};

void RequireNotSystemRole(std::span<const Oid> roles, const CatalogView& view,
                          std::string_view action) {
  if (absl::c_linear_search(roles, kBootstrapRole)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
      ERR_MSG("cannot ", action, " owned by role ",
              view.Get(kBootstrapRole).header.name,
              " because they are required by the database system"));
  }
}

template<typename Each>
void ForEachOwned(const Change& change, std::span<const Oid> roles, Oid place,
                  Each&& each) {
  const auto& view = change.View();
  for (const auto role : roles) {
    std::vector<Oid> seen;
    view.ForEachReference(role, [&](const ReferenceKey& key) {
      if (seen.empty() || seen.back() != key.object) {
        seen.push_back(key.object);
      }
    });
    for (const auto oid : seen) {
      const auto* object = change.Find(oid);
      const auto in = object ? view.PlaceOf(*object) : 0;
      if (object && (in == 0 || in == place || IsPlace(object->header.kind))) {
        each(role, *object);
      }
    }
  }
}

}  // namespace

void ThrowRoleDropped(Oid role) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                  ERR_MSG("role ", role, " was concurrently dropped"));
}

void ThrowMemberOf(std::string_view role, std::string_view member) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_GRANT_OPERATION),
    ERR_MSG("role \"", role, "\" is a member of role \"", member, "\""));
}

void CheckAdminOf(const Change& change, const Object& role, RoleUse use) {
  if (use == RoleUse::Grant && role.header.oid == kDatabaseOwner) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("role \"", role.header.name, "\" cannot have explicit members"));
  }
  const auto& caller = change.Role();
  if (caller.superuser) {
    return;
  }
  const auto verb = [&] -> std::string_view {
    switch (use) {
      case RoleUse::Alter:
      case RoleUse::Members:
        return "alter";
      case RoleUse::Rename:
        return "rename";
      case RoleUse::Drop:
        return "drop";
      case RoleUse::Grant:
        return "grant";
      case RoleUse::Revoke:
        return "revoke";
    }
  }();
  const auto& name = role.header.name;
  const bool grant = use == RoleUse::Grant || use == RoleUse::Revoke;
  const bool membership = grant || use == RoleUse::Members;
  auto message = absl::StrCat("permission denied to ", verb, " role",
                              grant ? absl::StrCat(" \"", name, "\"") : "");
  if (Has(role.As<RoleDefinition>().options, RoleOption::Superuser)) {
    ThrowDenied(std::move(message),
                absl::StrCat("Only roles with the SUPERUSER attribute may ",
                             verb, " roles with the SUPERUSER attribute."));
  }
  if (Check(change.View(), caller, role,
            membership ? AclMode::Admin : AclMode::Own)) {
    return;
  }
  auto detail = use == RoleUse::Members
                  ? absl::StrCat("Only roles with the ADMIN option on role \"",
                                 name, "\" may add or drop members.")
                : membership
                  ? absl::StrCat("Only roles with the ADMIN option on role \"",
                                 name, "\" may ", verb, " this role.")
                  : absl::StrCat(
                      "Only roles with the CREATEROLE attribute and the ADMIN "
                      "option on role \"",
                      name, "\" may ", verb, " this role.");
  ThrowDenied(std::move(message), std::move(detail));
}

void CheckNotReserved(const Object& role, std::string_view detail) {
  if (IsBuiltin(role.header.oid)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_RESERVED_NAME),
                    ERR_MSG("role name \"", role.header.name, "\" is reserved"),
                    ERR_DETAIL(detail));
  }
}

void CheckNewRole(const Change& change, RoleOption options) {
  const auto& caller = change.Role();
  Check(caller, StatementRule::CreateRole).Require();
  struct AttributeRule {
    RoleOption option;
    StatementRule rule;
  };
  static constexpr AttributeRule kRules[] = {
    {RoleOption::Superuser, StatementRule::CreateSuperuserRole},
    {RoleOption::CreateDb, StatementRule::CreateCreateDbRole},
    {RoleOption::Replication, StatementRule::CreateReplicationRole},
    {RoleOption::BypassRls, StatementRule::CreateBypassRlsRole},
  };
  for (const auto& [option, rule] : kRules) {
    if (Has(options, option)) {
      Check(caller, rule).Require();
    }
  }
}

void CheckAlterRole(const Change& change, const Object& role,
                    const duckdb::RoleAttributes& attributes) {
  static constexpr std::string_view kDenied = "permission denied to alter role";
  CheckNotReserved(role, "Cannot alter reserved roles.");
  const auto& caller = change.Role();
  if (caller.superuser) {
    return;
  }
  if (Has(role.As<RoleDefinition>().options, RoleOption::Superuser)) {
    ThrowDenied(std::string{kDenied},
                "Only roles with the SUPERUSER attribute may alter roles with "
                "the SUPERUSER attribute.");
  }
  const auto changed = attributes.set | attributes.clear;
  if (Has(changed, RoleOption::Superuser)) {
    ThrowDenied(std::string{kDenied},
                "Only roles with the SUPERUSER attribute may change the "
                "SUPERUSER attribute.");
  }
  const bool admin =
    static_cast<bool>(Check(change.View(), caller, role, AclMode::Own));
  const bool other = role.header.oid != caller.role;
  if (!admin && (other || changed != RoleOption::None ||
                 attributes.connection_limit || attributes.valid_until)) {
    if (attributes.password && changed == RoleOption::None &&
        !attributes.connection_limit && !attributes.valid_until) {
      ThrowDenied(std::string{kDenied},
                  "To change another role's password, the current user must "
                  "have the CREATEROLE attribute and the ADMIN option on the "
                  "role.");
    }
    ThrowDenied(std::string{kDenied},
                absl::StrCat("Only roles with the CREATEROLE attribute and the "
                             "ADMIN option on role \"",
                             role.header.name, "\" may alter this role."));
  }
  for (const auto& [option, keyword] : kRoleOptions) {
    if (Has(kGivenByHolders, option) && Has(changed, option) &&
        !caller.Is(option)) {
      ThrowDenied(
        std::string{kDenied},
        absl::Substitute(
          "Only roles with the $0 attribute may change the $0 attribute.",
          keyword));
    }
  }
}

RoleDefinition WithAttributes(RoleDefinition role,
                              const duckdb::RoleAttributes& attributes) {
  role.options = (role.options | attributes.set) & ~attributes.clear;
  if (attributes.connection_limit) {
    role.connection_limit = *attributes.connection_limit;
  }
  if (attributes.valid_until) {
    role.valid_until = *attributes.valid_until;
  }
  if (attributes.password) {
    role.password = *attributes.password;
  }
  return role;
}

void RenameRole(Change& change, const Object& role, std::string new_name,
                Oid session_role, Oid current_role) {
  const auto oid = role.header.oid;
  if (oid == session_role || oid == current_role) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(oid == session_role ? "session" : "current",
                            " user cannot be renamed"));
  }
  CheckNotReserved(role, "Role names starting with \"pg_\" are reserved.");
  CheckAdminOf(change, role, RoleUse::Rename);
  if (oid == kBootstrapRole) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_IN_USE),
      ERR_MSG("cannot rename role \"", role.header.name,
              "\" because it is required by the database system"));
  }
  Rename(change, role, std::move(new_name));
  const auto& definition = role.As<RoleDefinition>();
  if (definition.password.starts_with("md5")) {
    auto cleared = std::make_shared<RoleDefinition>(definition);
    cleared->password.clear();
    change.Put(*change.Find(oid), std::move(cleared));
    change.Notice("MD5 password cleared because of role rename");
  }
}

void DropRoles(Change& change, std::span<const Object* const> roles,
               Oid session_role, Oid current_role) {
  std::vector<Oid> dropped;
  dropped.reserve(roles.size());
  for (const auto* role : roles) {
    const auto oid = role->header.oid;
    if (oid == current_role || oid == change.Role().role ||
        oid == session_role) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_OBJECT_IN_USE),
        ERR_MSG(
          oid == session_role && oid != current_role ? "session" : "current",
          " user cannot be dropped"));
    }
    if (IsBuiltin(oid) || oid == kBootstrapRole) {
      THROW_SQL_ERROR(
        ERR_CODE(IsBuiltin(oid) ? ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST
                                : ERRCODE_OBJECT_IN_USE),
        ERR_MSG("cannot drop role ", role->header.name,
                " because it is required by the database system"));
    }
    CheckAdminOf(change, *role, RoleUse::Drop);
    dropped.push_back(oid);
  }
  for (const auto* role : roles) {
    if (auto uses = RoleUses{change, role->header.oid, dropped}.Describe();
        !uses.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
        ERR_MSG("role \"", role->header.name,
                "\" cannot be dropped because some objects depend on it"),
        ERR_DETAIL(uses));
    }
  }
  std::vector<Dropped> targets;
  targets.reserve(roles.size());
  for (const auto* role : roles) {
    targets.emplace_back(role);
  }
  Drop(change, targets, false);
}

Oid GrantorOfMembership(const Change& change, const Object& role,
                        const Object* granted_by, bool revoke) {
  const auto& caller = change.Role();
  if (!granted_by) {
    if (caller.superuser) {
      return kBootstrapRole;
    }
    const auto admin = BestAdmin(change, caller.role, role.header.oid);
    if (admin == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_GRANT_OPERATION),
                      ERR_MSG("no possible grantors"));
    }
    return admin;
  }
  const auto& name = granted_by->header.name;
  if (!Check(change.View(), caller, *granted_by, AclMode::Usage)) {
    if (revoke) {
      ThrowDenied(absl::StrCat("permission denied to revoke privileges granted "
                               "by role \"",
                               name, "\""),
                  absl::StrCat("Only roles with privileges of role \"", name,
                               "\" may revoke privileges granted by this "
                               "role."));
    }
    ThrowDenied(absl::StrCat("permission denied to grant privileges as role \"",
                             name, "\""),
                absl::StrCat("Only roles with privileges of role \"", name,
                             "\" may grant privileges as this role."));
  }
  const auto grantor = granted_by->header.oid;
  if (!revoke && grantor != kBootstrapRole &&
      BestAdmin(change, grantor, role.header.oid) != grantor) {
    ThrowDenied(
      absl::StrCat("permission denied to grant privileges as role \"", name,
                   "\""),
      absl::StrCat("The grantor must have the ADMIN option on role \"",
                   role.header.name, "\"."));
  }
  return grantor;
}

void ChangeMembership(Change& change, const MembershipChange& membership) {
  if (!membership.revoke) {
    if (membership.member.header.oid == kDatabaseOwner) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("role \"", membership.member.header.name,
                              "\" cannot be a member of any role"));
    }
    GrantMembership(change, membership);
    return;
  }
  RevokeMembership(change, membership);
}

const SettingDefinition* SettingsOf(const Change& change, Oid database,
                                    Oid role) {
  const auto name = SettingName(role);
  const auto oid =
    change.View().Stored().Find(NameView{database, NameSet::Settings, name});
  const auto* object = change.Find(oid);
  return object ? &object->As<SettingDefinition>() : nullptr;
}

void ChangeSettings(Change& change, const SettingsChange& settings) {
  const auto name = SettingName(settings.role);
  const auto oid = change.View().Stored().Find(
    NameView{settings.database, NameSet::Settings, name});
  const auto* before = change.Find(oid);
  auto definition = std::make_shared<SettingDefinition>();
  if (before) {
    *definition = before->As<SettingDefinition>();
  } else {
    definition->database = settings.database;
    definition->role = settings.role;
  }
  for (const auto& reset : settings.reset) {
    definition->values.erase(reset);
  }
  for (const auto& [setting, value] : settings.set) {
    definition->values.insert_or_assign(setting, value);
  }
  if (!definition->values.empty()) {
    change.Put({
      .header = before
                  ? before->header
                  : Header{.oid = change.NewOid(false), .kind = Kind::Setting},
      .definition = std::move(definition),
    });
  } else if (before) {
    change.Drop(oid);
  }
}

void ReassignOwned(Change& change, std::span<const Oid> roles,
                   const Object& new_owner, Oid database) {
  const auto& view = change.View();
  RequireNotSystemRole(roles, view, "reassign ownership of objects");
  const auto to = new_owner.header.oid;
  const auto needs_check = [&](const Object& object) {
    const auto kind = object.header.kind;
    const auto* schema = change.Find(view.SchemaOf(object));
    return !schema || (schema->header.owner != to && !IsRelation(kind) &&
                       kind != Kind::Type);
  };
  for (const bool schemas : {true, false}) {
    ForEachOwned(change, roles, database, [&](Oid role, const Object& object) {
      if (object.header.owner != role || role == to ||
          (object.header.kind == Kind::Schema) != schemas) {
        return;
      }
      if (needs_check(object)) {
        CheckNewOwner(change, object, new_owner);
      }
      GiveTo(change, object, to);
    });
  }
}

void DropOwned(Change& change, std::span<const Oid> roles, Oid database,
               bool cascade) {
  RequireNotSystemRole(roles, change.View(), "drop objects");
  std::vector<Dropped> targets;
  ForEachOwned(change, roles, database, [&](Oid role, const Object& object) {
    const auto* privileges = object.If<DefaultPrivilegesDefinition>();
    if (privileges ? privileges->role == role
                   : object.header.owner == role && object.header.parent != 0 &&
                       object.header.kind != Kind::Subscription) {
      targets.emplace_back(&object);
    }
  });
  if (!targets.empty()) {
    Drop(change, targets, cascade);
  }
  ForEachOwned(change, roles, database, [&](Oid role, const Object& object) {
    const auto* membership = object.If<MembershipDefinition>();
    if (membership && membership->grantor == role) {
      ChangeMembership(change, {
                                 .role = change.Get(membership->role),
                                 .member = change.Get(membership->member),
                                 .grantor = role,
                                 .revoke = true,
                                 .cascade = true,
                               });
    } else if (object.header.owner != role) {
      RevokeAll(change, object, role);
    }
  });
}

}  // namespace sdb::catalog
