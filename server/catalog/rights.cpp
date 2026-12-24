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

#include "catalog/rights.h"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/substitute.h>

#include <bit>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/dispatch.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iterator>
#include <utility>

#include "catalog/builtin.h"
#include "catalog/definition.h"
#include "catalog/names.h"

namespace sdb::catalog {
namespace {

using Denial = PrivilegeCheck::Denial;

constexpr auto kRules = AclMode::See | AclMode::Own | AclMode::Drop |
                        AclMode::Rename | AclMode::Create | AclMode::SetRole;

constexpr bool Any(AclMode use, AclMode modes) noexcept {
  return (use & modes) != AclMode::NoRights;
}

constexpr const KindRights& RightsFor(Kind kind) noexcept {
  return RightsOf(kind == Kind::SystemTable || kind == Kind::Index
                    ? Kind::Table
                    : kind);
}

constexpr bool Fits(AclMode use, Kind kind) noexcept {
  const auto& rights = RightsFor(kind);
  auto known = rights.privileges;
  if (rights.routine) {
    known |= AclMode::Execute;
  }
  if (kind == Kind::Role) {
    known |= AclMode::Usage;
  }
  return !Any(use & kGrantable, ~known);
}

bool IsTemporarySchema(const Object& object) noexcept {
  const auto& header = object.header;
  return header.kind == Kind::Schema && header.parent == 0 &&
         IsSession(header.oid);
}

bool Reaches(const RoleAccess& role, const Grant& grant) {
  return grant.role == kPublic || role.Uses(grant.role);
}

AclMode Granted(const RoleAccess& role, std::span<const Grant> grants,
                AclMode Grant::* field) {
  auto granted = AclMode::NoRights;
  for (const auto& grant : grants) {
    if (Reaches(role, grant)) {
      granted |= grant.*field;
    }
  }
  return granted;
}

AclMode PredefinedRights(const RoleAccess& role, const KindRights& kind) {
  auto rights = AclMode::NoRights;
  if (role.Uses(duckdb::RoleCapability::ReadAllData)) {
    rights |= kind.read_all_data;
  }
  if (role.Uses(duckdb::RoleCapability::WriteAllData)) {
    rights |= kind.write_all_data;
  }
  if (role.Uses(duckdb::RoleCapability::Maintain)) {
    rights |= kind.maintain;
  }
  return rights;
}

AclMode PublicRightsOfUnowned(const Object& object) {
  if (!IsBuiltin(object.header.oid)) {
    return kGrantable & ~AclMode::Create;
  }
  switch (object.header.kind) {
    case Kind::SystemTable:
      return object.As<SystemTableDefinition>().superuser_only
               ? AclMode::NoRights
               : AclMode::Select;
    case Kind::View:
      return AclMode::Select;
    case Kind::Schema:
      return AclMode::Usage;
    default:
      return kGrantable & ~AclMode::Create;
  }
}

bool HoldsRole(const RoleAccess& role, Oid other, AclMode use) {
  const auto wanted =
    use & (AclMode::Usage | AclMode::Member | AclMode::Admin);
  auto held = AclMode::NoRights;
  if (role.MemberOf(other)) {
    held |= AclMode::Usage;
  }
  if (role.BelongsTo(other)) {
    held |= AclMode::Member;
  }
  if (role.AdminOf(other)) {
    held |= AclMode::Admin;
  }
  held &= wanted;
  return Any(use, AclMode::Any) && wanted != AclMode::NoRights
           ? held != AclMode::NoRights
           : held == wanted;
}

bool ExecutesBuiltin(const RoleAccess& role, const Object& function) {
  const auto required = irs::Resolve<BuiltinFunctionAxis>(
    function.header.kind,
    [&]<typename D> { return function.As<D>().required; });
  return required == duckdb::RoleCapability::None ||
         role.Uses(kBootstrapRole) ||
         (required != duckdb::RoleCapability::Superuser && role.Uses(required));
}

struct StatementRequirement {
  RoleOption option = RoleOption::None;
  duckdb::RoleCapability capability = duckdb::RoleCapability::None;
  std::string_view message = "permission denied: superuser required";
  std::string_view detail;
  std::string_view hint;
};

constexpr StatementRequirement RequirementOf(StatementRule rule) {
  switch (rule) {
    using enum StatementRule;
    case Export:
    case CopyDatabase:
    case Detach:
    case Attach:
    case CreateSecret:
    case DropSecret:
      return {};
    case CreateTablespace:
      return {
        .message = "permission denied to create tablespace \"$0\"",
        .hint = "Must be superuser to create a tablespace.",
      };
    case CreateDatabase:
      return {
        .option = RoleOption::CreateDb,
        .message = "permission denied to create database",
      };
    case AlterDatabaseOwner:
      return {
        .option = RoleOption::CreateDb,
        .message = "permission denied to change owner of database",
      };
    case CreateSubscription:
      return {
        .capability = duckdb::RoleCapability::CreateSubscription,
        .message = "permission denied to create subscription",
        .detail = "Only roles with privileges of the "
                  "\"pg_create_subscription\" role may create subscriptions.",
      };
    case CreateRole:
      return {
        .option = RoleOption::CreateRole,
        .message = "permission denied to create role",
        .detail = "Only roles with the CREATEROLE attribute may create roles.",
      };
    case CreateSuperuserRole:
      return {
        .option = RoleOption::Superuser,
        .message = "permission denied to create role",
        .detail = "Only roles with the SUPERUSER attribute may create roles "
                  "with the SUPERUSER attribute.",
      };
    case CreateCreateDbRole:
      return {
        .option = RoleOption::CreateDb,
        .message = "permission denied to create role",
        .detail = "Only roles with the CREATEDB attribute may create roles "
                  "with the CREATEDB attribute.",
      };
    case CreateReplicationRole:
      return {
        .option = RoleOption::Replication,
        .message = "permission denied to create role",
        .detail = "Only roles with the REPLICATION attribute may create roles "
                  "with the REPLICATION attribute.",
      };
    case CreateBypassRlsRole:
      return {
        .option = RoleOption::BypassRls,
        .message = "permission denied to create role",
        .detail = "Only roles with the BYPASSRLS attribute may create roles "
                  "with the BYPASSRLS attribute.",
      };
    case DropRole:
      return {
        .option = RoleOption::CreateRole,
        .message = "permission denied to drop role",
        .detail = "Only roles with the CREATEROLE attribute and the ADMIN "
                  "option on the target roles may drop roles.",
      };
    case Checkpoint:
      return {
        .capability = duckdb::RoleCapability::Checkpoint,
        .message = "permission denied to execute CHECKPOINT command",
        .detail = "Only roles with privileges of the \"pg_checkpoint\" role "
                  "may execute this command.",
      };
    case SetSessionAuthorization:
      return {
        .message = "permission denied to set session authorization \"$0\"",
      };
  }
}

std::string_view NounOf(const Object& object) {
  if (const auto* function = object.If<FunctionDefinition>();
      function && function->type == FunctionDefinition::Type::Procedure) {
    return "procedure";
  }
  switch (object.header.kind) {
    case Kind::Role:
      return "role";
    case Kind::Job:
      return "job";
    case Kind::Secret:
      return "secret";
    case Kind::Trigger:
      return "trigger";
    case Kind::SystemTable:
      return "table";
    default:
      return RightsOf(object.header.kind).noun;
  }
}

AclMode OptionsOf(std::span<const Grant> grants, Oid role) {
  auto options = AclMode::NoRights;
  for (const auto& grant : grants) {
    if (grant.role == role) {
      options |= grant.options;
    }
  }
  return options;
}

auto FindGrant(std::vector<Grant>& grants, Oid role, Oid grantor) {
  return absl::c_find_if(grants, [&](const Grant& grant) {
    return grant.role == role && grant.grantor == grantor;
  });
}

void Add(std::vector<Grant>& grants, const Grant& added) {
  const auto it = FindGrant(grants, added.role, added.grantor);
  if (it == grants.end()) {
    grants.push_back(added);
    return;
  }
  it->rights |= added.rights;
  it->options |= added.options;
}

class GrantChain {
 public:
  GrantChain(Oid owner, const RoleGraph& roles, Oid database)
    : _roles{roles}, _owner{owner}, _database{database} {}

  void Revoke(std::vector<Grant>& grants, Oid grantee, Oid grantor,
              AclMode rights, bool only_options, bool cascade) const {
    const auto it = FindGrant(grants, grantee, grantor);
    if (it == grants.end()) {
      return;
    }
    auto lost = it->options & rights;
    if (!only_options) {
      it->rights &= ~rights;
    }
    it->options &= ~rights;
    if (it->rights == AclMode::NoRights && it->options == AclMode::NoRights) {
      grants.erase(it);
    }
    if (grantee == _owner || grantee == kPublic) {
      return;
    }
    lost &= ~OptionsHeldBy(grants, grantee);
    while (lost != AclMode::NoRights) {
      const auto dependent = absl::c_find_if(grants, [&](const Grant& grant) {
        return grant.grantor == grantee && Any(grant.rights, lost);
      });
      if (dependent == grants.end()) {
        return;
      }
      if (!cascade) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
                        ERR_MSG("dependent privileges exist"),
                        ERR_HINT("Use CASCADE to revoke them too."));
      }
      Revoke(grants, dependent->role, grantee, lost, false, cascade);
    }
  }

  void CheckCircle(std::vector<Grant> grants, Oid grantee, Oid grantor,
                   AclMode options) const {
    if (grantor == _owner) {
      return;
    }
    for (;;) {
      const auto held = absl::c_find_if(grants, [&](const Grant& grant) {
        return grant.role == grantee && grant.options != AclMode::NoRights;
      });
      if (held == grants.end()) {
        break;
      }
      const auto revoked = *held;
      Revoke(grants, revoked.role, revoked.grantor,
             revoked.rights | revoked.options, false, true);
    }
    if (Any(options, ~OptionsHeldBy(grants, grantor))) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_GRANT_OPERATION),
        ERR_MSG("grant options cannot be granted back to your own grantor"));
    }
  }

 private:
  struct Derived {
    Oid role = 0;
    AclMode options = AclMode::NoRights;
  };

  bool Acts(Oid role, Oid other) const {
    if (role == other) {
      return true;
    }
    const auto* access = _roles.Find(role, _database);
    return access && access->MemberOf(other);
  }

  AclMode OptionsHeldBy(std::span<const Grant> grants, Oid role) const {
    std::vector<Derived> derived;
    const auto held = [&](Oid of) {
      if (Acts(of, _owner)) {
        return ~AclMode::NoRights;
      }
      auto options = AclMode::NoRights;
      for (const auto& entry : derived) {
        if (Acts(of, entry.role)) {
          options |= entry.options;
        }
      }
      return options;
    };
    for (bool grew = true; grew;) {
      grew = false;
      for (const auto& grant : grants) {
        const auto granted = grant.options & held(grant.grantor);
        if (granted == AclMode::NoRights) {
          continue;
        }
        const auto it = absl::c_find_if(derived, [&](const Derived& entry) {
          return entry.role == grant.role;
        });
        if (it == derived.end()) {
          derived.emplace_back(grant.role, granted);
          grew = true;
        } else if (Any(granted, ~it->options)) {
          it->options |= granted;
          grew = true;
        }
      }
    }
    return held(role);
  }

  const RoleGraph& _roles;
  Oid _owner;
  Oid _database;
};

template<typename F>
PrivilegeCheck InBoth(const CatalogView& view, const RoleAccess& role,
                      const Object& object, AclMode use, F&& check) {
  if (role.IsSystem()) {
    return {};
  }
  const auto& stored = view.Stored();
  const auto& newest = view.Newest();
  const bool same_roles = &stored.Roles() == &newest.Roles();
  if (role.superuser && same_roles) {
    return {};
  }
  if (auto denied = check(RightsInVersion{view, stored, role}, object);
      !denied || &stored == &newest) {
    return denied;
  }
  const auto oid = object.header.oid;
  const auto* now = IsBuiltin(oid) || IsSession(oid) ? &object
                                                     : newest.Find(oid).get();
  if (same_roles && now == &object && !Any(use, kRules)) {
    return {};
  }
  return check(RightsInVersion{view, newest, role}, now ? *now : object);
}

}  // namespace

void PrivilegeCheck::Throw(std::string_view name) const {
  if (_denial == Denial::Statement) {
    const auto requirement = RequirementOf(_rule);
    THROW_SQL_ERROR_FROM_DATA((irs::pg::SqlErrorData{
      .errcode = ERRCODE_INSUFFICIENT_PRIVILEGE,
      .errmsg = absl::Substitute(requirement.message, name),
      .errdetail = std::string{requirement.detail},
      .errhint = std::string{requirement.hint},
    }));
  }
  const auto& header = _object->header;
  switch (_denial) {
    case Denial::Privilege:
    case Denial::ParentPrivilege:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                      ERR_MSG("permission denied for ", NounOf(*_object), " ",
                              header.name));
    case Denial::NotOwner:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
        ERR_MSG("must be owner of ", NounOf(*_object), " ", header.name));
    case Denial::NoSetRole:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
        ERR_MSG("must be able to SET ROLE \"", header.name, "\""));
    case Denial::SuperuserRole:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG("permission denied"),
        ERR_DETAIL("The current user must have the SUPERUSER attribute."));
    case Denial::NoCreateRole:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG("permission denied"),
        ERR_DETAIL("The current user must have the CREATEROLE attribute."));
    case Denial::NoAdminOption:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG("permission denied"),
        ERR_DETAIL("The current user must have the ADMIN option on role \"",
                   header.name, "\"."));
    case Denial::NoTemporaryObjects:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
        ERR_MSG("permission denied to create temporary tables in database \"",
                header.name, "\""));
    case Denial::Capability:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                      ERR_MSG("permission denied"),
                      ERR_DETAIL("Only roles with privileges of the \"",
                                 header.name, "\" role may do this."));
    case Denial::Hidden:
    case Denial::Statement:
    case Denial::None:
      break;
  }
  SDB_ASSERT(false);
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                  ERR_MSG("permission denied"));
}

const CatalogVersion& RightsInVersion::VersionOf(Oid oid) const noexcept {
  return IsBuiltin(oid)   ? Builtins::Get().Version()
         : IsSession(oid) ? _view.Session()
                          : _stored;
}

const Object* RightsInVersion::Find(Oid oid) const noexcept {
  return VersionOf(oid).Find(oid).get();
}

Oid RightsInVersion::PlaceOf(const Object& object) const noexcept {
  return VersionOf(object.header.oid).PlaceOf(object);
}

const RoleAccess& RightsInVersion::RoleIn(Oid place) const noexcept {
  if (_role.IsSystem()) {
    return _role;
  }
  const auto* access = _stored.Roles().Find(_role.role, place);
  if (!access || (access->role == kDatabaseOwner &&
                  access->database_owner != _role.database_owner)) {
    return RoleAccess::Nobody();
  }
  return *access;
}

AclMode RightsInVersion::Held(const RoleAccess& role, const Object& object,
                              bool grant_option) const {
  const auto& header = object.header;
  if (header.kind == Kind::Index) {
    const auto* relation = Find(header.parent);
    return relation ? Held(role, *relation, grant_option) : AclMode::NoRights;
  }
  auto owner = VersionOf(header.oid).OwnerOf(object);
  auto given = header.grants_given;
  std::span<const Grant> grants = header.grants;
  if (header.kind == Kind::Wrapper) {
    owner = kBootstrapRole;
    if (const auto* own = Find(_stored.Find(NameView{
          0, NameSet::WrapperGrants, WrapperGrantsName(header.oid)}))) {
      given = own->header.grants_given;
      grants = own->header.grants;
    }
  }
  if (grant_option) {
    return owner != 0 && role.MemberOf(owner)
             ? kGrantable
             : Granted(role, grants, &Grant::options);
  }
  const auto& kind = RightsFor(header.kind);
  auto held = PredefinedRights(role, kind);
  if (given) {
    return held | Granted(role, grants, &Grant::rights);
  }
  if (owner == 0) {
    held |= PublicRightsOfUnowned(object);
    owner = kBootstrapRole;
  } else {
    held |= kind.public_privileges;
  }
  if (role.MemberOf(owner)) {
    held |= kind.privileges;
  }
  return held;
}

bool RightsInVersion::Holds(const RoleAccess& role, const Object& object,
                            AclMode use) const {
  const auto& header = object.header;
  if (header.kind == Kind::Role) {
    return HoldsRole(role, header.oid, use);
  }
  if (Any(use, AclMode::Execute) && IsBuiltinFunction(header.kind)) {
    return ExecutesBuiltin(role, object);
  }
  const auto modes = use & kGrantable;
  if (modes == AclMode::NoRights) {
    return true;
  }
  const auto held = Held(role, object, Any(use, AclMode::GrantOption)) & modes;
  return Any(use, AclMode::Any) ? held != AclMode::NoRights : held == modes;
}

PrivilegeCheck RightsInVersion::Owns(const RoleAccess& role,
                                     const Object& object) const {
  const auto& header = object.header;
  if (header.kind != Kind::Role) {
    const auto owner = VersionOf(header.oid).OwnerOf(object);
    if (role.MemberOf(owner == 0 ? kBootstrapRole : owner)) {
      return {};
    }
    return {Denial::NotOwner, &object};
  }
  if (Has(object.As<RoleDefinition>().options, RoleOption::Superuser)) {
    return {Denial::SuperuserRole, &object};
  }
  if (!role.Is(RoleOption::CreateRole)) {
    return {Denial::NoCreateRole, &object};
  }
  if (!role.AdminOf(header.oid)) {
    return {Denial::NoAdminOption, &object};
  }
  return {};
}

PrivilegeCheck RightsInVersion::CreatesIn(const RoleAccess& role,
                                          const Object& container,
                                          Denial denial) const {
  if (IsTemporarySchema(container) ||
      Holds(role, container, AclMode::Create)) {
    return {};
  }
  return {denial, &container};
}

PrivilegeCheck RightsInVersion::Rules(const RoleAccess& role,
                                      const Object& object, AclMode use) {
  const auto& header = object.header;
  if (Any(use, AclMode::See)) {
    return Sees(object) ? PrivilegeCheck{}
                        : PrivilegeCheck{Denial::Hidden, &object};
  }
  if (Any(use, AclMode::SetRole) && !role.CanSet(header.oid)) {
    return {Denial::NoSetRole, &object};
  }
  if (Any(use, AclMode::Own | AclMode::Rename)) {
    if (const auto check = Owns(role, object); !check) {
      return check;
    }
  }
  const auto schema_oid = VersionOf(header.oid).SchemaOf(object);
  const auto* schema = Find(schema_oid);
  if (Any(use, AclMode::Rename)) {
    if (const auto* parent = schema ? schema : Find(header.parent)) {
      if (const auto check =
            CreatesIn(role, *parent, Denial::ParentPrivilege);
          !check) {
        return check;
      }
    }
  }
  if (Any(use, AclMode::Drop) &&
      (!schema || !role.MemberOf(schema->header.owner))) {
    if (const auto check = Owns(role, object); !check) {
      return check;
    }
  }
  if (header.kind == Kind::Schema && Any(use, AclMode::Create) &&
      !Any(use, AclMode::GrantOption)) {
    const auto check = CreatesIn(role, object, Denial::Privilege);
    use = use & ~AclMode::Create;
    const bool others = Any(use, kGrantable);
    if (Any(use, AclMode::Any) ? check || !others : !check || !others) {
      return check;
    }
  }
  if (Holds(role, object,
            use & ~(AclMode::Own | AclMode::Drop | AclMode::Rename |
                    AclMode::SetRole))) {
    return {};
  }
  return {Denial::Privilege, &object};
}

PrivilegeCheck RightsInVersion::Check(const Object& object, AclMode use) {
  SDB_ASSERT(Fits(use, object.header.kind));
  const auto& role = RoleIn(PlaceOf(object));
  if (role.superuser) {
    return {};
  }
  if (Any(use, kRules)) {
    return Rules(role, object, use);
  }
  if (Holds(role, object, use)) {
    return {};
  }
  return {Denial::Privilege, &object};
}

PrivilegeCheck RightsInVersion::Check(const Object& relation,
                                      std::span<const Oid> columns,
                                      AclMode use) {
  const auto& role = RoleIn(PlaceOf(relation));
  if (role.superuser || Holds(role, relation, use)) {
    return {};
  }
  const auto* object = relation.header.kind == Kind::Index
                         ? Find(relation.header.parent)
                         : &relation;
  if (!object) {
    return {Denial::Privilege, &relation};
  }
  const bool grant_option = Any(use, AclMode::GrantOption);
  const auto modes = use & kGrantable;
  const auto field = grant_option ? &Grant::options : &Grant::rights;
  const auto on_relation = Held(role, *object, grant_option);
  irs::containers::FlatHashSet<Oid> granted;
  for (const auto& part : object->header.parts) {
    const auto held = (on_relation | Granted(role, part.grants, field)) & modes;
    if (Any(use, AclMode::Any) ? held != AclMode::NoRights : held == modes) {
      granted.insert(part.oid);
    }
  }
  if (columns.empty()
        ? !granted.empty()
        : absl::c_all_of(columns, [&](Oid column) {
            return granted.contains(column);
          })) {
    return {};
  }
  return {Denial::Privilege, object};
}

bool RightsInVersion::SeesByGrants(const RoleAccess& role,
                                   const Object& object) const {
  const auto& header = object.header;
  const auto owner = VersionOf(header.oid).OwnerOf(object);
  const auto& kind = RightsOf(header.kind);
  switch (header.kind) {
    case Kind::Subscription:
    case Kind::Secret:
      return role.Uses(owner);
    case Kind::Schema:
    case Kind::Sequence:
    case Kind::Type:
    case Kind::Job:
    case Kind::Server:
    case Kind::Function:
    case Kind::Table:
    case Kind::View:
      break;
    default:
      return true;
  }
  const auto reached = [&](std::span<const Grant> grants, AclMode rights) {
    return absl::c_any_of(grants, [&](const Grant& grant) {
      return Any(grant.rights, rights) && Reaches(role, grant);
    });
  };
  return role.Uses(owner) || Any(PredefinedRights(role, kind), kind.privileges) ||
         (header.grants_given
            ? reached(header.grants, kind.privileges)
            : Any(kind.public_privileges, kind.privileges)) ||
         absl::c_any_of(header.parts, [&](const Part& part) {
           return reached(part.grants, kColumnPrivileges);
         });
}

bool RightsInVersion::Sees(const Object& object) {
  const auto& header = object.header;
  if (const auto* database = object.If<DatabaseDefinition>()) {
    const auto& role = RoleIn(header.oid);
    return role.superuser || (database->allow_connections &&
                              Holds(role, object, AclMode::Connect));
  }
  const auto& version = VersionOf(header.oid);
  if (version.OwnerOf(object) == 0 || IsTemporarySchema(object)) {
    return true;
  }
  if (header.kind == Kind::Index || header.kind == Kind::Trigger) {
    const auto* relation = Find(header.parent);
    return relation && Sees(*relation);
  }
  const auto schema = version.SchemaOf(object);
  if (schema == 0) {
    const auto& role = RoleIn(PlaceOf(object));
    return role.superuser || SeesByGrants(role, object);
  }
  if (schema != _schema) {
    const auto* container = Find(schema);
    SDB_ASSERT(container);
    const auto owner = container->header.owner;
    _schema = schema;
    _in_schema = &RoleIn(container->header.parent);
    _schema_owned = _in_schema->superuser || _in_schema->Uses(owner);
    _schema_shown = _schema_owned || owner == 0 ||
                    IsTemporarySchema(*container) ||
                    SeesByGrants(*_in_schema, *container);
  }
  return _schema_owned || (_schema_shown && SeesByGrants(*_in_schema, object));
}

Observer::Observer(const CatalogView& view, const RoleAccess& role) noexcept
  : _view{view},
    _stored{view, view.Stored(), role},
    _newest{view, view.Newest(), role},
    _sees_all{role.IsSystem() || [&] {
      const auto* now = view.Newest().Roles().Find(role.role);
      return role.superuser && now && now->superuser;
    }()} {}

bool Observer::Sees(const Object& object) {
  if (_sees_all) {
    return true;
  }
  if (!_stored.Sees(object)) {
    return false;
  }
  if (&_view.Stored() == &_view.Newest()) {
    return true;
  }
  const auto oid = object.header.oid;
  if (IsBuiltin(oid) || IsSession(oid)) {
    return _newest.Sees(object);
  }
  const auto& now = _view.Newest().Find(oid);
  return _newest.Sees(now ? *now : object);
}

PrivilegeCheck Check(const CatalogView& view, const RoleAccess& role,
                     const Object& object, AclMode use) {
  return InBoth(view, role, object, use,
                [&](RightsInVersion rights, const Object& in_version) {
                  return rights.Check(in_version, use);
                });
}

PrivilegeCheck Check(const CatalogView& view, const RoleAccess& role,
                     const Object& relation, std::span<const Oid> columns,
                     AclMode use) {
  return InBoth(view, role, relation, use,
                [&](RightsInVersion rights, const Object& in_version) {
                  return rights.Check(in_version, columns, use);
                });
}

PrivilegeCheck Check(const RoleAccess& role, StatementRule rule) {
  const auto requirement = RequirementOf(rule);
  if (role.superuser ||
      (requirement.option != RoleOption::None && role.Is(requirement.option)) ||
      role.Uses(requirement.capability)) {
    return {};
  }
  return rule;
}

PrivilegeCheck Check(const RoleAccess& role,
                     duckdb::RoleCapability capability) {
  if (role.superuser || role.Uses(capability)) {
    return {};
  }
  return {Denial::Capability,
          Builtins::Get()
            .Version()
            .Find(static_cast<Oid>(duckdb::PredefinedRoleOid(capability)))
            .get()};
}

bool Sees(const CatalogView& view, const RoleAccess& role,
          const Object& object) {
  return Observer{view, role}.Sees(object);
}

bool SeesActivityOf(const CatalogView& view, const RoleAccess& observer,
                    Oid role, Oid database) {
  const auto& roles = view.Stored().Roles();
  const auto* found = roles.Find(observer.role, database);
  const auto& access = found ? *found : observer;
  if (const auto* shown = roles.Find(role); shown && shown->superuser) {
    return access.superuser;
  }
  return access.MemberOf(role) ||
         access.Uses(duckdb::RoleCapability::ReadAllStats);
}

std::optional<AclMode> ParsePrivilege(std::string_view keyword, Kind kind) {
  const auto allowed = RightsOf(kind).privileges;
  if (absl::EqualsIgnoreCase(keyword, "ALL")) {
    return allowed;
  }
  if (absl::EqualsIgnoreCase(keyword, "TEMP")) {
    keyword = "TEMPORARY";
  }
  const auto it =
    absl::c_find_if(kAclPrivileges, [&](const AclPrivilege& privilege) {
      return absl::EqualsIgnoreCase(keyword, privilege.keyword);
    });
  if (it == std::end(kAclPrivileges) || !Any(allowed, it->mode)) {
    return std::nullopt;
  }
  return it->mode;
}

Grantor BestGrantor(std::span<const Oid> roles, Oid owner, AclMode needed,
                    std::span<const Grant> grants,
                    std::span<const Grant> column_grants) {
  if (roles.empty() || roles.front() == owner) {
    return {owner, needed};
  }
  Grantor best{roles.front(), AclMode::NoRights};
  int best_count = 0;
  for (const auto role : roles) {
    const auto options =
      role == owner
        ? needed
        : (OptionsOf(grants, role) | OptionsOf(column_grants, role)) & needed;
    if (options == needed) {
      return {role, options};
    }
    if (const auto count = std::popcount(static_cast<uint64_t>(options));
        count > best_count) {
      best = {role, options};
      best_count = count;
    }
  }
  return best;
}

std::vector<Grant> OwnGrants(Kind kind, Oid owner) {
  std::vector<Grant> grants;
  const auto& rights = RightsOf(kind);
  if (rights.privileges == AclMode::NoRights) {
    return grants;
  }
  if (rights.public_privileges != AclMode::NoRights) {
    grants.emplace_back(kPublic, owner, rights.public_privileges);
  }
  grants.emplace_back(owner, owner, rights.privileges);
  return grants;
}

std::optional<std::vector<Grant>> DefaultGrants(const CatalogView& view,
                                                Kind kind, Oid owner,
                                                Oid parent) {
  const auto& container = view.Find(parent);
  if (!container) {
    return std::nullopt;
  }
  const bool in_schema = container->header.kind == Kind::Schema;
  const auto database = in_schema ? container->header.parent : parent;
  const auto objects = RightsOf(kind).acl_class;
  const auto& version = view.VersionOf(parent);
  const auto find = [&](Oid schema) {
    const auto name = DefaultPrivilegesName(owner, schema, objects);
    return version
      .Find(version.Find(
        NameView{database, NameSet::DefaultPrivileges, name}))
      .get();
  };
  const auto* global = find(0);
  const auto* own = in_schema ? find(parent) : nullptr;
  if (!global && !own) {
    return std::nullopt;
  }
  const auto standard = OwnGrants(objects, owner);
  auto grants = global ? global->header.grants : standard;
  if (own) {
    for (const auto& grant : own->header.grants) {
      Add(grants, grant);
    }
  }
  if (absl::c_is_permutation(grants, standard)) {
    return std::nullopt;
  }
  return grants;
}

void ApplyGrant(std::vector<Grant>& grants, const GrantChange& change,
                Oid owner, const RoleGraph& roles, Oid database) {
  const GrantChain chain{owner, roles, database};
  if (change.revoke) {
    chain.Revoke(grants, change.grantee, change.grantor, change.rights,
                 change.grant_option, change.cascade);
    return;
  }
  if (change.rights == AclMode::NoRights) {
    return;
  }
  auto options = AclMode::NoRights;
  if (change.grant_option && change.grantee != kPublic) {
    options = change.rights;
    chain.CheckCircle(grants, change.grantee, change.grantor, options);
  }
  Add(grants, {change.grantee, change.grantor, change.rights, options});
}

void ReplaceOwner(std::vector<Grant>& grants, Oid before, Oid after) {
  std::vector<Grant> replaced;
  replaced.reserve(grants.size());
  for (auto grant : grants) {
    if (grant.role == before) {
      grant.role = after;
    }
    if (grant.grantor == before) {
      grant.grantor = after;
    }
    Add(replaced, grant);
  }
  grants = std::move(replaced);
}

}  // namespace sdb::catalog
