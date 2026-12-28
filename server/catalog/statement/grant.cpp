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

#include "server/catalog/statement/grant.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/statement/alter.hpp"
#include "server/catalog/statement/describe.hpp"
#include "server/catalog/statement/table.hpp"

namespace sdb::catalog {
namespace {

void RefusePublicOption(const GrantRequest& request) {
  if (request.grant_option && !request.revoke &&
      absl::c_linear_search(request.grantees, kPublic)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_GRANT_OPERATION),
                    ERR_MSG("grant options can only be granted to roles"));
  }
}

class Granting {
 public:
  Granting(Change& change, const Object& object, const GrantRequest& request,
           const RoleAccess& grantor)
    : _change{change},
      _object{object},
      _request{request},
      _grantor{grantor},
      _owner{change.View().OwnerOf(object)},
      _database{change.View().PlaceOf(object)} {
    if (_database == 0) {
      _database = change.Names().Scope().place;
    }
    const auto& view = change.View();
    const auto& acting = view.Roles().In(grantor, _database);
    if (!acting.superuser) {
      _roles = view.Stored().Roles().Inherited(acting.role, _database);
    }
  }

  void OnObject(Header& header, AclMode rights) const {
    if (rights == AclMode::NoRights) {
      return;
    }
    const auto best = BestGrantor(_roles, _owner, rights, header.grants, {});
    if (best.options == AclMode::NoRights) {
      Check(_change.View(), _grantor, _object,
            RightsOf(_object.header.kind).privileges | AclMode::Any)
        .Require();
    }
    Warn(rights, best.options, _request.all,
         absl::StrCat("\"", _object.header.name, "\""));
    Apply(header.grants, best, rights);
  }

  bool MayGrant(AclMode rights, std::span<const Grant> of_object) const {
    return BestGrantor(_roles, _owner, rights, of_object, {}).options == rights;
  }

  void OnColumn(Header& header, std::span<const Grant> of_object,
                const auto& column, AclMode rights) const {
    auto& part = PartOf(header, column.oid);
    const auto best =
      BestGrantor(_roles, _owner, rights, of_object, part.grants);
    if (best.options == AclMode::NoRights) {
      constexpr auto kAny = kColumnPrivileges | AclMode::Any;
      const auto& view = _change.View();
      if (!Check(view, _grantor, _object, kAny) &&
          !Check(view, _grantor, _object, {&column.oid, 1}, kAny)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
          ERR_MSG("permission denied for column \"", column.name,
                  "\" of relation \"", _object.header.name, "\""));
      }
    }
    Warn(rights, best.options, rights == kColumnPrivileges,
         absl::StrCat("column \"", column.name, "\" of relation \"",
                      _object.header.name, "\""));
    Apply(part.grants, best, rights);
  }

 private:
  void Warn(AclMode requested, AclMode grantable, bool all,
            std::string_view what) const {
    const auto applied = requested & grantable;
    if (applied == requested || (all && applied != AclMode::NoRights)) {
      return;
    }
    const auto amount = applied == AclMode::NoRights ? "no" : "not all";
    if (_request.revoke) {
      _change.Warn(
        ERRCODE_WARNING_PRIVILEGE_NOT_REVOKED,
        absl::StrCat(amount, " privileges could be revoked for ", what));
    } else {
      _change.Warn(ERRCODE_WARNING_PRIVILEGE_NOT_GRANTED,
                   absl::StrCat(amount, " privileges were granted for ", what));
    }
  }

  void Apply(std::vector<Grant>& grants, const Grantor& best,
             AclMode rights) const {
    for (const auto grantee : _request.grantees) {
      ApplyGrant(grants,
                 {
                   .grantee = grantee,
                   .grantor = best.role,
                   .rights = rights & best.options,
                   .revoke = _request.revoke,
                   .grant_option = _request.grant_option,
                   .cascade = _request.cascade,
                 },
                 _owner, _change.View().Stored().Roles(), _database);
    }
  }

  Change& _change;
  const Object& _object;
  const GrantRequest& _request;
  const RoleAccess& _grantor;
  Oid _owner;
  Oid _database;
  std::vector<Oid> _roles;
};

void GiveGrants(Header& header, Oid owner) {
  if (!header.grants_given) {
    header.grants = OwnGrants(header.kind, owner);
    header.grants_given = true;
  }
}

}  // namespace

void ChangeGrants(Change& change, const Object& object,
                  const GrantRequest& request, const RoleAccess& grantor) {
  RefusePublicOption(request);
  const auto owner = change.View().OwnerOf(object);
  if (IsBuiltin(object.header.oid) || owner == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    ERR_MSG("permission denied for ", NounOf(object), " ",
                            object.header.name));
  }
  const Granting granting{change, object, request, grantor};
  irs::containers::FlatHashMap<Oid, AclMode> named;
  for (const auto& [column, rights] : request.columns) {
    named[RequireColumnOf(change.Context(), object, column)] |= rights;
  }
  const auto& now = *change.Find(object.header.oid);
  auto header = now.header;
  if (request.rights != AclMode::NoRights) {
    GiveGrants(header, owner);
    granting.OnObject(header, request.rights);
  }
  const auto implied =
    request.revoke ? request.rights & kColumnPrivileges : AclMode::NoRights;
  if (implied != AclMode::NoRights || !named.empty()) {
    const auto& of_object = now.header.grants;
    const bool warns = !granting.MayGrant(implied, of_object);
    ForEachColumn(object, [&](const auto& column) {
      const auto it = named.find(column.oid);
      const auto rights = it == named.end() ? implied : implied | it->second;
      const auto* part = FindPart(header, column.oid);
      if (rights != AclMode::NoRights &&
          (rights != implied || warns || (part && !part->grants.empty()))) {
        granting.OnColumn(header, of_object, column, rights);
      }
    });
    DropEmptyParts(header);
  }
  change.Put(now, std::move(header));
}

const Object& GrantsOfWrapper(Change& change, const Object& wrapper) {
  const auto name = WrapperGrantsName(wrapper.header.oid);
  const auto existing =
    change.View().Stored().Find(NameView{0, NameSet::WrapperGrants, name});
  if (existing != 0) {
    return *change.Find(existing);
  }
  auto definition = std::make_shared<WrapperGrantsDefinition>();
  definition->wrapper = wrapper.header.oid;
  return change.Put({
    .header = {.oid = change.NewOid(false),
               .owner = kBootstrapRole,
               .kind = Kind::WrapperGrants,
               .name = wrapper.header.name},
    .definition = std::move(definition),
  });
}

void ChangeDefaultGrants(Change& change, const DefaultGrantRequest& of,
                         const GrantRequest& request) {
  RefusePublicOption(request);
  const auto& view = change.View();
  const auto name = DefaultPrivilegesName(of.role, of.schema, of.objects);
  const auto existing =
    view.VersionOf(of.database)
      .Find(NameView{of.database, NameSet::DefaultPrivileges, name});
  const auto initial =
    of.schema == 0 ? OwnGrants(of.objects, of.role) : std::vector<Grant>{};
  auto object = [&] -> Object {
    if (existing != 0) {
      return *change.Find(existing);
    }
    auto definition = std::make_shared<DefaultPrivilegesDefinition>();
    definition->role = of.role;
    definition->schema = of.schema;
    definition->objects = of.objects;
    return {
      .header = {.oid = change.NewOid(false),
                 .parent = of.database,
                 .kind = Kind::DefaultPrivileges,
                 .grants_given = true,
                 .grants = initial},
      .definition = std::move(definition),
    };
  }();
  for (const auto grantee : request.grantees) {
    ApplyGrant(object.header.grants,
               {
                 .grantee = grantee,
                 .grantor = of.role,
                 .rights = request.rights,
                 .revoke = request.revoke,
                 .grant_option = request.grant_option,
                 .cascade = request.cascade,
               },
               of.role, view.Stored().Roles(), of.database);
  }
  if (!absl::c_is_permutation(object.header.grants, initial)) {
    change.Put(std::move(object));
  } else if (existing != 0) {
    change.Drop(existing);
  }
}

void RevokeAll(Change& change, const Object& object, Oid role) {
  GrantRequest request{
    .grantees = {role},
    .all = true,
    .revoke = true,
    .cascade = true,
  };
  if (const auto* privileges = object.If<DefaultPrivilegesDefinition>()) {
    request.rights = RightsOf(privileges->objects).privileges;
    ChangeDefaultGrants(change,
                        {
                          .database = object.header.parent,
                          .role = privileges->role,
                          .schema = privileges->schema,
                          .objects = privileges->objects,
                        },
                        request);
    return;
  }
  const auto is_grantee = [&](std::span<const Grant> grants) {
    return absl::c_any_of(
      grants, [&](const Grant& grant) { return grant.role == role; });
  };
  const auto& header = object.header;
  if (is_grantee(header.grants)) {
    request.rights = RightsOf(header.kind).privileges;
  } else {
    ForEachColumn(object, [&](const auto& column) {
      if (const auto* part = FindPart(header, column.oid);
          part && is_grantee(part->grants)) {
        request.columns.emplace_back(column.name, kColumnPrivileges);
      }
    });
    if (request.columns.empty()) {
      return;
    }
  }
  ChangeGrants(change, object, request, change.Role());
}

}  // namespace sdb::catalog
