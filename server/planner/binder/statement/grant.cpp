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

#include <absl/strings/str_cat.h>

#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/statement/role.hpp"
#include "server/parser/info/grant.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Asked;
using sdb::catalog::Change;
using sdb::catalog::Check;
using sdb::catalog::FunctionDefinition;
using sdb::catalog::GrantRequest;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::RightsOf;

namespace {

void DropRepeated(std::vector<Oid>& oids) {
  irs::containers::FlatHashSet<Oid> known;
  std::erase_if(oids, [&](Oid oid) { return !known.insert(oid).second; });
}

GrantRequest RequestOf(Binder& binder, const ParsedGrant& grant) {
  GrantRequest request{
    .rights = grant.rights,
    .grantees = GranteesOf(binder, grant.grantees),
    .all = grant.all,
    .revoke = grant.revoke,
    .grant_option = grant.grant_option,
    .cascade = grant.cascade,
  };
  request.columns.reserve(grant.columns.size());
  for (const auto& [column, rights] : grant.columns) {
    request.columns.emplace_back(std::string{column}, rights);
  }
  return request;
}

Oid GrantorOf(Binder& binder, const RoleSpec& granted_by) {
  if (granted_by.empty()) {
    return 0;
  }
  const auto& view = binder.View();
  const auto& caller = binder.CheckAs();
  const auto& role = *FindRole(binder, granted_by);
  if (!Check(view, caller, role, AclMode::Usage)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("must be member of role \"", role.header.name, "\""));
  }
  const auto oid = role.header.oid;
  if (!caller.superuser && view.Role(oid, 0)->superuser) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("grantor must be current user"));
  }
  return oid;
}

bool IsOfType(const Object& object, ObjectType type) {
  const auto kind = object.header.kind;
  if (type == ObjectType::Table) {
    return kind == Kind::Table || kind == Kind::View;
  }
  if (type == ObjectType::Sequence) {
    return kind == Kind::Sequence;
  }
  const auto* function = object.If<FunctionDefinition>();
  return function && (type == ObjectType::Routine ||
                      (function->type == FunctionDefinition::Type::Procedure) ==
                        (type == ObjectType::Procedure));
}

void AddAllIn(Binder& binder, const GrantInfo& info,
              std::vector<Oid>& objects) {
  const auto& lookup = binder.GetLookup();
  const auto set =
    IsRoutine(info.type) ? NameSet::Functions : NameSet::Relations;
  for (const auto& name : info.objects) {
    const auto found =
      FindTarget(binder, {.type = ObjectType::Schema, .name = name});
    if (found.server) {
      sdb::catalog::ThrowRemoteCannot(*found.server, "change privileges");
    }
    const auto schema = found.object->header.oid;
    if (sdb::catalog::IsBuiltin(schema)) {
      continue;
    }
    binder.View().ForEachIn(
      schema, set,
      [&](std::string_view, const sdb::catalog::ObjectPtr& object) {
        if (IsOfType(*object, info.type) && lookup.Sees(*object)) {
          objects.push_back(object->header.oid);
        }
      });
  }
}

std::vector<Oid> ObjectsOf(Binder& binder, const GrantInfo& info) {
  std::vector<Oid> objects;
  if (info.all_in_schema) {
    AddAllIn(binder, info, objects);
    DropRepeated(objects);
    return objects;
  }
  objects.reserve(info.objects.size());
  for (const auto& name : info.objects) {
    const auto found =
      FindTarget(binder, {
                           .type = info.type,
                           .any_relation = info.type == ObjectType::Table,
                           .name = name,
                         });
    if (found.server) {
      sdb::catalog::ThrowRemoteCannot(*found.server, "change privileges");
    }
    const auto kind = found.object->header.kind;
    const bool composite =
      info.type == ObjectType::Table && IsComposite(*found.object);
    if (composite || kind == Kind::Index) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                      ERR_MSG("\"", found.object->header.name, "\" is ",
                              composite ? "a composite type" : "an index"));
    }
    if (kind == Kind::PropertyGraph && info.type == ObjectType::Table) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
        ERR_MSG("\"", found.object->header.name, "\" is a property graph"),
        ERR_HINT("Use GRANT ... ON PROPERTY GRAPH instead."));
    }
    objects.push_back(found.object->header.oid);
  }
  DropRepeated(objects);
  return objects;
}

GrantRequest RequestFor(Change& change, const GrantRequest& request,
                        const Object& object) {
  auto adapted = request;
  const auto known = RightsOf(object.header.kind).privileges;
  if (request.all) {
    adapted.rights = known;
  } else if ((request.rights & ~known) != AclMode::NoRights) {
    change.Warn(ERRCODE_INVALID_GRANT_OPERATION,
                absl::StrCat("sequence \"", object.header.name,
                             "\" only supports USAGE, SELECT, and UPDATE "
                             "privileges"));
    adapted.rights &= known;
  }
  return adapted;
}

}  // namespace

BoundStatement BindGrant(Binder& binder, GrantInfo& info) {
  const auto granted_by = GrantorOf(binder, info.granted_by);
  const auto objects = ObjectsOf(binder, info);
  for (const auto oid : objects) {
    Writes(binder, oid);
  }
  return BindChange(
    binder, info.grant.revoke ? "REVOKE" : "GRANT",
    [objects, granted_by,
     request = RequestOf(binder, info.grant)](Change& change) {
      const auto& grantor =
        granted_by == 0
          ? change.Role()
          : sdb::ConnectionContext::Get(change.Context()).Role(granted_by);
      for (const auto oid : objects) {
        const auto& named = change.Get(oid);
        const auto& object = named.header.kind == Kind::Wrapper
                               ? GrantsOfWrapper(change, named)
                               : named;
        ChangeGrants(change, object, RequestFor(change, request, named),
                     grantor);
      }
    });
}

BoundStatement BindDefaultPrivileges(Binder& binder,
                                     DefaultPrivilegesInfo& info) {
  constexpr std::string_view kStatement = "ALTER DEFAULT PRIVILEGES";
  const auto database = CurrentDatabase(binder, kStatement).header.oid;
  if (sdb::catalog::IsSession(database)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("a temporary database has no default privileges"));
  }
  if (info.type == ObjectType::Schema && !info.schemas.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_GRANT_OPERATION),
                    ERR_MSG("cannot use IN SCHEMA clause when using "
                            "GRANT/REVOKE ON SCHEMAS"));
  }
  if (info.roles.empty()) {
    if (binder.Role().IsNobody()) {
      sdb::catalog::ThrowRoleDropped(
        sdb::ConnectionContext::Get(binder.context).Session().CurrentRole());
    }
    info.roles.emplace_back(RoleSpecType::CURRENT_ROLE);
  }
  const auto& view = binder.View();
  const auto& caller = view.Roles().In(binder.CheckAs(), database);
  std::vector<Oid> roles;
  roles.reserve(info.roles.size());
  for (const auto& spec : info.roles) {
    const auto& role = *FindRole(binder, spec);
    if (!Check(view, caller, role, AclMode::Usage)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                      ERR_MSG("permission denied to change default "
                              "privileges"));
    }
    roles.push_back(role.header.oid);
  }
  DropRepeated(roles);
  std::vector<Oid> schemas;
  schemas.reserve(info.schemas.size());
  for (const auto& schema : info.schemas) {
    schemas.push_back(binder.GetLookup()
                        .Get(NameSet::Schemas, Asked{.name = schema})
                        .header.oid);
  }
  DropRepeated(schemas);
  if (schemas.empty()) {
    schemas.push_back(0);
  }
  Writes(binder, database);
  return BindChange(binder, "ALTER_DEFAULT_PRIVILEGES",
                    [roles = std::move(roles), schemas = std::move(schemas),
                     database, objects = KindOf(info.type),
                     request = RequestOf(binder, info.grant)](Change& change) {
                      for (const auto role : roles) {
                        for (const auto schema : schemas) {
                          ChangeDefaultGrants(change,
                                              {
                                                .database = database,
                                                .role = role,
                                                .schema = schema,
                                                .objects = objects,
                                              },
                                              request);
                        }
                      }
                    });
}

}  // namespace duckdb
