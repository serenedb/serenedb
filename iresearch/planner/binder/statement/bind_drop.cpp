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

#include <absl/strings/str_cat.h>

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "catalog/rights.h"
#include "catalog/session.h"
#include "catalog/statement/describe.h"
#include "catalog/statement/drop.h"
#include "catalog/statement/role.h"
#include "catalog/statement/table.h"
#include "iresearch/parser/statement/drop_statement.hpp"
#include "iresearch/planner/binder/statement/ddl.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "pg/connection_context.h"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Change;
using sdb::catalog::Check;
using sdb::catalog::Dropped;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::NameView;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::StatementRule;

namespace {

constexpr std::string_view kDrop = "DROP";

struct RemoteDrop {
  Oid server = 0;
  std::shared_ptr<const SQLStatement> statement;
  std::vector<std::string> path;
};

struct DropPlan {
  std::vector<Oid> objects;
  std::vector<RemoteDrop> remote;
  std::vector<std::string> missing;
  bool cascade = false;
  bool force = false;
};

void RefuseRequired(Binder& binder, const FoundTarget& found) {
  const auto& object = *found.object;
  const auto& header = object.header;
  if (found.part != 0) {
    const auto& lookup = binder.GetLookup();
    const auto constraint =
      Describe(lookup, object,
               sdb::catalog::ConstraintOfIndex(object, found.part).oid);
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
      ERR_MSG("cannot drop ", Describe(lookup, object, found.part),
              " because ", constraint, " requires it"),
      ERR_HINT("You can drop ", constraint, " instead."));
  }
  if (!sdb::catalog::IsBuiltin(header.oid)) {
    return;
  }
  if (header.kind == Kind::Tablespace) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("permission denied for tablespace ", header.name));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
                  ERR_MSG("cannot drop ", Describe(binder.GetLookup(), object),
                          " because it is required by the database system"));
}

FoundTarget FindSecret(Binder& binder, const DropInfo& info,
                       const ObjectName& name) {
  const SoughtTarget sought{
    .type = ObjectType::Secret,
    .name = name,
    .if_exists = info.if_exists,
    .dropped = true,
  };
  if (!info.persistent) {
    return FindTarget(binder, sought);
  }
  const auto& view = binder.View();
  const auto& version = *info.persistent ? view.Stored() : view.Session();
  const auto& secret = version.Find(
    version.Find(NameView{0, NameSet::Secrets, name.name.name}));
  if (secret) {
    return {.object = secret.get()};
  }
  const auto message = absl::StrCat(
    *info.persistent ? "persistent secret \"" : "temporary secret \"",
    name.name.name, "\" does not exist");
  if (!info.if_exists) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT), ERR_MSG(message));
  }
  return {.missing = absl::StrCat(message, ", skipping")};
}

void Add(Binder& binder, const DropInfo& info, const ObjectName& name,
         FoundTarget found, DropPlan& plan) {
  if (found.server) {
    Check(binder.View(), binder.CheckAs(), *found.server, AclMode::Usage)
      .Require();
    const auto server = found.server->header.oid;
    binder.GetStatementProperties().Writes(server);
    plan.remote.push_back({
      .server = server,
      .statement = std::make_shared<const DropStatement>(DropInfo{
        .type = info.type,
        .objects = {name},
        .if_exists = info.if_exists,
        .cascade = info.cascade,
      }),
      .path = std::move(found.path),
    });
  } else if (found.object) {
    RefuseRequired(binder, found);
    const auto oid = found.object->header.oid;
    Writes(binder, oid);
    plan.objects.push_back(oid);
  } else {
    plan.missing.push_back(std::move(found.missing));
  }
}

DropPlan PlanDrop(Binder& binder, const DropInfo& info) {
  DropPlan plan{.cascade = info.cascade, .force = info.force};
  plan.objects.reserve(info.objects.size());
  if (info.type == ObjectType::Trigger) {
    const auto& trigger = info.objects.front();
    Add(binder, info, trigger,
        FindTrigger(binder, info.table, trigger.name.name, info.if_exists),
        plan);
    return plan;
  }
  for (const auto& name : info.objects) {
    const SoughtTarget sought{
      .type = info.type,
      .name = name,
      .use = info.type == ObjectType::Role ? AclMode::NoRights : AclMode::Drop,
      .if_exists = info.if_exists,
      .dropped = true,
    };
    switch (info.type) {
      case ObjectType::Secret:
        Add(binder, info, name, FindSecret(binder, info, name), plan);
        break;
      case ObjectType::Function:
      case ObjectType::Procedure:
      case ObjectType::Routine:
      case ObjectType::Macro:
      case ObjectType::TableMacro: {
        std::string missing;
        const auto functions = FindRoutines(binder, sought, &missing);
        for (const auto* function : functions) {
          Add(binder, info, name, {.object = function}, plan);
        }
        if (functions.empty()) {
          plan.missing.push_back(std::move(missing));
        }
        break;
      }
      default:
        Add(binder, info, name, FindTarget(binder, sought), plan);
        break;
    }
  }
  return plan;
}

std::vector<const Object*> ObjectsOf(const Change& change,
                                     const DropPlan& plan) {
  std::vector<const Object*> objects;
  objects.reserve(plan.objects.size());
  for (const auto oid : plan.objects) {
    objects.push_back(&change.Get(oid));
  }
  return objects;
}

void DropAll(Change& change, const DropPlan& plan) {
  std::vector<Dropped> targets;
  targets.reserve(plan.objects.size());
  for (const auto* object : ObjectsOf(change, plan)) {
    targets.emplace_back(object);
  }
  Drop(change, targets, plan.cascade);
  for (const auto& remote : plan.remote) {
    change.Send(remote.server, remote.statement, remote.path);
  }
  for (const auto& missing : plan.missing) {
    change.Notice(missing);
  }
}

void CheckDatabase(ClientContext& context, const Object& database) {
  const auto oid = database.header.oid;
  if (sdb::catalog::IsSession(oid)) {
    return;
  }
  sdb::ConnectionContext::Get(context).PreventInTransactionBlock(
    "DROP DATABASE");
  size_t count = 0;
  context.View().ForEachIn(oid, NameSet::Subscriptions,
                           [&](std::string_view, const auto&) { ++count; });
  if (count != 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_IN_USE),
      ERR_MSG("database \"", database.header.name,
              "\" is being used by logical replication subscription"),
      ERR_DETAIL(count == 1 ? "There is 1 subscription."
                            : absl::StrCat("There are ", count,
                                           " subscriptions.")));
  }
}

}  // namespace

BoundStatement Binder::Bind(DropStatement& statement) {
  const auto& info = statement.info;
  if (info.type == ObjectType::Role) {
    Check(CheckAs(), StatementRule::DropRole).Require();
  } else if (info.type == ObjectType::Secret) {
    Check(CheckAs(), StatementRule::DropSecret).Require();
  }
  auto plan = PlanDrop(*this, info);
  switch (info.type) {
    case ObjectType::Subscription:
      if (!plan.objects.empty()) {
        return BindDropSubscriptions(*this, std::move(plan.objects));
      }
      break;
    case ObjectType::Role:
      return BindChange(
        *this, kDrop, [plan = std::move(plan)](Change& change) {
          const auto& session = change.Context().Session();
          DropRoles(change, ObjectsOf(change, plan), session.SessionRole(),
                    session.CurrentRole());
          for (const auto& missing : plan.missing) {
            change.Notice(missing);
          }
        });
    case ObjectType::Database:
    case ObjectType::Server:
      return BindRun(
        *this, kDrop,
        [plan = std::move(plan),
         scope = GetRunScope()](ClientContext& context) {
          for (const auto oid : plan.objects) {
            const auto& place = context.View().Find(oid);
            if (!place) {
              sdb::catalog::ThrowConcurrentUpdate();
            }
            if (place->header.kind == Kind::Database) {
              CheckDatabase(context, *place);
            }
            AwaitLeft(context, *place, "drop", plan.force);
          }
          Change change{context, scope.get()};
          DropAll(change, plan);
          std::move(change).Apply();
        });
    case ObjectType::Tablespace:
      return BindRun(
        *this, kDrop, [plan = std::move(plan)](ClientContext& context) {
          sdb::ConnectionContext::Get(context).PreventInTransactionBlock(
            "DROP TABLESPACE");
          Change change{context};
          DropAll(change, plan);
          std::move(change).Apply();
        });
    default:
      break;
  }
  return BindChange(*this, kDrop, [plan = std::move(plan)](Change& change) {
    DropAll(change, plan);
  });
}

}  // namespace duckdb
