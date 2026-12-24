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
#include <absl/strings/str_cat.h>

#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "catalog/rights.h"
#include "catalog/session.h"
#include "catalog/source.h"
#include "catalog/statement/alter.h"
#include "catalog/statement/describe.h"
#include "catalog/statement/role.h"
#include "catalog/statement/sequence.h"
#include "catalog/statement/table.h"
#include "iresearch/parser/statement/alter_statement.hpp"
#include "iresearch/planner/binder/statement/ddl.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Change;
using sdb::catalog::Check;
using sdb::catalog::DatabaseDefinition;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::NameView;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::SequenceDefinition;
using sdb::catalog::ServerDefinition;

namespace {

struct Targets {
  std::vector<Oid> objects;
  Oid part = 0;
  std::optional<BoundStatement> elsewhere;
};

Targets TargetsOf(Binder& binder, std::string_view command,
                  const AlterTarget& target, AclMode use,
                  const AlterInfo& info) {
  Targets targets;
  if (!IsRoutine(target.type)) {
    auto found = FindTarget(binder, target, use);
    targets.elsewhere = AlterElsewhere(binder, command, found, info);
    if (!targets.elsewhere) {
      targets.objects.push_back(found.object->header.oid);
      targets.part = found.part;
    }
    return targets;
  }
  std::string missing;
  for (const auto* routine :
       FindRoutines(binder,
                    {
                      .type = target.type,
                      .name = target.object,
                      .use = use,
                      .if_exists = target.if_exists,
                      .named_as_written = info.type == AlterType::Comment,
                    },
                    &missing)) {
    targets.objects.push_back(routine->header.oid);
    Writes(binder, routine->header.oid);
  }
  if (targets.objects.empty()) {
    targets.elsewhere = BindNotice(binder, command, std::move(missing));
  }
  return targets;
}

BoundStatement BindRename(Binder& binder, RenameInfo& info) {
  constexpr std::string_view kCommand = "RENAME";
  const auto type = info.target.type;
  auto targets = TargetsOf(
    binder, kCommand, info.target,
    type == ObjectType::Role ? AclMode::NoRights : AclMode::Rename, info);
  if (targets.elsewhere) {
    return *std::move(targets.elsewhere);
  }
  if (type == ObjectType::Subscription) {
    CheckSubscription(binder, binder.View().Get(targets.objects.front()));
  }
  return BindChange(
    binder, kCommand,
    [objects = std::move(targets.objects), part = targets.part,
     new_name = std::string{info.new_name}](Change& change) {
      auto& context = change.Context();
      for (const auto oid : objects) {
        const auto& object = change.Get(oid);
        const auto kind = object.header.kind;
        if (part != 0) {
          RenameConstraint(change, object, ConstraintOfIndex(object, part),
                           new_name);
        } else if (kind == Kind::Role) {
          const auto& session = context.Session();
          RenameRole(change, object, new_name, session.SessionRole(),
                     session.CurrentRole());
        } else {
          if (sdb::catalog::IsPlace(kind)) {
            AwaitLeft(context, object, "rename");
          }
          Rename(change, object, new_name);
        }
      }
    });
}

const Object& SchemaIn(Binder& binder, Oid place, const Identifier& name) {
  const auto& version = binder.View().VersionOf(place);
  const auto& schema =
    version.Find(version.Find(NameView{place, NameSet::Schemas, name}));
  if (!schema) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
                    ERR_MSG("schema \"", name, "\" does not exist"));
  }
  Check(binder.View(), binder.CheckAs(), *schema, AclMode::Create).Require();
  return *schema;
}

BoundStatement BindSetSchema(Binder& binder, SetSchemaInfo& info) {
  constexpr std::string_view kCommand = "SET_SCHEMA";
  auto targets = TargetsOf(binder, kCommand, info.target, AclMode::Own, info);
  if (targets.elsewhere) {
    return *std::move(targets.elsewhere);
  }
  const auto& view = binder.View();
  const auto& first = view.Get(targets.objects.front());
  if (first.header.kind == Kind::Index) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("cannot change schema of index \"", first.header.name, "\""),
      ERR_HINT("Change the schema of the table instead."));
  }
  const auto place = view.PlaceOf(first);
  if ((info.schema == sdb::catalog::kTemporarySchema) != (place == 0)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("cannot move objects into or out of temporary schemas"));
  }
  const auto to = place == 0
                    ? view.SchemaOf(first)
                    : SchemaIn(binder, place, info.schema).header.oid;
  return BindChange(binder, kCommand,
                    [objects = std::move(targets.objects),
                     to](Change& change) {
                      const auto& schema = change.Get(to);
                      for (const auto oid : objects) {
                        SetSchema(change, change.Get(oid), schema);
                      }
                    });
}

BoundStatement BindSetOwner(Binder& binder, SetOwnerInfo& info) {
  constexpr std::string_view kCommand = "SET_OWNER";
  auto targets = TargetsOf(binder, kCommand, info.target, AclMode::Own, info);
  if (targets.elsewhere) {
    return *std::move(targets.elsewhere);
  }
  if (info.target.type == ObjectType::Subscription) {
    CheckSubscription(binder, binder.View().Get(targets.objects.front()));
  }
  return BindChange(binder, kCommand,
                    [objects = std::move(targets.objects),
                     to = FindRole(binder, info.owner)->header.oid](
                      Change& change) {
                      const auto& owner = change.Get(to);
                      for (const auto oid : objects) {
                        SetOwner(change, change.Get(oid), owner);
                      }
                    });
}

Oid PartOfComment(Binder& binder, const CommentInfo& info,
                  const Object& object) {
  if (!info.constraint.empty()) {
    if (object.header.kind == Kind::Table) {
      return RequireConstraint(object, info.constraint).oid;
    }
    const auto* type = object.If<sdb::catalog::TypeDefinition>();
    const auto part =
      type ? ConstraintNamed(*type->domain, info.constraint) : 0;
    if (part == 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
        ERR_MSG("constraint \"", info.constraint, "\" of ",
                Describe(binder.GetLookup(), object), " does not exist"));
    }
    return part;
  }
  if (info.column.empty()) {
    return 0;
  }
  if (object.header.kind == Kind::Table) {
    return RequireColumn(object, info.column).oid;
  }
  if (object.header.kind != Kind::View) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("\"", object.header.name, "\" is not a table or view"));
  }
  const auto columns = Binder::ColumnsOfView(binder.context, object);
  const auto it =
    absl::c_find_if(columns, [&](const sdb::catalog::ViewColumn& column) {
      return column.name == info.column;
    });
  if (it == columns.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("column \"", info.column, "\" of relation \"",
                            object.header.name, "\" does not exist"));
  }
  return it->oid;
}

BoundStatement BindComment(Binder& binder, CommentInfo& info) {
  constexpr std::string_view kCommand = "COMMENT";
  const auto type = info.target.type;
  if (type == ObjectType::Database || type == ObjectType::Trigger ||
      type == ObjectType::Table) {
    const auto& name = info.target.object;
    auto found =
      type == ObjectType::Trigger
        ? FindTrigger(binder, info.table, name.name.name, false)
        : FindTarget(binder, {
                               .type = type,
                               .name = name,
                               .use = AclMode::Own,
                               .if_exists = type == ObjectType::Database,
                               .any_relation = !info.column.empty(),
                             });
    if (type == ObjectType::Database && !found.object) {
      return BindChange(
        binder, kCommand,
        [message = absl::StrCat("database \"", name.name.name,
                                "\" does not exist")](Change& change) {
          change.Warn(ERRCODE_UNDEFINED_DATABASE, message);
        });
    }
    if (auto elsewhere = AlterElsewhere(binder, kCommand, found, info)) {
      return *std::move(elsewhere);
    }
    return BindChange(binder, kCommand,
                      [oid = found.object->header.oid,
                       part = PartOfComment(binder, info, *found.object),
                       comment = info.comment](Change& change) {
                        SetComment(change, change.Get(oid), part, comment);
                      });
  }
  auto targets = TargetsOf(binder, kCommand, info.target, AclMode::Own, info);
  if (targets.elsewhere) {
    return *std::move(targets.elsewhere);
  }
  const auto part =
    targets.part != 0
      ? targets.part
      : PartOfComment(binder, info,
                      binder.View().Get(targets.objects.front()));
  return BindChange(binder, kCommand,
                    [objects = std::move(targets.objects), part,
                     comment = info.comment](Change& change) {
                      for (const auto oid : objects) {
                        SetComment(change, change.Get(oid), part, comment);
                      }
                    });
}

BoundStatement BindAlterSequence(Binder& binder, AlterSequenceInfo& info) {
  constexpr std::string_view kCommand = "ALTER_SEQUENCE";
  auto found = FindTarget(binder, info.target, AclMode::Own);
  if (auto elsewhere = AlterElsewhere(binder, kCommand, found, info)) {
    return *std::move(elsewhere);
  }
  return BindChange(
    binder, kCommand,
    [oid = found.object->header.oid, restart = info.restart,
     with = info.restart_with, owned_by = info.owned_by](Change& change) {
      if (owned_by) {
        auto sequence = change.Get(oid);
        OwnSequence(change, sequence, *owned_by);
        change.Put(std::move(sequence));
      }
      if (restart) {
        RestartSequence(change, change.Get(oid), with);
      }
    });
}

BoundStatement BindAlterSchema(Binder& binder, AlterSchemaInfo& info) {
  constexpr std::string_view kCommand = "ALTER_SCHEMA";
  auto found = FindTarget(binder, info.target, AclMode::Own);
  if (auto elsewhere = AlterElsewhere(binder, kCommand, found, info)) {
    return *std::move(elsewhere);
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("a schema of a database has no options"));
}

}  // namespace

BoundStatement BindAlterDatabase(Binder& binder, AlterDatabaseInfo& info) {
  constexpr std::string_view kCommand = "ALTER_DATABASE";
  auto found = FindTarget(binder, info.target, AclMode::Own);
  if (auto elsewhere = AlterElsewhere(binder, kCommand, found, info)) {
    return *std::move(elsewhere);
  }
  const auto& object = *found.object;
  const auto oid = object.header.oid;
  if (sdb::catalog::IsSession(oid)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("a temporary database has no limits of connections"));
  }
  auto definition =
    std::make_shared<DatabaseDefinition>(object.As<DatabaseDefinition>());
  const auto& [connection_limit, allow_connections] = info.options;
  if (connection_limit) {
    definition->connection_limit = *connection_limit;
  }
  if (allow_connections) {
    if (!*allow_connections && binder.context.Session().Place() == oid) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("cannot disallow connections for current database"));
    }
    definition->allow_connections = *allow_connections;
  }
  return BindRedefine(binder, kCommand, object, std::move(definition));
}

BoundStatement BindAlterServer(Binder& binder, AlterServerInfo& info) {
  constexpr std::string_view kCommand = "ALTER_SERVER";
  using Action = AlterServerInfo::Action;
  auto found = FindTarget(binder, info.target, AclMode::Own);
  if (auto elsewhere = AlterElsewhere(binder, kCommand, found, info)) {
    return *std::move(elsewhere);
  }
  auto server = *found.object;
  const auto oid = server.header.oid;
  auto definition =
    std::make_shared<ServerDefinition>(server.As<ServerDefinition>());
  for (const auto& [action, name, value] : info.options) {
    const bool there = HasServerOption(*definition, name);
    if (action == Action::Add && there) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
        ERR_MSG("option \"", name, "\" provided more than once"));
    }
    if (action != Action::Add && !there) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                      ERR_MSG("option \"", name, "\" not found"));
    }
    if (action == Action::Drop) {
      DropServerOption(*definition, name);
    } else {
      SetServerOption(binder.context,
                      sdb::catalog::IsSession(oid)
                        ? sdb::catalog::SecretsOf::Session
                        : sdb::catalog::SecretsOf::InstanceOnly,
                      *definition, name, Value{value});
    }
  }
  const auto before = std::exchange(server.definition, definition);
  CheckServer(server, *binder.View().Role(server.header.owner, 0));
  return BindRun(
    binder, kCommand,
    [oid, before, after = std::move(definition)](ClientContext& context) {
      Change change{context};
      const auto& now = change.Get(oid);
      if (now.definition != before) {
        sdb::catalog::ThrowConcurrentUpdate(now.header.name);
      }
      change.Put(now, after);
      std::move(change).Apply();
      ConnectServer(context, context.View().Get(oid));
    });
}

BoundStatement Binder::Bind(AlterStatement& statement) {
  auto& info = *statement.info;
  switch (info.type) {
    using enum AlterType;
    case Rename:
      return BindRename(*this, info.Cast<RenameInfo>());
    case SetSchema:
      return BindSetSchema(*this, info.Cast<SetSchemaInfo>());
    case SetOwner:
      return BindSetOwner(*this, info.Cast<SetOwnerInfo>());
    case Comment:
      return BindComment(*this, info.Cast<CommentInfo>());
    case Grant:
      return BindGrant(*this, info.Cast<GrantInfo>());
    case DefaultPrivileges:
      return BindDefaultPrivileges(*this, info.Cast<DefaultPrivilegesInfo>());
    case Membership:
      return BindMembership(*this, info.Cast<MembershipInfo>());
    case Role:
      return BindAlterRole(*this, info.Cast<AlterRoleInfo>());
    case Settings:
      return BindAlterSettings(*this, info.Cast<AlterSettingsInfo>());
    case Owned:
      return BindAlterOwned(*this, info.Cast<AlterOwnedInfo>());
    case Table:
      return BindAlterTable(*this, info.Cast<AlterTableInfo>());
    case Index:
      return BindAlterIndex(*this, info.Cast<AlterIndexInfo>());
    case Sequence:
      return BindAlterSequence(*this, info.Cast<AlterSequenceInfo>());
    case Function:
      return BindAlterFunction(*this, info.Cast<AlterFunctionInfo>());
    case Domain:
      return BindAlterDomain(*this, info.Cast<AlterDomainInfo>());
    case Job:
      return BindAlterJob(*this, info.Cast<AlterJobInfo>());
    case Schema:
      return BindAlterSchema(*this, info.Cast<AlterSchemaInfo>());
    case Database:
      return BindAlterDatabase(*this, info.Cast<AlterDatabaseInfo>());
    case Server:
      return BindAlterServer(*this, info.Cast<AlterServerInfo>());
    case Subscription:
      return BindAlterSubscription(*this, info.Cast<AlterSubscriptionInfo>());
  }
  SDB_ASSERT(false);
  return {};
}

}  // namespace duckdb
