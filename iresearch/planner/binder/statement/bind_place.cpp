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
#include <absl/strings/str_join.h>
#include <absl/time/time.h>

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "catalog/rights.h"
#include "catalog/role_option.h"
#include "catalog/search_path.h"
#include "catalog/session.h"
#include "catalog/source.h"
#include "catalog/start.h"
#include "catalog/statement/describe.h"
#include "catalog/statement/drop.h"
#include "catalog/statement/table.h"
#include "catalog/transaction.h"
#include "catalog/transactions.h"
#include "iresearch/common/enums/set_scope.hpp"
#include "iresearch/parser/statement/attach_statement.hpp"
#include "iresearch/parser/statement/use_statement.hpp"
#include "iresearch/planner/binder/statement/ddl.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "pg/catalog/oids.h"
#include "pg/connection_context.h"
#include "query/login_settings.h"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Asked;
using sdb::catalog::Change;
using sdb::catalog::Check;
using sdb::catalog::DatabaseDefinition;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::NameView;
using sdb::catalog::NewObject;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::SecretsOf;
using sdb::catalog::ServerDefinition;
using sdb::catalog::StatementRule;

namespace {

constexpr std::string_view kAttach = "ATTACH";
constexpr std::string_view kDetach = "DETACH";

NewObject NewDatabase(const Change& change, bool temporary, std::string name,
                      const Object* owner,
                      std::shared_ptr<const DatabaseDefinition> definition) {
  const auto oid = change.NewOid(temporary);
  auto header = NewHeader(change, Kind::Database, oid, 0, std::move(name),
                          owner ? owner->header.oid : 0);
  const auto owner_of_public =
    temporary ? header.owner : sdb::catalog::kDatabaseOwner;
  return {
    .object =
      {
        .header = std::move(header),
        .definition = std::move(definition),
      },
    .together = {*sdb::catalog::MakePublicSchema(change.NewOid(temporary), oid,
                                                 owner_of_public)},
  };
}

Oid TablespaceOf(Binder& binder, const Identifier& name) {
  const auto& tablespace = binder.GetLookup().Get(
    NameSet::Tablespaces, Asked{.name = QualifiedName{name}});
  const auto oid = tablespace.header.oid;
  if (oid == static_cast<Oid>(sdb::pg::kPgGlobalTablespace)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("pg_global cannot be used as default tablespace"));
  }
  if (oid == static_cast<Oid>(sdb::pg::kPgDefaultTablespace)) {
    return 0;
  }
  Check(binder.View(), binder.CheckAs(), tablespace, AclMode::Create).Require();
  return oid;
}

BoundStatement BindConnected(Binder& binder, std::string_view name,
                             NewObject created) {
  const auto oid = created.object.header.oid;
  Writes(binder, oid);
  return BindRun(
    binder, name,
    [created = std::move(created), oid](ClientContext& context) {
      Change change{context};
      if (sdb::catalog::IsSession(oid)) {
        LogStatement(context, kAttach, created.object.header.name);
      }
      const auto* server = Create(change, created);
      const auto made = server ? server->header.oid : 0;
      std::move(change).Apply();
      if (made != 0) {
        ConnectServer(context, *context.View().Find(made));
      }
    });
}

void NoticeHidden(Binder& binder, NewObject& created) {
  const auto& name = created.object.header.name;
  const auto& stored = binder.View().Stored();
  if (const auto& hidden =
        stored.Find(stored.Find(NameView{0, NameSet::Places, name}))) {
    created.notice =
      absl::StrCat("\"", name, "\" of this session hides the ",
                   sdb::catalog::NounOf(*hidden), " \"", name, "\"");
  }
}

}  // namespace

void RequireLeft(ClientContext& context, const Object& place,
                 std::string_view action) {
  const auto& session = context.Session();
  const auto oid = place.header.oid;
  if (session.Place() == oid || session.LoggedIn().database == oid) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_IN_USE),
                    ERR_MSG("cannot ", action, " the currently open ",
                            sdb::catalog::NounOf(place)),
                    ERR_HINT("Choose another place with USE first."));
  }
}

void AwaitLeft(ClientContext& context, const Object& place,
               std::string_view action, bool force) {
  RequireLeft(context, place, action);
  const auto oid = place.header.oid;
  if (sdb::catalog::IsSession(oid)) {
    return;
  }
  context.Transaction().ClaimPlace(place);
  auto& transactions = sdb::catalog::Transactions::Get();
  if (force) {
    for (const auto process :
         transactions.AwaitPlace(context, oid, absl::ZeroDuration())) {
      sdb::pg::TerminateBackend(context, process);
    }
  }
  const auto others = transactions.AwaitPlace(context, oid, absl::Seconds(5));
  if (!others.empty()) {
    const auto noun = sdb::catalog::NounOf(place);
    const bool one = others.size() == 1;
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_IN_USE),
      ERR_MSG(noun, " \"", place.header.name,
              "\" is being accessed by other users"),
      ERR_DETAIL(one ? "There is 1 other session" : "There are ",
                 one ? "" : absl::StrCat(others.size(), " other sessions"),
                 " using the ", noun, "."),
      ERR_HINT("Processes: ", absl::StrJoin(others, ", "), "."));
  }
}

BoundStatement BindCreateDatabase(Binder& binder, CreateDatabaseInfo& info) {
  const bool temporary =
    binder.context.Session().LoggedIn().database == 0;
  Check(binder.CheckAs(), StatementRule::CreateDatabase).Require();
  const auto* owner =
    info.owner.empty() ? nullptr : FindRole(binder, info.owner);
  if (owner) {
    Check(binder.View(), binder.CheckAs(), *owner, AclMode::SetRole).Require();
  }
  const auto& limits = info.limits;
  if (temporary && (!info.tablespace.empty() || limits.connection_limit ||
                    limits.allow_connections)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("a temporary database has no tablespace and no "
                            "limits of connections"));
  }
  auto definition = std::make_shared<DatabaseDefinition>();
  definition->tablespace =
    info.tablespace.empty() ? 0 : TablespaceOf(binder, info.tablespace);
  definition->connection_limit = limits.connection_limit.value_or(-1);
  definition->allow_connections = limits.allow_connections.value_or(true);
  definition->options =
    sdb::catalog::NewDatabaseOptions(binder.context, info.options);
  const Change change{binder.context, binder.GetRunScope().get()};
  auto created =
    NewDatabase(change, temporary, std::string{info.name.name}, owner,
                std::move(definition));
  created.on_conflict = info.on_conflict;
  return BindCreate(binder, "CREATE_DATABASE", std::move(created));
}

BoundStatement BindCreateServer(Binder& binder, CreateServerInfo& info) {
  constexpr std::string_view kCommand = "CREATE_SERVER";
  RequireInstance(binder, "CREATE SERVER",
                  "Use ATTACH to attach it to this session.");
  const auto& wrapper = binder.GetLookup().Get(
    NameSet::Wrappers, Asked{.name = QualifiedName{info.wrapper}});
  Check(binder.View(), binder.CheckAs(), wrapper, AclMode::Usage).Require();
  if (auto skipped = SkipExisting(binder, kCommand, info, 0)) {
    return *std::move(skipped);
  }
  auto definition = std::make_shared<ServerDefinition>();
  definition->wrapper = wrapper.header.oid;
  definition->type = info.type;
  definition->version = info.version;
  for (const auto& option : info.options) {
    if (HasServerOption(*definition, option.name)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
        ERR_MSG("option \"", option.name, "\" provided more than once"));
    }
    SetServerOption(binder.context, SecretsOf::InstanceOnly, *definition,
                    option.name, Value{option.value});
  }
  const Change change{binder.context, binder.GetRunScope().get()};
  Object server{
    .header = NewHeader(change, Kind::Server, change.NewOid(false), 0,
                        std::string{info.name.name}),
    .definition = std::move(definition),
  };
  CheckServer(server, change.Role());
  return BindConnected(binder, kCommand,
                       {
                         .object = std::move(server),
                         .on_conflict = info.on_conflict,
                       });
}

BoundStatement Binder::Bind(AttachStatement& statement) {
  const auto& info = statement.info;
  Check(CheckAs(), StatementRule::Attach).Require();
  const auto& view = View();
  const auto& mine = view.Session().Find(
    view.Session().Find(NameView{0, NameSet::Places, info.name}));
  if (mine && info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
    return BindNotice(*this, kAttach,
                      sdb::catalog::AlreadyExists(*mine, info.name));
  }
  const auto path =
    info.path ? EvaluateOption(*this, *info.path, kAttach) : Value{""};
  if (path.IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
      ERR_MSG("ATTACH path expression must not evaluate to NULL"));
  }
  auto options = EvaluateOptions(*this, info.options, kAttach);
  auto definition =
    sdb::catalog::AttachedServer(context, path.ToString(), options);
  const Change change{context, GetRunScope().get()};
  auto name = std::string{info.name};
  auto created = [&] -> NewObject {
    if (!definition) {
      auto database = std::make_shared<DatabaseDefinition>();
      database->options =
        sdb::catalog::NewDatabaseOptions(context, options);
      return NewDatabase(change, true, std::move(name), nullptr,
                         std::move(database));
    }
    if (mine && mine->header.kind == Kind::Server &&
        info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT &&
        mine->As<ServerDefinition>().wrapper != definition->wrapper) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("cannot change the foreign-data wrapper of "
                              "server \"",
                              info.name, "\""));
    }
    return {
      .object =
        {
          .header = NewHeader(change, Kind::Server, change.NewOid(true), 0,
                              std::move(name)),
          .definition = definition,
        },
    };
  }();
  created.on_conflict = info.on_conflict;
  NoticeHidden(*this, created);
  return definition ? BindConnected(*this, kAttach, std::move(created))
                    : BindCreate(*this, kAttach, std::move(created));
}

BoundStatement Binder::Bind(DetachStatement& statement) {
  const auto& [name, if_exists] = statement.info;
  Check(CheckAs(), StatementRule::Detach).Require();
  const auto& view = View();
  const auto oid = view.Session().Find(NameView{0, NameSet::Places, name});
  if (oid == 0) {
    const auto message =
      absl::StrCat("\"", name, "\" is not attached to this session");
    if (if_exists) {
      return BindNotice(*this, kDetach, absl::StrCat(message, ", skipping"));
    }
    const auto& stored = view.Stored();
    const auto& other =
      stored.Find(stored.Find(NameView{0, NameSet::Places, name}));
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_OBJECT), ERR_MSG(message),
      ERR_HINT(!other ? ""
               : other->header.kind == Kind::Server
                 ? "It is a server of the instance, use DROP SERVER."
                 : "It is a database of the instance, use DROP DATABASE."));
  }
  return BindChange(*this, kDetach, [oid](Change& change) {
    const auto& place = change.Get(oid);
    RequireLeft(change.Context(), place, "detach");
    const sdb::catalog::Dropped dropped{&place};
    Drop(change, {&dropped, 1}, false);
  });
}

BoundStatement Binder::Bind(UseStatement& statement) {
  const auto& target = statement.target;
  const auto& lookup = GetLookup();
  const auto& place = lookup.Get(
    NameSet::Places,
    Asked{.name = QualifiedName{statement.with_schema ? target.place
                                                      : target.name}});
  const bool server = place.header.kind == Kind::Server;
  Check(View(), CheckAs(), place, server ? AclMode::Usage : AclMode::Connect)
    .Require();
  if (statement.with_schema && !server) {
    lookup.Get(NameSet::Schemas,
               Asked{.name = target, .use = AclMode::Usage});
  }
  auto path = statement.with_schema
                ? std::make_shared<const sdb::catalog::SearchPath>(
                    sdb::catalog::SearchPath{
                      .entries = {{.schema = std::string{target.name}}}})
                : nullptr;
  return BindRun(*this, "USE",
                 [oid = place.header.oid,
                  path = std::move(path)](ClientContext& context) {
                   auto& session = context.Session();
                   session.Use({
                     .place = oid,
                     .path = path ? path : sdb::PathAt(context, oid),
                   });
                   session.ReturnAfterCommit(false);
                 });
}

}  // namespace duckdb
