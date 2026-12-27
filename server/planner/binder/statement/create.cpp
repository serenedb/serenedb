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

#include "server/parser/statement/create.hpp"

#include <absl/strings/str_cat.h>

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/directory.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/secret/secret.hpp"
#include "server/catalog/statement/sequence.hpp"
#include "server/catalog/tokenizer/tsdictionary.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Asked;
using sdb::catalog::Change;
using sdb::catalog::Check;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::NameView;
using sdb::catalog::Object;

namespace {

constexpr std::string_view kCreateSecret = "CREATE SECRET";

std::vector<std::string> ScopeOf(const Value& scope) {
  if (scope.IsNull()) {
    return {};
  }
  const auto& type = scope.type();
  if (type == LogicalType::VARCHAR) {
    return {scope.GetValue<std::string>()};
  }
  const bool list = type == LogicalType::LIST(LogicalType::VARCHAR);
  if (!list && type.InternalType() != PhysicalType::STRUCT) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Create Secret scope must be of type VARCHAR or LIST(VARCHAR)"));
  }
  const auto& parts =
    list ? ListValue::GetChildren(scope) : StructValue::GetChildren(scope);
  std::vector<std::string> prefixes;
  prefixes.reserve(parts.size());
  for (const auto& part : parts) {
    if (part.IsNull()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("Create Secret scope must not contain a NULL"));
    }
    if (part.type() != LogicalType::VARCHAR) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid input to scope parameter of create "
                              "secret: only struct of VARCHARs is allowed"));
    }
    prefixes.push_back(part.GetValue<std::string>());
  }
  return prefixes;
}

}  // namespace

BoundStatement BindCreateSchema(Binder& binder, CreateSchemaInfo& info) {
  constexpr std::string_view kCommand = "CREATE_SCHEMA";
  const auto* owner =
    info.owner.empty() ? nullptr : FindRole(binder, info.owner);
  auto& name = info.name.name;
  if (name.empty()) {
    name = Identifier{owner->header.name};
  }
  const auto& written = info.name.place;
  const auto& place =
    written.empty() ? CurrentPlace(binder)
                    : binder.GetLookup().Get(
                        NameSet::Places, Asked{.name = QualifiedName{written}});
  if (place.header.kind == Kind::Server) {
    return SendToServer(binder, kCommand, place, {std::string{name}},
                        std::make_unique<CreateStatement>(info.Copy()));
  }
  const auto& view = binder.View();
  const auto oid = place.header.oid;
  Check(view, binder.CheckAs(), place, AclMode::Create).Require();
  if (owner) {
    Check(view, view.Roles().In(binder.CheckAs(), oid), *owner,
          AclMode::SetRole)
      .Require();
  }
  if (!info.options.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("a schema of a database has no options"));
  }
  if (auto skipped = SkipExisting(binder, kCommand, info, oid)) {
    return *std::move(skipped);
  }
  const Change change{binder.context, binder.GetRunScope().get()};
  return BindCreate(
    binder, kCommand,
    {
      .object =
        {
          .header = NewHeader(change, Kind::Schema,
                              change.NewOid(sdb::catalog::IsSession(oid)), oid,
                              std::string{name}, owner ? owner->header.oid : 0),
          .definition = std::make_shared<sdb::catalog::SchemaDefinition>(),
        },
      .on_conflict = info.on_conflict,
    });
}

BoundStatement BindCreateSequence(Binder& binder, CreateSequenceInfo& info) {
  constexpr std::string_view kCommand = "CREATE_SEQUENCE";
  const auto place = WhereToCreate(binder, info);
  if (auto done = SendOrSkip(binder, kCommand, info, place)) {
    return *std::move(done);
  }
  auto& options = info.options;
  if (options.type) {
    binder.BindLogicalType(*options.type);
  }
  Change change{binder.context, binder.GetRunScope().get()};
  const auto oid = change.NewOid(place.in.temporary);
  auto definition = std::make_shared<sdb::catalog::SequenceDefinition>(
    sdb::catalog::NewSequence(options));
  definition->counter = oid;
  Object sequence{
    .header = NewHeader(change, Kind::Sequence, oid, place.in.schema,
                        std::string{info.name.name}),
    .definition = std::move(definition),
  };
  if (options.owned_by) {
    OwnSequence(change, sequence, *options.owned_by);
  }
  return BindCreate(binder, kCommand,
                    {
                      .object = std::move(sequence),
                      .on_conflict = info.on_conflict,
                    });
}

BoundStatement BindCreateDictionary(Binder& binder,
                                    CreateDictionaryInfo& info) {
  constexpr std::string_view kCommand = "CREATE_TEXT_SEARCH_DICTIONARY";
  auto place = WhereToCreate(binder, info);
  if (place.in.server) {
    sdb::catalog::ThrowRemoteCannot(*place.in.server,
                                    "have text search dictionaries");
  }
  if (auto skipped = SkipExisting(binder, kCommand, info, place.in.schema)) {
    return *std::move(skipped);
  }
  auto definition = std::make_shared<sdb::catalog::DictionaryDefinition>(
    sdb::pg::CompileDictionary(
      binder.context, info.stages->Copy(),
      EvaluateOptions(binder, info.options, "text search dictionary option")));
  const Change change{binder.context, binder.GetRunScope().get()};
  auto created =
    MakeIn(binder, place, "text search dictionary", info.name.name, [&] {
      place.session_object = SessionObjectOf(
        binder.View(), sdb::catalog::UsesOf(*definition->stages));
      return Object{
        .header =
          NewHeader(change, Kind::Dictionary, change.NewOid(place.in.temporary),
                    place.in.schema, std::string{info.name.name}),
        .definition = definition,
      };
    });
  return BindCreate(binder, kCommand,
                    {
                      .object = std::move(created),
                      .notice = std::move(place.notice),
                      .on_conflict = info.on_conflict,
                    });
}

BoundStatement BindCreateTablespace(Binder& binder,
                                    CreateTablespaceInfo& info) {
  constexpr std::string_view kStatement = "CREATE TABLESPACE";
  RequireInstance(binder, kStatement,
                  "Set temp_directory to choose where the data of this session "
                  "goes when it does not fit in memory.");
  Check(binder.CheckAs(), sdb::catalog::StatementRule::CreateTablespace)
    .Require(info.name.name);
  const auto* owner =
    info.owner.empty() ? nullptr : FindRole(binder, info.owner);
  auto location = sdb::catalog::NormalizeLocation(info.location);
  auto& runtime = irs::Runtime::Get();
  if (!runtime.Config().CanAccessFile(
        runtime.Files().CanonicalizePath(location), FileType::FILE_TYPE_DIR)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    ERR_MSG("cannot access directory \"", info.location,
                            "\": file system operations are disabled by "
                            "configuration"));
  }
  auto definition = std::make_shared<sdb::catalog::TablespaceDefinition>();
  definition->location = std::move(location);
  const Change change{binder.context, binder.GetRunScope().get()};
  const auto oid = change.NewOid(false);
  Object tablespace{
    .header =
      NewHeader(change, Kind::Tablespace, oid, 0, std::string{info.name.name},
                owner ? owner->header.oid : 0),
    .definition = std::move(definition),
  };
  Writes(binder, oid);
  return BindRun(
    binder, "CREATE_TABLESPACE",
    [tablespace = std::move(tablespace)](ClientContext& context) {
      sdb::ConnectionContext::Get(context).PreventInTransactionBlock(
        "CREATE TABLESPACE");
      Change change{context};
      Create(change, {.object = tablespace});
      std::move(change).Apply();
      sdb::ConnectionContext::Get(context)
        .View()
        .Find(tablespace.header.oid)
        ->RunningAs<sdb::catalog::Location>()
        .Create();
    });
}

BoundStatement BindCreateSecret(Binder& binder, CreateSecretInfo& info) {
  constexpr std::string_view kCommand = "CREATE_SECRET";
  if (info.persistent) {
    RequireInstance(binder, "CREATE PERSISTENT SECRET",
                    "Use CREATE SECRET to create one for this session.");
  }
  Check(binder.CheckAs(), sdb::catalog::StatementRule::CreateSecret).Require();
  if (auto skipped =
        SkipExisting(binder, kCommand, info, 0, !info.persistent)) {
    return *std::move(skipped);
  }
  const auto evaluate = [&](const auto& expression) {
    return expression
             ? EvaluateOption(binder, *expression, kCreateSecret).ToString()
             : std::string{};
  };
  auto definition = sdb::catalog::BindSecret(
    evaluate(info.type), evaluate(info.provider),
    info.scope ? ScopeOf(EvaluateOption(binder, *info.scope, kCreateSecret))
               : std::vector<std::string>{},
    EvaluateOptions(binder, info.options, kCreateSecret));
  const Change change{binder.context, binder.GetRunScope().get()};
  const auto oid = change.NewOid(!info.persistent);
  auto header =
    NewHeader(change, Kind::Secret, oid, 0, std::string{info.name.name});
  Writes(binder, oid);
  return BindChange(
    binder, kCommand,
    [header = std::move(header), definition = std::move(definition),
     on_conflict = info.on_conflict](Change& change) {
      const auto& name = header.name;
      LogStatement(change.Context(), kCreateSecret, name);
      const auto* made = Create(
        change, {
                  .object = *MakeSecret(change.Context(), header, definition),
                  .on_conflict = on_conflict,
                });
      if (made && sdb::catalog::IsSession(header.oid) &&
          change.View().Stored().Find(NameView{0, NameSet::Secrets, name}) !=
            0) {
        change.Notice(
          absl::StrCat("secret \"", name,
                       "\" of this session hides the persistent secret \"",
                       name, "\""),
          {},
          "Use CREATE OR REPLACE PERSISTENT SECRET to change it for all "
          "sessions.");
      }
    });
}

BoundStatement Binder::Bind(CreateStatement& statement) {
  auto& info = *statement.info;
  switch (info.kind) {
    using enum Kind;
    case Database:
      return BindCreateDatabase(*this, downCast<CreateDatabaseInfo>(info));
    case Dictionary:
      return BindCreateDictionary(*this, downCast<CreateDictionaryInfo>(info));
    case Function:
      return BindCreateFunction(*this, downCast<CreateFunctionInfo>(info));
    case Index:
      return BindCreateIndex(*this, downCast<CreateIndexInfo>(info));
    case Job:
      return BindCreateJob(*this, downCast<CreateJobInfo>(info));
    case PropertyGraph:
      return BindCreatePropertyGraph(*this,
                                     downCast<CreatePropertyGraphInfo>(info));
    case Role:
      return BindCreateRole(*this, downCast<CreateRoleInfo>(info));
    case Schema:
      return BindCreateSchema(*this, downCast<CreateSchemaInfo>(info));
    case Secret:
      return BindCreateSecret(*this, downCast<CreateSecretInfo>(info));
    case Sequence:
      return BindCreateSequence(*this, downCast<CreateSequenceInfo>(info));
    case Server:
      return BindCreateServer(*this, downCast<CreateServerInfo>(info));
    case Subscription:
      return BindCreateSubscription(*this,
                                    downCast<CreateSubscriptionInfo>(info));
    case Table:
      return BindCreateTable(*this, downCast<CreateTableInfo>(info));
    case Tablespace:
      return BindCreateTablespace(*this, downCast<CreateTablespaceInfo>(info));
    case Trigger:
      return BindCreateTrigger(*this, downCast<CreateTriggerInfo>(info));
    case Type:
      return BindCreateType(*this, downCast<CreateTypeInfo>(info));
    case View:
      return BindCreateView(*this, downCast<CreateViewInfo>(info));
    default:
      SDB_ASSERT(false);
      return {};
  }
}

}  // namespace duckdb
