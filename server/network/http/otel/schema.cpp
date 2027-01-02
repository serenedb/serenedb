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

#include "server/network/http/otel/schema.hpp"

#include <absl/status/status.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/log/log.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/static_strings.hpp"
#include "server/catalog/transactions.hpp"
#include "server/catalog/view.hpp"
#include "server/formats/otlp/schema_sql.hpp"
#include "server/function/table/otel.hpp"
#include "server/network/http/common.hpp"
#include "server/session/connection.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/result/query_result.hpp"

namespace sdb::otel {
namespace {

catalog::ObjectPtr FindTable(const catalog::CatalogVersion& stored,
                             catalog::Oid database, std::string_view schema,
                             std::string_view table) {
  const auto place = stored.Find({database, catalog::NameSet::Schemas, schema});
  if (place == 0) {
    return nullptr;
  }
  const auto& found =
    stored.Find(stored.Find({place, catalog::NameSet::Relations, table}));
  return found && found->header.kind == catalog::Kind::Table ? found : nullptr;
}

class Creator {
 public:
  Creator(std::string_view name, catalog::Oid database,
          std::string_view schema = "public")
    : _system{SessionIdentity{
        .login = LoginAs(catalog::kBootstrapRole, database),
        .work = absl::StrCat("OpenTelemetry schema in database \"", name, "\""),
      }},
      _database{database},
      _schema{schema} {}

  bool Exists(std::string_view name) const {
    return FindTable(*catalog::Transactions::Get().Published(), _database,
                     _schema, name) != nullptr;
  }

  absl::Status Run(std::string_view sql) {
    auto result = _system.Query(sql);
    if (result->HasError()) {
      return absl::FailedPreconditionError(result->GetError());
    }
    return absl::OkStatus();
  }

  // A table that exists is left alone, indexes included, so a user's own
  // indexes survive a restart. A missing one is created together with its
  // index, so a crash can't leave it without one.
  absl::Status Create(std::vector<std::string_view>& created) {
    std::vector<const TableDdl*> missing;
    for (const auto& table : kTables) {
      if (!Exists(table.name)) {
        missing.push_back(&table);
      }
    }
    if (missing.empty()) {
      return absl::OkStatus();
    }
    const auto schema = duckdb::SQLQuotedIdentifier::ToString(_schema);
    if (auto status = Run(absl::StrCat("CREATE SCHEMA IF NOT EXISTS ", schema));
        !status.ok()) {
      return status;
    }
    if (auto status = Run(absl::StrCat("SET search_path TO ", schema));
        !status.ok()) {
      return status;
    }
    for (const auto statement : kSharedStatements) {
      if (auto status = Run(statement); !status.ok()) {
        return status;
      }
    }
    for (const auto* table : missing) {
      for (const auto statement : {std::string_view{"BEGIN"}, table->table,
                                   table->index, std::string_view{"COMMIT"}}) {
        if (statement.empty()) {
          continue;
        }
        if (auto status = Run(statement); !status.ok()) {
          return status;
        }
      }
      created.push_back(table->name);
    }
    return absl::OkStatus();
  }

  absl::Status Check() {
    std::vector<std::string> inserts{
      InsertSql(_schema, connector::kOtelLogsTable,
                connector::kOtelSourceLogsFunction),
      InsertSql(_schema, connector::kOtelTracesTable,
                connector::kOtelSourceTracesFunction),
    };
    irs::containers::ReserveMore(inserts, connector::kOtelMetricTables.size());
    for (size_t i = 0; i < connector::kOtelMetricTables.size(); ++i) {
      inserts.push_back(InsertSql(_schema, connector::kOtelMetricTables[i],
                                  connector::kOtelSourceMetricsFunctions[i]));
    }
    for (const auto& insert : inserts) {
      auto prepared = _system.Prepare(insert);
      if (prepared->HasError()) {
        return absl::FailedPreconditionError(
          irs::pg::MessageWithDetails(prepared->GetErrorObject()));
      }
    }
    return absl::OkStatus();
  }

 private:
  duckdb::Connection _system;
  catalog::Oid _database;
  std::string _schema;
};

catalog::Oid Find(std::string_view database) {
  return catalog::FindDatabase(*catalog::Transactions::Get().Published(),
                               database);
}

}  // namespace

std::string InsertSql(std::string_view schema, std::string_view table,
                      std::string_view source) {
  return absl::StrCat(
    "INSERT INTO ", duckdb::SQLQuotedIdentifier::ToString(schema), ".",
    duckdb::SQLQuotedIdentifier::ToString(table), " SELECT * FROM ", source,
    "(", duckdb::SQLString::ToString(schema), ")");
}

absl::Status EnsureSchema(std::string_view database, std::string_view schema) {
  if (Find(database) == 0) {
    static constexpr auto kFrom = irs::StaticStrings::kDefaultDatabase;
    const auto from = Find(kFrom);
    if (from == 0) {
      return absl::NotFoundError("default database not found");
    }
    if (const auto status = Creator{kFrom, from}.Run(absl::StrCat(
          "CREATE DATABASE ", duckdb::SQLQuotedIdentifier::ToString(database)));
        !status.ok()) {
      return absl::InternalError(absl::StrCat(
        "cannot create database '", database, "': ", status.message()));
    }
    SDB_INFO(STARTUP, "OpenTelemetry database created: ", database);
  }
  Creator creator{database, Find(database), schema};
  std::vector<std::string_view> created;
  if (auto status = creator.Create(created); !status.ok()) {
    return status;
  }
  if (!created.empty()) {
    SDB_INFO(STARTUP, "OpenTelemetry tables created in ", database, ".", schema,
             ": ", absl::StrJoin(created, ", "));
  }
  auto status = CheckSchema(database, schema);
  if (status.ok()) {
    return status;
  }
  return absl::FailedPreconditionError(absl::StrCat(
    status.message(),
    ". Fix the table, or start with the built-in schema elsewhere: set "
    "db=<new database> or schema=<new schema> on the ?api=otel listener, e.g. "
    "--listen='http://0.0.0.0:4318?api=otel&db=otel'"));
}

absl::Status CheckSchema(std::string_view database, std::string_view schema) {
  const auto oid = Find(database);
  if (oid == 0) {
    return absl::NotFoundError(
      absl::StrCat("database '", database, "' does not exist"));
  }
  if (auto status = Creator{database, oid, schema}.Check(); !status.ok()) {
    return absl::FailedPreconditionError(
      absl::StrCat("database '", database,
                   "' does not match the built-in schema: ", status.message()));
  }
  return absl::OkStatus();
}

bool IsHidden(const catalog::Session& session, std::string_view schema,
              std::string_view table) {
  const auto stored = catalog::Transactions::Get().Published();
  const auto database = session.LoggedIn().database;
  const auto found = FindTable(*stored, database, schema, table);
  if (!found) {
    return false;
  }
  const catalog::CatalogView view{stored, stored, stored};
  const auto* role = view.Role(session.CurrentRole(), database);
  return role && !catalog::Sees(view, *role, *found);
}

}  // namespace sdb::otel
