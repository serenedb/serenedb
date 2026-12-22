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

#include "server/session/client_context.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/log/log.hpp"
#include "server/catalog/static_strings.hpp"
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "server/catalog/store/cluster.hpp"
#include "server/function/table/otel.hpp"
#include "server/network/http/common.hpp"
#include "otel/schema_sql.h"
#include "server/catalog/system/oids.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::otel {
namespace {

class Creator {
 public:
  Creator(std::string_view database, duckdb::idx_t database_id,
          std::string_view schema = "public")
    : _system{{.user = irs::StaticStrings::kDefaultUser,
               .role = pg::kRootUser,
               .database = database,
               .database_id = database_id},
              {.what = "OpenTelemetry schema in database", .name = database}},
      _schema{schema} {}

  bool Exists(std::string_view table) {
    auto result = _system.conn->Query(
      absl::StrCat("SELECT 1 FROM pg_tables WHERE schemaname = ",
                   network::http::SqlLiteral(_schema),
                   " AND tablename = ", network::http::SqlLiteral(table)));
    return !result->HasError() && result->RowCount() == 1;
  }

  absl::Status Run(std::string_view sql) {
    auto result = _system.conn->Query(sql);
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
    const auto schema = network::http::SqlIdentifier(_schema);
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
      auto prepared = _system.conn->Prepare(insert);
      if (prepared->HasError()) {
        return absl::FailedPreconditionError(
          prepared->GetErrorObject().RawMessage());
      }
    }
    return absl::OkStatus();
  }

 private:
  SystemConnection _system;
  std::string _schema;
};

}  // namespace

std::string InsertSql(std::string_view schema, std::string_view table,
                      std::string_view source) {
  return absl::StrCat("INSERT INTO ", network::http::SqlIdentifier(schema), ".",
                      network::http::SqlIdentifier(table), " SELECT * FROM ",
                      source, "(", network::http::SqlLiteral(schema), ")");
}

absl::Status EnsureSchema(std::string_view database, std::string_view schema) {
  std::string name;
  duckdb::idx_t oid = 0;
  const auto read = [&](const duckdb::DatabaseEntry& entry) {
    name = entry.name.GetIdentifierName();
    oid = entry.oid;
  };
  if (!catalog::ReadEntry<duckdb::DatabaseEntry>(database, read)) {
    // CREATE DATABASE has to run somewhere: the default database always
    // exists and every role may connect to it.
    if (!catalog::ReadEntry<duckdb::DatabaseEntry>(
          irs::StaticStrings::kDefaultDatabase, read)) {
      return absl::NotFoundError("default database not found");
    }
    Creator bootstrap{name, oid};
    if (const auto status = bootstrap.Run(absl::StrCat(
          "CREATE DATABASE ", network::http::SqlIdentifier(database)));
        !status.ok()) {
      return absl::InternalError(absl::StrCat(
        "cannot create database '", database, "': ", status.message()));
    }
    if (!catalog::ReadEntry<duckdb::DatabaseEntry>(database, read)) {
      return absl::InternalError(absl::StrCat(
        "database '", database, "' not visible after CREATE DATABASE"));
    }
    SDB_INFO(STARTUP, "OpenTelemetry database created: ", database);
  }
  Creator creator{name, oid, schema};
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
  std::string name;
  duckdb::idx_t oid = 0;
  if (!catalog::ReadEntry<duckdb::DatabaseEntry>(
        database, [&](const duckdb::DatabaseEntry& entry) {
          name = entry.name.GetIdentifierName();
          oid = entry.oid;
        })) {
    return absl::NotFoundError(
      absl::StrCat("database '", database, "' does not exist"));
  }
  if (auto status = Creator{name, oid, schema}.Check(); !status.ok()) {
    return absl::FailedPreconditionError(
      absl::StrCat("database '", database,
                   "' does not match the built-in schema: ", status.message()));
  }
  return absl::OkStatus();
}

}  // namespace sdb::otel
