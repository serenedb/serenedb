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

#include "iresearch/function/table/system_functions.hpp"

#include <string_view>

namespace duckdb {
namespace {

constexpr TableFunction (*kFunctions[])() = {
  PragmaDatabaseSize, PragmaPlatform,          PragmaStorageInfo,
  PragmaUserAgent,    PragmaVersion,           SdbAvailableMetrics,
  SdbColumns,         SdbConstraints,          SdbCoordinateSystems,
  SdbDatabases,       SdbEvictionQueues,       SdbExternalFileCache,
  SdbFunctions,       SdbIndexes,              SdbKeywords,
  SdbLogContexts,     SdbLogs,                 SdbMemory,
  SdbOptimizers,      SdbPreparedStatements,   SdbSchemas,
  SdbSecrets,         SdbSecretTypeParameters, SdbSecretTypes,
  SdbSequences,       SdbSettings,             SdbTables,
  SdbTemporaryFiles,  SdbTriggers,             SdbTypes,
  SdbVariables,       SdbViews,                TestAllTypes,
  TestVectorTypes,    WhichSecret,
};

struct View {
  std::string_view name;
  std::string_view query;
};

constexpr View kSuperuserViews[] = {
  {"sdb_columns", "SELECT * FROM sdb_columns() WHERE NOT internal"},
  {"sdb_constraints", "SELECT * FROM sdb_constraints()"},
  {"sdb_databases", "SELECT * FROM sdb_databases() WHERE NOT internal"},
  {"sdb_indexes", "SELECT * FROM sdb_indexes()"},
  {"sdb_logs", "SELECT * FROM sdb_logs(denormalized_table = true)"},
  {"sdb_schemas", "SELECT * FROM sdb_schemas() WHERE NOT internal"},
  {"sdb_tables", "SELECT * FROM sdb_tables() WHERE NOT internal"},
  {"sdb_types", "SELECT * FROM sdb_types()"},
  {"sdb_views", "SELECT * FROM sdb_views() WHERE NOT internal"},
};

}  // namespace

void RegisterSystemFunctions(BuiltinFunctions& builtins) {
  for (const auto make : kFunctions) {
    builtins.AddFunction(make());
  }
  for (const auto& view : kSuperuserViews) {
    builtins.AddView(view.name, view.query, true);
  }
  RegisterLogging(builtins);
  RegisterProfiling(builtins);
}

}  // namespace duckdb
