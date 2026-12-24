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

namespace duckdb {

void RegisterSystemFunctions(BuiltinFunctions& builtins) {
  static constexpr TableFunction (*kFunctions[])() = {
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
  for (const auto make : kFunctions) {
    builtins.AddFunction(make());
  }
  RegisterLogging(builtins);
  RegisterProfiling(builtins);
}

}  // namespace duckdb
