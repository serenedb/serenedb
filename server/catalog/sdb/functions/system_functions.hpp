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

#pragma once

#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {

TableFunction PragmaDatabaseSize();
TableFunction PragmaPlatform();
TableFunction PragmaStorageInfo();
TableFunction PragmaUserAgent();
TableFunction PragmaVersion();
TableFunction SdbAvailableMetrics();
TableFunction SdbColumns();
TableFunction SdbConstraints();
TableFunction SdbCoordinateSystems();
TableFunction SdbDatabases();
TableFunction SdbEvictionQueues();
TableFunction SdbExternalFileCache();
TableFunction SdbFunctions();
TableFunction SdbIndexes();
TableFunction SdbKeywords();
TableFunction SdbLogContexts();
TableFunction SdbLogs();
TableFunction SdbMemory();
TableFunction SdbOptimizers();
TableFunction SdbPreparedStatements();
TableFunction SdbSchemas();
TableFunction SdbSecrets();
TableFunction SdbSecretTypeParameters();
TableFunction SdbSecretTypes();
TableFunction SdbSequences();
TableFunction SdbSettings();
TableFunction SdbTables();
TableFunction SdbLoadedDrivers();
TableFunction SdbTemporaryFiles();
TableFunction SdbTriggers();
TableFunction SdbTypes();
TableFunction SdbVariables();
TableFunction SdbViews();
TableFunction TestAllTypes();
TableFunction TestVectorTypes();
TableFunction WhichSecret();

void RegisterLogging(BuiltinFunctions& builtins);
void RegisterProfiling(BuiltinFunctions& builtins);

struct TestType {
  TestType(LogicalType type, std::string name)
    : type{std::move(type)},
      name{std::move(name)},
      min_value{Value::MinimumValue(this->type)},
      max_value{Value::MaximumValue(this->type)} {}
  TestType(LogicalType type, std::string name, Value min, Value max)
    : type{std::move(type)},
      name{std::move(name)},
      min_value{std::move(min)},
      max_value{std::move(max)} {}

  LogicalType type;
  std::string name;
  Value min_value;
  Value max_value;
};

std::vector<TestType> TestTypes(bool large_enum = false,
                                bool large_bignum = false);

}  // namespace duckdb
