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

#include "iresearch/function/built_in_functions.hpp"

namespace duckdb {

void AddIcebergScan(BuiltinFunctions& loader);
void AddIcebergScanPlan(BuiltinFunctions& loader);
void AddIcebergScanTasks(BuiltinFunctions& loader);
void AddIcebergSnapshots(BuiltinFunctions& loader);
void AddIcebergMetadata(BuiltinFunctions& loader);
void AddIcebergColumnStats(BuiltinFunctions& loader);
void AddIcebergPartitionStats(BuiltinFunctions& loader);
void AddIcebergProperties(BuiltinFunctions& loader);
void AddIcebergAnswers(BuiltinFunctions& loader);
void AddIcebergRewriteDataFiles(BuiltinFunctions& loader);
void AddIcebergRollback(BuiltinFunctions& loader);
void AddIcebergTransforms(BuiltinFunctions& loader);
void AddIcebergCopy(BuiltinFunctions& loader);

void RegisterIcebergFunctions(BuiltinFunctions& loader);

}  // namespace duckdb
