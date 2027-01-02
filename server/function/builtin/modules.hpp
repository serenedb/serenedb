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

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "server/parser/tree_delete.hpp"

namespace duckdb {

class BuiltinFunctions;
class ClientContext;
class LogicalOperator;
class TableRef;
class TreeRenderer;
struct LogicalType;
struct OptimizerPassInput;
enum class CollationType;

void RegisterBuiltins(bool shell);
void SetupModules();

void RegisterArrow(BuiltinFunctions& loader);
void RegisterAutocomplete(BuiltinFunctions& loader);
void RegisterAvro(BuiltinFunctions& loader);
void RegisterAzure(BuiltinFunctions& loader);
void RegisterClickhouseScanner(BuiltinFunctions& loader);
void RegisterHttpfs(BuiltinFunctions& loader);
void RegisterIceberg(BuiltinFunctions& loader);
void RegisterIcu(BuiltinFunctions& loader);
void RegisterInet(BuiltinFunctions& loader);
void RegisterJson(BuiltinFunctions& loader);
void RegisterMarkdown(BuiltinFunctions& loader);
void RegisterOsm(BuiltinFunctions& loader);
void RegisterParquet(BuiltinFunctions& loader);
void RegisterPostgresScanner(BuiltinFunctions& loader);
void RegisterFlatGeobuf(BuiltinFunctions& loader);
void RegisterShapefile(BuiltinFunctions& loader);
void RegisterShell(BuiltinFunctions& loader);
void RegisterTpcds(BuiltinFunctions& loader);
void RegisterTpch(BuiltinFunctions& loader);

void SetupAzure();
void SetupHttpfs();

void PlanSearchJoin(ClientContext& context,
                    std::unique_ptr<LogicalOperator>& plan);
void FoldSearchConstants(OptimizerPassInput& input,
                         std::unique_ptr<LogicalOperator>& plan);
void RewriteSearchCalls(OptimizerPassInput& input,
                        std::unique_ptr<LogicalOperator>& plan);
void FinishSearchScans(OptimizerPassInput& input,
                       std::unique_ptr<LogicalOperator>& plan);

std::unique_ptr<TableRef> ShellScanLastResult(ClientContext& context,
                                              std::string_view name);
void ReleaseShellResult(ClientContext& context);
std::unique_ptr<TreeRenderer> CreateShellRenderer(ClientContext& context,
                                                  std::string_view name);

std::vector<std::string> GetInetCollationFunctions(ClientContext& context,
                                                   const LogicalType& sql_type,
                                                   CollationType type);

}  // namespace duckdb
