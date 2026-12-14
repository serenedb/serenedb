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

#include <iresearch/main/client_context.hpp>
#include <iresearch/planner/logical_operator.hpp>

namespace duckdb {

struct DBConfig;

}  // namespace duckdb
namespace sdb::connector {

// `FROM <inverted index>` names no relation, which is duckdb's replacement-scan
// trigger: the name is looked up as an index instead and rewritten into an
// `iresearch_scan` over it.
void RegisterIResearchReplacementScan(duckdb::DBConfig& config);

void FilterPartialIndexScans(duckdb::ClientContext& context,
                             duckdb::LogicalOperator& plan);

}  // namespace sdb::connector
