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

#include <cstdint>
#include <vector>

#include "iresearch/utils/typedefs.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/column_binding_map.hpp"

namespace duckdb {

class Expression;
class LogicalComparisonJoin;
class LogicalGet;
class LogicalOperator;

std::vector<column_binding_set_t> GetUniqueKeys(LogicalGet& get);

bool KeysAreUnique(LogicalOperator& op, std::vector<ColumnBinding> keys,
                   bool trace_sources = false, idx_t joins_above = 0);

bool KeysDetermine(LogicalOperator& op, const std::vector<ColumnBinding>& keys,
                   const ColumnBinding column);
bool KeysDetermine(LogicalOperator& op, const std::vector<ColumnBinding>& keys,
                   const Expression& expr);

bool MatchesAtMostOneRow(LogicalComparisonJoin& join, idx_t side = 1,
                         bool trace_sources = false);

bool RepeatsMatter(const LogicalOperator& op, idx_t child, bool matter_above);

const LogicalOperator& SourceOfRows(const LogicalOperator& op);

}  // namespace duckdb
