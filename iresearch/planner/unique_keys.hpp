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

#include <vector>

#include "iresearch/planner/column_binding.hpp"
#include "iresearch/planner/column_binding_map.hpp"

namespace duckdb {

class Expression;
class LogicalComparisonJoin;
class LogicalGet;
class LogicalOperator;

std::vector<column_binding_set_t> GetUniqueKeys(LogicalGet& get);

//! Whether no two rows have equal values in all keys. Without trace_sources
//! only one table or subquery is looked at, not joins, windows, LIMIT or
//! series.
bool KeysAreUnique(LogicalOperator& op, std::vector<ColumnBinding> keys,
                   bool trace_sources = false);

//! Whether rows with equal values in all keys have the same value in the column
//! or expression
bool KeysDetermine(LogicalOperator& op, const std::vector<ColumnBinding>& keys,
                   const ColumnBinding column);
bool KeysDetermine(LogicalOperator& op, const std::vector<ColumnBinding>& keys,
                   const Expression& expr);

bool MatchesAtMostOneRow(LogicalComparisonJoin& join);

const LogicalOperator& SourceOfRows(const LogicalOperator& op);

bool PlanReturnsExactlyOneRow(const LogicalOperator& op);

}  // namespace duckdb
