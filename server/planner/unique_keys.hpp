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
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/typedefs.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

std::optional<ColumnBinding> KeyColumn(const Expression& key);
void AddKeyColumns(const Expression& key, std::vector<ColumnBinding>& columns);
std::vector<ColumnBinding> KeyColumns(
  std::span<const std::unique_ptr<Expression>> keys);

bool KeysAreUnique(LogicalOperator& op, std::vector<ColumnBinding> keys,
                   std::vector<ColumnBinding> without_null = {});

bool KeysDetermine(LogicalOperator& op, const std::vector<ColumnBinding>& keys,
                   const ColumnBinding column);
bool KeysDetermine(LogicalOperator& op, const std::vector<ColumnBinding>& keys,
                   const Expression& expr);

bool MatchesAtMostOneRow(LogicalComparisonJoin& join, idx_t side = 1);

bool RepeatsMatter(const LogicalOperator& op, idx_t child, bool matter_above);

const LogicalOperator& SourceOfRows(const LogicalOperator& op);

}  // namespace duckdb
