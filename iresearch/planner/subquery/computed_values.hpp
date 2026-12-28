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
#include <vector>

#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

class Expression;
class ExpressionRewriter;
class LogicalOperator;

class ComputedValues {
 public:
  explicit ComputedValues(optional_ptr<ExpressionRewriter> rewriter = nullptr);

  void Collect(const LogicalOperator& op);
  std::unique_ptr<Expression> ReplaceIn(const Expression& condition) const;
  bool CombinedWithTables(const Expression& condition,
                          const LogicalOperator& input) const;

 private:
  void Add(const Expression& value, LogicalOperator& subquery);
  void FollowColumns(const LogicalOperator& op);
  bool Contains(const Expression& expr) const;
  bool OnlyValuesThrow(const Expression& expr) const;
  bool AppearIn(const Expression& expr) const;

  optional_ptr<ExpressionRewriter> rewriter;
  column_binding_set_t columns;
  irs::containers::FlatHashMap<TableIndex, std::vector<ProjectionIndex>>
    cte_columns;
  std::vector<std::unique_ptr<Expression>> values;
};

}  // namespace duckdb
