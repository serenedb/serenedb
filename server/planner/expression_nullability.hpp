////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/functional/function_ref.h>

#include <span>
#include <vector>

#include "iresearch/types/table_index.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/planner/operator/join_type.hpp"

namespace duckdb {

class ClientContext;
class BoundColumnRefExpression;
class Expression;
struct JoinCondition;
class LogicalCTE;
class LogicalOperator;

//! Returns whether an expression becomes NULL when the provided column
//! reference becomes NULL.
bool ExpressionBecomesNull(
  const Expression& expr,
  absl::FunctionRef<bool(const BoundColumnRefExpression&)> column_becomes_null);

bool ExpressionCanThrow(
  ClientContext& context, const Expression& expr,
  absl::FunctionRef<bool(const BoundColumnRefExpression&)> column_becomes_null);

//! Whether a condition is never TRUE. `is_null` tells which operands of an IS
//! NOT NULL are NULL, `is_not_true` decides everything below AND, OR and IS NOT
//! NULL.
bool ConditionIsNotTrue(const Expression& condition,
                        absl::FunctionRef<bool(const Expression&)> is_null,
                        absl::FunctionRef<bool(const Expression&)> is_not_true);
//! The same for conditions of a join, which all have to be TRUE
bool ConditionsAreNotTrue(
  std::span<const JoinCondition> conditions,
  absl::FunctionRef<bool(const Expression&)> is_null,
  absl::FunctionRef<bool(const Expression&)> is_not_true);

bool JoinOutputPreservesChildNonNullability(JoinType join_type,
                                            idx_t child_idx);

//! Conservatively proves that an expression cannot be NULL at a logical
//! operator's output.
class NotNullExpressionAnalyzer {
 public:
  explicit NotNullExpressionAnalyzer(
    ClientContext& context_p,
    optional_ptr<LogicalOperator> plan_root_p = nullptr,
    bool through_expressions = true)
    : context(context_p),
      plan_root(plan_root_p),
      through_expressions(through_expressions) {}

  bool IsNotNull(LogicalOperator& op, const Expression& expr);

 private:
  bool IsNotNull(LogicalOperator& op, const Expression& expr,
                 std::vector<TableIndex>& seen_ctes);
  optional_ptr<LogicalCTE> FindCTE(TableIndex cte_index);

 private:
  ClientContext& context;
  optional_ptr<LogicalOperator> plan_root;
  const bool through_expressions;
};

}  // namespace duckdb
