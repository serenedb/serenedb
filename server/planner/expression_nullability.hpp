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

#include <functional>
#include <vector>

#include "iresearch/types/table_index.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/planner/operator/join_type.hpp"

namespace duckdb {

class ClientContext;
class BoundColumnRefExpression;
class Expression;
class LogicalCTE;
class LogicalOperator;

//! Returns whether an expression becomes NULL when the provided column
//! reference becomes NULL.
bool ExpressionBecomesNull(
  const Expression& expr,
  const std::function<bool(const BoundColumnRefExpression&)>&
    column_becomes_null);

bool ExpressionCanThrow(
  ClientContext& context, const Expression& expr,
  const std::function<bool(const BoundColumnRefExpression&)>&
    column_becomes_null);

bool JoinOutputPreservesChildNonNullability(JoinType join_type,
                                            idx_t child_idx);

//! Conservatively proves that an expression cannot be NULL at a logical
//! operator's output.
class NotNullExpressionAnalyzer {
 public:
  explicit NotNullExpressionAnalyzer(
    ClientContext& context, optional_ptr<LogicalOperator> plan_root = nullptr,
    bool through_expressions = true);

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
