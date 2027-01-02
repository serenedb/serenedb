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

#include "server/planner/operator/set_operation.hpp"

#include <memory>
#include <span>

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {
namespace {

bool ComparesArguments(const Expression& expr) {
  switch (expr.GetExpressionType()) {
    case ExpressionType::COMPARE_BETWEEN:
    case ExpressionType::COMPARE_IN:
      return true;
    default:
      return BoundComparisonExpression::IsComparison(expr);
  }
}

bool HasCollation(ClientContext& context, const LogicalType& type) {
  std::unique_ptr<Expression> value =
    std::make_unique<BoundReferenceExpression>(type, 0);
  return ExpressionBinder::PushCollation(context, value, type,
                                         CollationType::EQUALITY_COLLATIONS);
}

}  // namespace

bool AgreesOnEqualArgument(ClientContext& context, const Expression& expr,
                           const LogicalType& column) {
  const auto type = expr.GetExpressionType();
  return type == ExpressionType::OPERATOR_IS_NULL ||
         type == ExpressionType::OPERATOR_IS_NOT_NULL ||
         ((ComparesArguments(expr) ||
           !TypeVisitor::EqualValuesCanDiffer(column)) &&
          !HasCollation(context, column));
}

bool AgreesOnEqualValues(ClientContext& context, const Expression& expr,
                         std::span<const LogicalType> columns) {
  return ExpressionIterator::AllChild(expr, [&](const Expression& child) {
    if (child.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
      const auto& column = columns
        [downCast<BoundColumnRefExpression>(child).Binding().column_index];
      return AgreesOnEqualArgument(context, expr, column);
    }
    return AgreesOnEqualValues(context, child, columns);
  });
}

LogicalSetOperation::LogicalSetOperation(
  TableIndex table_index, idx_t column_count,
  std::vector<std::unique_ptr<LogicalOperator>> children_p,
  LogicalOperatorType type, bool setop_all, bool allow_out_of_order)
  : LogicalOperator(type),
    setop_all(setop_all),
    allow_out_of_order(allow_out_of_order),
    table_index(table_index),
    column_count(column_count) {
  D_ASSERT(type == LogicalOperatorType::LOGICAL_UNION ||
           type == LogicalOperatorType::LOGICAL_EXCEPT ||
           type == LogicalOperatorType::LOGICAL_INTERSECT);
  children = std::move(children_p);
}

LogicalSetOperation::LogicalSetOperation(
  TableIndex table_index, idx_t column_count,
  std::unique_ptr<LogicalOperator> top, std::unique_ptr<LogicalOperator> bottom,
  LogicalOperatorType type, bool setop_all, bool allow_out_of_order)
  : LogicalOperator(type),
    setop_all(setop_all),
    allow_out_of_order(allow_out_of_order),
    table_index(table_index),
    column_count(column_count) {
  D_ASSERT(type == LogicalOperatorType::LOGICAL_UNION ||
           type == LogicalOperatorType::LOGICAL_EXCEPT ||
           type == LogicalOperatorType::LOGICAL_INTERSECT);
  children.push_back(std::move(top));
  children.push_back(std::move(bottom));
}

bool LogicalSetOperation::AgreesOnEqualRows(ClientContext& context,
                                            const Expression& condition) {
  if (types.empty()) {
    ResolveOperatorTypes();
  }
  return AgreesOnEqualValues(context, condition, types);
}

}  // namespace duckdb
