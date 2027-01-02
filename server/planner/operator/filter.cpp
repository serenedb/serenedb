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

#include "server/planner/operator/filter.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/subquery/column_binding_layout.hpp"

namespace duckdb {

LogicalFilter::LogicalFilter(std::unique_ptr<Expression> expression)
  : LogicalOperator(LogicalOperatorType::LOGICAL_FILTER) {
  expressions.push_back(std::move(expression));
  SplitPredicates(expressions);
}

LogicalFilter::LogicalFilter(std::unique_ptr<Expression> expression,
                             std::unique_ptr<LogicalOperator> child)
  : LogicalFilter(std::move(expression)) {
  children.push_back(std::move(child));
}

LogicalFilter::LogicalFilter(
  std::vector<std::unique_ptr<Expression>> predicates,
  std::unique_ptr<LogicalOperator> child)
  : LogicalOperator(LogicalOperatorType::LOGICAL_FILTER,
                    std::move(predicates)) {
  children.push_back(std::move(child));
}

void LogicalFilter::DeriveColumnBindings(std::vector<ColumnBinding>& bindings) {
  if (!projection_map.empty()) {
    bindings = MapBindings(bindings, projection_map);
  }
}

// Split the predicates separated by AND statements
// These are the predicates that are safe to push down because all of them MUST
// be true
bool LogicalFilter::SplitPredicates(
  std::vector<std::unique_ptr<Expression>>& expressions) {
  bool found_conjunction = false;
  for (idx_t i = 0; i < expressions.size(); i++) {
    if (expressions[i]->GetExpressionType() ==
        ExpressionType::CONJUNCTION_AND) {
      auto& conjunction = downCast<BoundConjunctionExpression>(*expressions[i]);
      found_conjunction = true;
      // AND expression, append the other children
      for (idx_t k = 1; k < conjunction.GetChildrenMutable().size(); k++) {
        expressions.push_back(std::move(conjunction.GetChildrenMutable()[k]));
      }
      // replace this expression with the first child of the conjunction
      expressions[i] = std::move(conjunction.GetChildrenMutable()[0]);
      // we move back by one so the right child is checked again
      // in case it is an AND expression as well
      i--;
    }
  }
  return found_conjunction;
}

std::unique_ptr<LogicalOperator> LogicalFilter::SelectColumns(
  std::unique_ptr<LogicalOperator> op,
  const std::vector<ColumnBinding>& columns) {
  auto bindings = op->GetColumnBindings();
  if (bindings == columns) {
    return op;
  }
  auto filter = std::make_unique<LogicalFilter>();
  filter->projection_map =
    ColumnBindingLayout(std::move(bindings)).CreateProjectionMap(columns);
  filter->PutOnTopOf(std::move(op));
  return filter;
}

void LogicalFilter::AddCondition(std::unique_ptr<LogicalOperator>& op,
                                 std::unique_ptr<Expression> condition) {
  if (op->type != LogicalOperatorType::LOGICAL_FILTER) {
    auto filter = std::make_unique<LogicalFilter>();
    filter->children.push_back(std::move(op));
    op = std::move(filter);
  }
  op->expressions.push_back(std::move(condition));
}

}  // namespace duckdb
