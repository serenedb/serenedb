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

#include "server/planner/column_binding.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

std::string ColumnBinding::ToString() const {
  return absl::StrCat("#[", table_index.index, ".", column_index.GetIndex(),
                      "]");
}

optional_idx ColumnBinding::IndexOf(std::span<const ColumnBinding> bindings,
                                    const ColumnBinding& binding) {
  const auto it = absl::c_find(bindings, binding);
  return it == bindings.end()
           ? optional_idx{}
           : optional_idx{static_cast<idx_t>(it - bindings.begin())};
}

ProjectionIndex ColumnBinding::PushExpression(
  std::vector<std::unique_ptr<Expression>>& expressions,
  std::unique_ptr<Expression> new_expr) {
  if (!new_expr) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("No expression to push"));
  }
  auto result_idx = expressions.size();
  expressions.push_back(std::move(new_expr));
  return ProjectionIndex(result_idx);
}

void RebindColumns(std::unique_ptr<Expression>& expr,
                   const column_binding_map_t<ColumnBinding>& bindings) {
  if (!expr || bindings.empty()) {
    return;
  }
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    expr, [&](BoundColumnRefExpression& column, std::unique_ptr<Expression>&) {
      const auto entry = bindings.find(column.Binding());
      if (entry != bindings.end()) {
        column.BindingMutable() = entry->second;
      }
    });
}

void RebindColumns(LogicalOperator& op,
                   const column_binding_map_t<ColumnBinding>& bindings) {
  if (bindings.empty()) {
    return;
  }
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](std::unique_ptr<Expression>* expr) {
      RebindColumns(*expr, bindings);
    });
}

void CollectColumns(const Expression& expr, column_binding_set_t& columns) {
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& column) {
      columns.insert(column.Binding());
    });
}

void CollectColumns(const Expression& expr,
                    std::vector<ColumnBinding>& columns) {
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& column) {
      columns.push_back(column.Binding());
    });
}

}  // namespace duckdb
