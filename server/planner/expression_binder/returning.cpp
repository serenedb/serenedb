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

#include "server/planner/expression_binder/returning.hpp"

#include <memory>
#include <utility>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {

BindResult ReturningBinder::BindExpression(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  if (expr_ptr->GetExpressionClass() == ExpressionClass::FUNCTION) {
    if (auto action = MergeAction(downCast<FunctionExpression>(*expr_ptr))) {
      return BindResult(std::move(action));
    }
  }
  return ExpressionBinder::BindExpression(expr_ptr, depth);
}

std::unique_ptr<Expression> ReturningBinder::MergeAction(
  const FunctionExpression& call) {
  const auto action = _rows.virtual_columns.find(VIRTUAL_COLUMN_START);
  if (action == _rows.virtual_columns.end() ||
      call.GetQualifiedName() !=
        QualifiedName{Identifier{action->second.name}} ||
      !call.GetArguments().empty()) {
    return nullptr;
  }
  return std::make_unique<BoundColumnRefExpression>(
    call.FunctionName(), action->second.type,
    _rows.GetColumnBinding(action->first));
}

}  // namespace duckdb
