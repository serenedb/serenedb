////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/planner/expression_binder/column_alias_binder.hpp"

#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_binder/select_bind_state.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

ColumnAliasBinder::ColumnAliasBinder(SelectBindState& bind_state)
  : bind_state(bind_state), visited_select_indexes() {}

std::unique_ptr<ParsedExpression> ColumnAliasBinder::ResolveAlias(
  Binder& binder, ColumnRefExpression& colref) {
  if (!ExpressionBinder::IsPotentialAlias(colref)) {
    return nullptr;
  }
  const auto item = bind_state.FindAlias(binder, colref);
  return item ? bind_state.BindAlias(item.position) : nullptr;
}

bool ColumnAliasBinder::BindAlias(ExpressionBinder& enclosing_binder,
                                  std::unique_ptr<ParsedExpression>& expr_ptr,
                                  idx_t depth, bool root_expression,
                                  BindResult& result) {
  D_ASSERT(expr_ptr->GetExpressionClass() == ExpressionClass::COLUMN_REF);
  auto& expr = downCast<ColumnRefExpression>(*expr_ptr);

  if (!ExpressionBinder::IsPotentialAlias(expr)) {
    return false;
  }

  const auto item = bind_state.FindAlias(enclosing_binder.GetBinder(), expr);
  // self-referential alias cannot be resolved
  if (!item || !visited_select_indexes.insert(item.position).second) {
    return false;
  }

  // We found an alias, so we copy the alias expression into this expression.
  auto original_expr = bind_state.BindAlias(item.position);
  enclosing_binder.ShareAliasReferences(original_expr, bind_state);
  expr_ptr = std::move(original_expr);

  result = enclosing_binder.BindExpression(expr_ptr, depth, root_expression);
  visited_select_indexes.erase(item.position);
  return true;
}

bool ColumnAliasBinder::DoesColumnAliasExist(
  const Binder& binder, const ColumnRefExpression& colref) const {
  return ExpressionBinder::IsPotentialAlias(colref) &&
         bind_state.HasAlias(binder, colref);
}

}  // namespace duckdb
