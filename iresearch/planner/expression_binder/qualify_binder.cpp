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

#include "iresearch/planner/expression_binder/qualify_binder.hpp"

#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/query_node/bound_select_node.hpp"

namespace duckdb {

QualifyBinder::QualifyBinder(Binder& binder, ClientContext& context,
                             BoundSelectNode& node)
  : BaseSelectBinder(binder, context, node),
    column_alias_binder(node.bind_state) {
  target_type = LogicalType(LogicalTypeId::BOOLEAN);
}

BindResult QualifyBinder::BindColumnRef(
  std::unique_ptr<ParsedExpression>& expr_ptr, idx_t depth,
  bool root_expression) {
  auto result =
    duckdb::BaseSelectBinder::BindColumnRef(expr_ptr, depth, root_expression);
  if (!result.HasError()) {
    return result;
  }

  // Keep the original column reference's string to return a meaningful error
  // message.
  auto expr_string = expr_ptr->Cast<ColumnRefExpression>().ToString();

  // Try to bind as an alias.
  BindResult alias_result;
  auto found_alias = column_alias_binder.BindAlias(
    *this, expr_ptr, depth, root_expression, alias_result);
  if (found_alias) {
    return alias_result;
  }

  return BindResult(BinderException(
    Exception::InitializeExtraInfo("COLUMN_NOT_FOUND",
                                   expr_ptr->GetQueryLocation()),
    Exception::ConstructMessage("Referenced column %s not found in FROM clause "
                                "and can't find in alias map.",
                                expr_string)));
}

bool QualifyBinder::ClaimsAlias(ColumnRefExpression& colref) {
  return column_alias_binder.DoesColumnAliasExist(colref);
}

}  // namespace duckdb
