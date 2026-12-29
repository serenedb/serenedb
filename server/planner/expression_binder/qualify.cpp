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

#include "server/planner/expression_binder/qualify.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/window.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/query_node/select.hpp"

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
  auto expr_string = downCast<ColumnRefExpression>(*expr_ptr).ToString();

  // Try to bind as an alias.
  BindResult alias_result;
  auto found_alias = column_alias_binder.BindAlias(
    *this, expr_ptr, depth, root_expression, alias_result);
  if (found_alias) {
    return alias_result;
  }

  return BIND_ERROR(
    ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
    ERR_MSG("Referenced column ", expr_string,
            " not found in FROM clause and can't find in alias map."),
    CURSOR_POS(*expr_ptr));
}

bool QualifyBinder::ClaimsAlias(ColumnRefExpression& colref) {
  return column_alias_binder.DoesColumnAliasExist(binder, colref);
}

}  // namespace duckdb
