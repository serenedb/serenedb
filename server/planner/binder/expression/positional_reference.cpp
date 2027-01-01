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

#include "server/parser/expression/positional_reference.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

BindResult ExpressionBinder::BindPositionalReference(
  std::unique_ptr<ParsedExpression>& expr, idx_t depth, bool root_expression) {
  auto& ref = downCast<PositionalReferenceExpression>(*expr);
  if (depth != 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Positional reference expression could not be bound"));
  }
  // replace the positional reference with a column
  auto column = binder.bind_context.PositionToColumn(ref);
  expr = std::move(column);
  return BindExpression(expr, depth, root_expression);
}

}  // namespace duckdb
