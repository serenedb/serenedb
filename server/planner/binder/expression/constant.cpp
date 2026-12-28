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

#include "server/parser/expression/constant.hpp"

#include "server/planner/binder.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

BindResult ExpressionBinder::BindExpression(ConstantExpression& expr,
                                            idx_t depth) {
  binder.NoteText(expr);
  return BindResult(
    std::make_unique<BoundConstantExpression>(expr.GetLiteral().ToValue()));
}

}  // namespace duckdb
