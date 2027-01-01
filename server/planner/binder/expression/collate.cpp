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

#include "server/parser/expression/collate.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

BindResult ExpressionBinder::BindExpression(CollateExpression& expr,
                                            idx_t depth) {
  // first try to bind the child of the cast expression
  auto result = Bind(expr.ChildMutable(), depth);
  if (result.HasError()) {
    return result;
  }
  auto child = std::move(result.expression);
  if (child->HasParameter()) {
    throw irs::ParameterNotResolved{};
  }
  if (child->GetReturnType().id() == LogicalTypeId::SQLNULL) {
    child = BoundCastExpression::AddCastToType(context, std::move(child),
                                               LogicalType::VARCHAR);
  }
  if (child->GetReturnType().id() != LogicalTypeId::VARCHAR) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("collations are only supported for type varchar"),
                    CURSOR_POS(*child));
  }
  // Validate the collation, but don't use it
  std::unique_ptr<Expression> collation_test =
    std::make_unique<BoundConstantExpression>(Value(child->GetReturnType()));
  auto& collation = expr.Collation();
  auto collation_type = LogicalType::VARCHAR_COLLATION(collation);
  PushCollation(context, collation_test, collation_type);
  if (collation == "default" || collation == "pg_catalog.default") {
    if (!StringType::GetCollation(child->GetReturnType()).empty()) {
      child->SetReturnType(
        LogicalType::VARCHAR_COLLATION(child->GetReturnType(), {}));
    }
    return BindResult(std::move(child));
  }
  child->SetReturnType(
    LogicalType::VARCHAR_COLLATION(child->GetReturnType(), collation));
  return BindResult(std::move(child));
}

}  // namespace duckdb
