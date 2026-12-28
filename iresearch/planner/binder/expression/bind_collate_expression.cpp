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

#include "iresearch/parser/expression/collate_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"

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
    throw ParameterNotResolvedException();
  }
  if (child->GetReturnType().id() == LogicalTypeId::SQLNULL) {
    child = BoundCastExpression::AddCastToType(context, std::move(child),
                                               LogicalType::VARCHAR);
  }
  if (child->GetReturnType().id() != LogicalTypeId::VARCHAR) {
    throw BinderException(child->GetQueryLocation(),
                          "collations are only supported for type varchar");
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
