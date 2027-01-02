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

#include "server/parser/expression/cast.hpp"

#include "iresearch/types/cast/function_set.hpp"
#include "server/function/binder.hpp"
#include "server/function/function.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {
namespace {

//! Whether a lambda source converts to the type implicitly, through a cast
//! registered for it
bool TakesLambdaSource(const LogicalType& type) {
  auto& casts = CastFunctionSet::Get();
  const auto& source = FunctionSignature::LambdaSourceType();
  return casts.HasExactRegisteredCast(source, type) &&
         casts.ImplicitCastCost(source, type) >= 0;
}

}  // namespace

BindResult ExpressionBinder::BindExpression(CastExpression& expr, idx_t depth) {
  if (HoldsLambda(expr.Child())) {
    auto target_type = binder.BindLogicalType(expr.TargetType(), true);
    if (TakesLambdaSource(target_type)) {
      std::unique_ptr<irs::pg::SqlErrorData> error;
      auto child = BindLambdaSource(expr.ChildMutable(), depth, error);
      if (!child) {
        return BindResult(std::move(error));
      }
      return BindResult(BoundCastExpression::AddCastToType(
        context, std::move(child), target_type, expr.IsTryCast()));
    }
  }
  // first try to bind the child of the cast expression
  auto result = Bind(expr.ChildMutable(), depth);
  if (result.HasError()) {
    return result;
  }
  auto target_type = binder.BindLogicalType(expr.TargetType(), true);
  // the children have been successfully resolved
  auto child = std::move(result.expression);
  target_type = FunctionBinder::KeepCollations(
    child->GetReturnType(),
    BoundCastExpression::WithSourceSrid(context, *child, target_type));
  if (expr.IsTryCast()) {
    if (ExpressionBinder::GetExpressionReturnType(*child) == target_type) {
      // no cast required: type matches
      return BindResult(std::move(child));
    }
    child = BoundCastExpression::AddCastToType(binder, std::move(child),
                                               target_type, true);
  } else {
    // otherwise add a cast to the target type
    child = BoundCastExpression::AddCastToType(binder, std::move(child),
                                               target_type, false);
  }
  return BindResult(std::move(child));
}

}  // namespace duckdb
