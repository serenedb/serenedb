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

#include "server/function/scalar/compressed_materialization/utils.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/scalar/compressed_materialization/functions.hpp"
#include "server/function/scalar/operator/functions.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"

namespace duckdb {

ScalarFunction InternalCompressedMaterializationCastFun::GetFunction() {
  auto function = CastFun::GetFunction();
  function.SetName(Name);
  function.SetBindCallback(CMUtils::Bind);
  return function;
}

void CMUtils::MarkCast(BoundFunctionExpression& expression) {
  D_ASSERT(BoundCastExpression::IsCast(expression));
  D_ASSERT(BoundCastExpression::IsDefaultCast(expression));
  auto definition = std::make_shared<ScalarFunction>(
    InternalCompressedMaterializationCastFun::GetFunction());
  auto& function = expression.FunctionMutable();
  function.SetName(definition->GetName());
  function.SetBindCallback(CMUtils::Bind);
  function.SetDefinition(std::move(definition));
}

CMExpressionType CMUtils::GetExpressionType(
  const BoundFunctionExpression& expression) {
  auto& function = expression.Function();
  if (function.GetBindCallback() != Bind) {
    return CMExpressionType::NONE;
  }
  if (function.GetName() == InternalCompressedMaterializationCastFun::Name) {
    return CMExpressionType::CAST;
  }
  auto type = GetIntegralType(function);
  if (type == CMExpressionType::NONE) {
    type = GetStringType(function);
  }
  if (type == CMExpressionType::NONE) {
    type = GetGeometryType(function);
  }
  return type;
}

optional_ptr<const Expression> CMUtils::GetWrappedInput(
  const Expression& expression) {
  if (expression.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  auto& function = downCast<BoundFunctionExpression>(expression);
  if (function.GetChildren().empty() ||
      GetExpressionType(function) == CMExpressionType::NONE) {
    return nullptr;
  }
  return function.GetChildren()[0].get();
}

CMExpressionType CMUtils::GetExpressionType(const Expression& expression) {
  return expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION
           ? GetExpressionType(downCast<BoundFunctionExpression>(expression))
           : CMExpressionType::NONE;
}

static std::unique_ptr<Expression> CompareUncompressed(
  const BoundFunctionExpression& comparison) {
  auto& compressed = BoundComparisonExpression::Left(comparison);
  auto& constant = BoundComparisonExpression::Right(comparison);
  if (CMUtils::GetExpressionType(compressed) != CMExpressionType::CAST ||
      !compressed.GetReturnType().IsIntegral() ||
      constant.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
    return nullptr;
  }
  auto& column = *CMUtils::GetWrappedInput(compressed);
  auto value =
    downCast<BoundConstantExpression>(constant).GetValue().DefaultTryCastAs(
      column.GetReturnType());
  return value && column.GetReturnType().IsIntegral()
           ? BoundComparisonExpression::Create(
               comparison.GetExpressionType(), column.Copy(),
               std::make_unique<BoundConstantExpression>(std::move(*value)))
           : nullptr;
}

void CMUtils::RemoveCompression(std::unique_ptr<Expression>& expr) {
  ExpressionIterator::EnumerateChildren(
    *expr,
    [](std::unique_ptr<Expression>& child) { RemoveCompression(child); });
  if (BoundComparisonExpression::IsComparison(*expr)) {
    if (auto uncompressed =
          CompareUncompressed(downCast<BoundFunctionExpression>(*expr))) {
      expr = std::move(uncompressed);
    }
    return;
  }
  const bool is_cast = BoundCastExpression::IsCast(*expr);
  if (!is_cast && GetExpressionType(*expr) != CMExpressionType::DECOMPRESS) {
    return;
  }
  auto& compressed = *downCast<BoundFunctionExpression>(*expr).GetChildren()[0];
  if (GetExpressionType(compressed) !=
      (is_cast ? CMExpressionType::CAST : CMExpressionType::COMPRESS)) {
    return;
  }
  auto& column = *GetWrappedInput(compressed);
  if (column.GetReturnType() == expr->GetReturnType()) {
    expr = column.Copy();
  }
}

const std::vector<LogicalType> CMUtils::IntegralTypes() {
  return {LogicalType::UTINYINT, LogicalType::USMALLINT, LogicalType::UINTEGER,
          LogicalType::UBIGINT};
}

const std::vector<LogicalType> CMUtils::StringTypes() {
  return {LogicalType::UTINYINT, LogicalType::USMALLINT, LogicalType::UINTEGER,
          LogicalType::UBIGINT, LogicalType::UHUGEINT};
}

// LCOV_EXCL_START
std::unique_ptr<FunctionData> CMUtils::Bind(BindScalarFunctionInput& input) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("Compressed materialization functions are for internal use only!"));
}
// LCOV_EXCL_STOP

}  // namespace duckdb
