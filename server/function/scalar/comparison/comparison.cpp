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

#include "server/planner/expression/comparison.hpp"

#include "iresearch/types/expression_type.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/function/scalar/comparison/functions.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

template<ExpressionType TYPE>
void ComparisonFunction(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  (void)state;
  const auto& left = args.data[0];
  const auto& right = args.data[1];

  if constexpr (TYPE == ExpressionType::COMPARE_EQUAL) {
    VectorOperations::Equals(left, right, result);
  } else if constexpr (TYPE == ExpressionType::COMPARE_NOTEQUAL) {
    VectorOperations::NotEquals(left, right, result);
  } else if constexpr (TYPE == ExpressionType::COMPARE_LESSTHAN) {
    VectorOperations::LessThan(left, right, result);
  } else if constexpr (TYPE == ExpressionType::COMPARE_GREATERTHAN) {
    VectorOperations::GreaterThan(left, right, result);
  } else if constexpr (TYPE == ExpressionType::COMPARE_LESSTHANOREQUALTO) {
    VectorOperations::LessThanEquals(left, right, result);
  } else if constexpr (TYPE == ExpressionType::COMPARE_GREATERTHANOREQUALTO) {
    VectorOperations::GreaterThanEquals(left, right, result);
  } else if constexpr (TYPE == ExpressionType::COMPARE_DISTINCT_FROM) {
    VectorOperations::DistinctFrom(left, right, result);
  } else if constexpr (TYPE == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
    VectorOperations::NotDistinctFrom(left, right, result);
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unknown comparison type!"));
  }
}

template<ExpressionType TYPE>
idx_t ComparisonSelect(DataChunk& args, ExpressionState& state,
                       optional_ptr<const SelectionVector> sel,
                       optional_ptr<SelectionVector> true_sel,
                       optional_ptr<SelectionVector> false_sel) {
  (void)state;
  const auto& left = args.data[0];
  const auto& right = args.data[1];
  auto count = args.size();

  if constexpr (TYPE == ExpressionType::COMPARE_EQUAL) {
    return VectorOperations::Equals(left, right, sel, count, true_sel,
                                    false_sel);
  } else if constexpr (TYPE == ExpressionType::COMPARE_NOTEQUAL) {
    return VectorOperations::NotEquals(left, right, sel, count, true_sel,
                                       false_sel);
  } else if constexpr (TYPE == ExpressionType::COMPARE_LESSTHAN) {
    return VectorOperations::LessThan(left, right, sel, count, true_sel,
                                      false_sel);
  } else if constexpr (TYPE == ExpressionType::COMPARE_GREATERTHAN) {
    return VectorOperations::GreaterThan(left, right, sel, count, true_sel,
                                         false_sel);
  } else if constexpr (TYPE == ExpressionType::COMPARE_LESSTHANOREQUALTO) {
    return VectorOperations::LessThanEquals(left, right, sel, count, true_sel,
                                            false_sel);
  } else if constexpr (TYPE == ExpressionType::COMPARE_GREATERTHANOREQUALTO) {
    return VectorOperations::GreaterThanEquals(left, right, sel, count,
                                               true_sel, false_sel);
  } else if constexpr (TYPE == ExpressionType::COMPARE_DISTINCT_FROM) {
    return VectorOperations::DistinctFrom(left, right, sel, count, true_sel,
                                          false_sel);
  } else if constexpr (TYPE == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
    return VectorOperations::NotDistinctFrom(left, right, sel, count, true_sel,
                                             false_sel);
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unknown comparison type!"));
  }
}

template<ExpressionType TYPE>
ExpressionType ComparisonGetExpressionType(FunctionToStringInput& input) {
  (void)input;
  return TYPE;
}

template<ExpressionType TYPE>
static ScalarFunction GetComparisonFunctionInternal(const std::string& name) {
  ScalarFunction comparison_fun(Identifier(name), {}, LogicalType::BOOLEAN,
                                ComparisonFunction<TYPE>);
  comparison_fun.GetSignature()
    .AddParameter("left", LogicalType::ANY)
    .AddParameter("right", LogicalType::ANY);
  comparison_fun.SetGetExpressionTypeCallback(
    ComparisonGetExpressionType<TYPE>);
  if constexpr (ComparisonAcceptsNulls(TYPE)) {
    comparison_fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  }
  comparison_fun.SetSelectCallback(ComparisonSelect<TYPE>);
  return comparison_fun;
}

static ScalarFunction GetComparisonFunction(ExpressionType type) {
  switch (type) {
    case ExpressionType::COMPARE_EQUAL:
      return OperatorEqualFun::GetFunction();
    case ExpressionType::COMPARE_NOTEQUAL:
      return OperatorNotEqualFun::GetFunction();
    case ExpressionType::COMPARE_LESSTHAN:
      return OperatorLessThanFun::GetFunction();
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return OperatorLessThanEqualsFun::GetFunction();
    case ExpressionType::COMPARE_GREATERTHAN:
      return OperatorGreaterThanFun::GetFunction();
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return OperatorGreaterThanEqualsFun::GetFunction();
    case ExpressionType::COMPARE_DISTINCT_FROM:
      return IsDistinctFromFun::GetFunction();
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      return IsNotDistinctFromFun::GetFunction();
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unknown comparison type!"));
  }
}

ScalarFunction OperatorEqualFun::GetFunction() {
  return GetComparisonFunctionInternal<ExpressionType::COMPARE_EQUAL>(
    OperatorEqualFun::Name);
}

ScalarFunction OperatorNotEqualFun::GetFunction() {
  return GetComparisonFunctionInternal<ExpressionType::COMPARE_NOTEQUAL>(
    OperatorNotEqualFun::Name);
}

ScalarFunction OperatorLessThanFun::GetFunction() {
  return GetComparisonFunctionInternal<ExpressionType::COMPARE_LESSTHAN>(
    OperatorLessThanFun::Name);
}

ScalarFunction OperatorLessThanEqualsFun::GetFunction() {
  return GetComparisonFunctionInternal<
    ExpressionType::COMPARE_LESSTHANOREQUALTO>(OperatorLessThanEqualsFun::Name);
}

ScalarFunction OperatorGreaterThanFun::GetFunction() {
  return GetComparisonFunctionInternal<ExpressionType::COMPARE_GREATERTHAN>(
    OperatorGreaterThanFun::Name);
}

ScalarFunction OperatorGreaterThanEqualsFun::GetFunction() {
  return GetComparisonFunctionInternal<
    ExpressionType::COMPARE_GREATERTHANOREQUALTO>(
    OperatorGreaterThanEqualsFun::Name);
}

ScalarFunction IsDistinctFromFun::GetFunction() {
  return GetComparisonFunctionInternal<ExpressionType::COMPARE_DISTINCT_FROM>(
    IsDistinctFromFun::Name);
}

ScalarFunction IsNotDistinctFromFun::GetFunction() {
  return GetComparisonFunctionInternal<
    ExpressionType::COMPARE_NOT_DISTINCT_FROM>(IsNotDistinctFromFun::Name);
}

//===--------------------------------------------------------------------===//
// BoundComparisonExpression
//===--------------------------------------------------------------------===//
std::unique_ptr<Expression> BoundComparisonExpression::Create(
  ExpressionType type, std::unique_ptr<Expression> left,
  std::unique_ptr<Expression> right) {
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::move(left));
  children.push_back(std::move(right));

  auto result = std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction(GetComparisonFunction(type)), std::move(children),
    nullptr, true);
  return std::move(result);
}

bool BoundComparisonExpression::IsComparison(ExpressionType type) {
  switch (type) {
    case ExpressionType::COMPARE_EQUAL:
    case ExpressionType::COMPARE_NOTEQUAL:
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
    case ExpressionType::COMPARE_DISTINCT_FROM:
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      return true;
    default:
      return false;
  }
}

bool BoundComparisonExpression::IsComparison(const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  return IsComparison(expr.GetExpressionType());
}

const Expression& BoundComparisonExpression::Left(
  const BoundFunctionExpression& comparison_expr) {
  return *comparison_expr.GetChildren()[0];
}

const Expression& BoundComparisonExpression::Right(
  const BoundFunctionExpression& comparison_expr) {
  return *comparison_expr.GetChildren()[1];
}

BoundComparisonExpression::Sides BoundComparisonExpression::ConstantOnTheRight(
  const BoundFunctionExpression& comparison_expr) {
  auto& left = Left(comparison_expr);
  auto& right = Right(comparison_expr);
  const auto type = comparison_expr.GetExpressionType();
  if (left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
      right.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
    return {right, left, FlipComparisonExpression(type)};
  }
  return {left, right, type};
}

std::unique_ptr<Expression>& BoundComparisonExpression::LeftMutable(
  BoundFunctionExpression& comparison_expr) {
  return comparison_expr.GetChildrenMutable()[0];
}

std::unique_ptr<Expression>& BoundComparisonExpression::RightMutable(
  BoundFunctionExpression& comparison_expr) {
  return comparison_expr.GetChildrenMutable()[1];
}

void BoundComparisonExpression::SetType(
  BoundFunctionExpression& comparison_expr, ExpressionType new_type) {
  auto arguments = comparison_expr.FunctionMutable().GetArguments();

  comparison_expr.SetExpressionTypeUnsafe(new_type);
  comparison_expr.FunctionMutable() =
    BoundScalarFunction(GetComparisonFunction(new_type));
  comparison_expr.FunctionMutable().GetArguments() = std::move(arguments);
  comparison_expr.BindInfoMutable().reset();
  comparison_expr.IsOperatorMutable() = true;
}

void BoundComparisonExpression::FlipType(
  BoundFunctionExpression& comparison_expr) {
  SetType(comparison_expr,
          FlipComparisonExpression(comparison_expr.GetExpressionType()));
}

}  // namespace duckdb
