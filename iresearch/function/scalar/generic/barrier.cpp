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

#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/function/scalar/nested_functions.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/expression_barrier.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

void BarrierFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  result.Reference(args.data[0]);
}

std::unique_ptr<FunctionData> BarrierBind(BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  bound_function.SetReturnType(arguments[0]->GetReturnType());
  return std::make_unique<VariableReturnBindData>(
    bound_function.GetReturnType());
}

std::unique_ptr<BaseStatistics> BarrierStats(ClientContext& context,
                                             FunctionStatisticsInput& input) {
  // the barrier returns its argument unchanged - the statistics of the child
  // carry over
  return input.child_stats[0].ToUnique();
}

ScalarFunction GetBarrierFunction(const LogicalType& type) {
  ScalarFunction fun(BarrierFun::Name, {}, type, BarrierFunction);
  fun.GetSignature().AddParameter("arg", type);
  fun.SetBindCallback(BarrierBind);
  fun.SetStatisticsCallback(BarrierStats);
  // default null handling replaces the call with a NULL constant when the
  // argument is typed as NULL - that would swallow the very expression the
  // barrier exists to preserve, e.g. __internal_barrier(error('boom'))
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  // the barrier itself never throws, but marking it fallible keeps the
  // expression out of every optimization that evaluates an expression on more
  // rows than it would otherwise see (dictionary execution, filter reordering)
  fun.SetFallible();
  return fun;
}

constexpr const char* INDEX_CONDITION_NAME = "__internal_index_condition";

bool ReadsColumns(const Expression& expr) {
  return ExpressionIterator::AnyExpression<BoundColumnRefExpression>(
    expr, [](const BoundColumnRefExpression&) { return true; });
}

}  // namespace

ScalarFunction BarrierFun::GetFunction() {
  return GetBarrierFunction(LogicalType::ANY);
}

bool ExpressionBarrier::IsBarrier(const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  return downCast<BoundFunctionExpression>(expr).Function().GetName() ==
         BarrierFun::Name;
}

bool ExpressionBarrier::Contains(const Expression& expr) {
  if (IsBarrier(expr)) {
    return true;
  }
  bool contains = false;
  ExpressionIterator::EnumerateChildren(
    expr, [&](const Expression& child) { contains |= Contains(child); });
  return contains;
}

bool ExpressionBarrier::Required(const Expression& expr) {
  return expr.CanThrow() || expr.IsVolatile() || expr.HasSubquery();
}

bool ExpressionBarrier::IsLeakproof(const Expression& expr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_COLUMN_REF:
    case ExpressionClass::BOUND_CONSTANT:
    case ExpressionClass::BOUND_PARAMETER:
      return true;
    case ExpressionClass::BOUND_CONJUNCTION:
    case ExpressionClass::BOUND_CASE:
      break;
    case ExpressionClass::BOUND_OPERATOR:
      switch (expr.GetExpressionType()) {
        case ExpressionType::OPERATOR_NOT:
        case ExpressionType::OPERATOR_IS_NULL:
        case ExpressionType::OPERATOR_IS_NOT_NULL:
        case ExpressionType::OPERATOR_COALESCE:
        case ExpressionType::COMPARE_IN:
        case ExpressionType::COMPARE_NOT_IN:
          break;
        default:
          return false;
      }
      break;
    case ExpressionClass::BOUND_FUNCTION: {
      auto& function = downCast<BoundFunctionExpression>(expr);
      if (BoundCastExpression::IsCast(expr)) {
        if (BoundCastExpression::CastCanThrow(
              BoundCastExpression::SourceType(function),
              BoundCastExpression::TargetType(function),
              BoundCastExpression::IsTryCast(function))) {
          return false;
        }
      } else if (!BoundComparisonExpression::IsComparison(expr) &&
                 expr.GetExpressionType() != ExpressionType::COMPARE_BETWEEN &&
                 !function.Function().IsLeakproof()) {
        return false;
      }
      break;
    }
    default:
      return false;
  }
  bool leakproof = true;
  ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
    leakproof = leakproof && IsLeakproof(child);
  });
  return leakproof;
}

std::unique_ptr<Expression> ExpressionBarrier::Wrap(
  std::unique_ptr<Expression> expr) {
  auto return_type = expr->GetReturnType();
  auto function = GetBarrierFunction(return_type);

  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(std::move(expr));
  return std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction(function), std::move(arguments),
    std::make_unique<VariableReturnBindData>(return_type));
}

bool ExpressionBarrier::AnsweredByIndex(const Expression& expr) {
  if (expr.IsVolatile() || expr.HasSubquery()) {
    return false;
  }
  const auto type = expr.GetExpressionType();
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION ||
      type == ExpressionType::OPERATOR_NOT ||
      type == ExpressionType::OPERATOR_IS_NULL ||
      type == ExpressionType::OPERATOR_IS_NOT_NULL) {
    bool answered = false;
    bool safe = true;
    ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
      const bool child_answered = AnsweredByIndex(child);
      answered = answered || child_answered;
      safe = safe && (child_answered || IsLeakproof(child));
    });
    return answered && safe;
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& function = downCast<BoundFunctionExpression>(expr);
  if (BoundCastExpression::IsCast(expr)) {
    return AnsweredByIndex(BoundCastExpression::Child(function));
  }
  const bool compares = BoundComparisonExpression::IsComparison(expr) ||
                        type == ExpressionType::COMPARE_BETWEEN;
  if (!compares && !function.Function().IsIndexOnly()) {
    return false;
  }
  idx_t operands = 0;
  bool answered = !compares;
  for (auto& child : function.GetChildren()) {
    if (ReadsColumns(*child)) {
      operands++;
      answered = answered || AnsweredByIndex(*child);
    }
  }
  return answered && operands == 1;
}

std::unique_ptr<Expression> ExpressionBarrier::WrapIndexCondition(
  std::unique_ptr<Expression> expr) {
  auto return_type = expr->GetReturnType();
  ScalarFunction function(INDEX_CONDITION_NAME, {}, return_type,
                          BarrierFunction);
  function.GetSignature().AddParameter("arg", return_type);

  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(std::move(expr));
  return std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction(function), std::move(arguments),
    std::make_unique<VariableReturnBindData>(return_type));
}

bool ExpressionBarrier::IsIndexCondition(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
         downCast<BoundFunctionExpression>(expr).Function().GetName() ==
           INDEX_CONDITION_NAME;
}

const Expression& ExpressionBarrier::IndexConditionChild(
  const Expression& expr) {
  D_ASSERT(IsIndexCondition(expr));
  return *downCast<BoundFunctionExpression>(expr).GetChildren()[0];
}

void ExpressionBarrier::RejectIndexCondition(const Expression& expr) {
  if (IsIndexCondition(expr)) {
    throw NotImplementedException(
      "a search condition on a secure view needs an inverted index that "
      "answers it");
  }
  ExpressionIterator::EnumerateChildren(
    expr, [](const Expression& child) { RejectIndexCondition(child); });
}

}  // namespace duckdb
