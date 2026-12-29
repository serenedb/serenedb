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

#include "server/planner/expression/function.hpp"

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/arg_properties.hpp"
#include "server/function/lambda_functions.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/optimizer/statistics_propagator.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/lambda.hpp"
#include "server/planner/expression/subquery_value.hpp"

namespace duckdb {
namespace {

bool TryEvaluateAtConstants(ClientContext& context,
                            const BoundFunctionExpression& func,
                            const std::vector<Value>& arg_values,
                            Value& result) {
  std::vector<std::unique_ptr<Expression>> children;
  children.reserve(arg_values.size());
  for (auto& v : arg_values) {
    children.push_back(std::make_unique<BoundConstantExpression>(v));
  }
  // Functions such as alias() inspect expression metadata during execution.
  auto clone = func.CopyWithChildren(std::move(children));
  return ExpressionExecutor::TryEvaluateFoldable(context, *clone, result);
}

// Equal bounds need not imply identical inputs for certain types, so we skip
// this optimization for those values. Floating-point bounds only lose
// information for the sign of zero.
bool CanInferConstantFromNumericBounds(const BaseStatistics& stats) {
  return VisitPhysicalType(stats.GetType().InternalType(), [&]<typename T>() {
    if constexpr (std::is_floating_point_v<T>) {
      return NumericStats::GetMinUnsafe<T>(stats) != 0;
    } else {
      return !std::is_same_v<T, interval_t>;
    }
  });
}

column_binding_set_t ReadColumns(const Expression& expr) {
  column_binding_set_t columns;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& column) {
      columns.insert(column.Binding());
    });
  return columns;
}

bool IsFiniteBound(const Value& value) {
  switch (value.type().id()) {
    case LogicalTypeId::FLOAT:
      return Value::IsFinite(value.GetValue<float>());
    case LogicalTypeId::DOUBLE:
      return Value::IsFinite(value.GetValue<double>());
    default:
      return true;
  }
}

bool TryInferConstantBounds(const BaseStatistics& stats, Value& constant) {
  if (stats.CanHaveNull() && !stats.CanHaveNoNull()) {
    constant = Value(stats.GetType());
    return true;
  }
  // bounds of empty stats do not describe any actual value
  if (stats.CanHaveNull() || !stats.CanHaveNoNull()) {
    return false;
  }
  if (stats.GetStatsType() == StatisticsType::NUMERIC_STATS &&
      NumericStats::HasMinMax(stats)) {
    if (!NumericStats::IsConstant(stats) ||
        !CanInferConstantFromNumericBounds(stats)) {
      return false;
    }
    constant = NumericStats::Min(stats);
    return true;
  }
  if ((stats.GetType().id() == LogicalTypeId::VARCHAR ||
       stats.GetType().id() == LogicalTypeId::BLOB) &&
      StringStats::HasMinMax(stats) &&
      StringStats::GetMinType(stats) == StringStatsType::EXACT_STATS &&
      StringStats::GetMaxType(stats) == StringStatsType::EXACT_STATS &&
      StringStats::Min(stats) == StringStats::Max(stats)) {
    constant =
      Value::BLOB_RAW(StringStats::Min(stats)).WithType(stats.GetType());
    return true;
  }
  return false;
}

}  // namespace

std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateConstantInputs(
  ClientContext& context, const BoundFunctionExpression& func,
  const std::vector<BaseStatistics>& child_stats) {
  if (func.Function().GetStability() != FunctionStability::CONSISTENT ||
      func.GetChildren().empty()) {
    return nullptr;
  }
  // Lambda arguments are placeholders, not SQL values that can be evaluated
  // independently.
  if (func.Function().HasBindLambdaCallback()) {
    return nullptr;
  }
  std::vector<Value> values;
  values.reserve(func.GetChildren().size());
  for (idx_t idx = 0; idx < func.GetChildren().size(); ++idx) {
    auto& child = *func.GetChildren()[idx];
    auto& stats = child_stats[idx];
    Value value;
    if (child.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
      value = downCast<BoundConstantExpression>(child).GetValue();
    } else if (!TryInferConstantBounds(stats, value)) {
      return nullptr;
    }
    values.emplace_back(std::move(value));
  }
  Value result;
  if (!TryEvaluateAtConstants(context, func, values, result)) {
    return nullptr;
  }
  return BaseStatistics::FromConstant(result).ToUnique();
}

//! Evaluate `func` at the lo/hi corner of each child's value range to derive
//! output min/max. Decreasing args are swapped so f(lo_args) and f(hi_args)
//! bracket the output range.
std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateMonotoneBounds(
  ClientContext& context, const BoundFunctionExpression& func,
  const std::vector<BaseStatistics>& child_stats) {
  if (!func.Function().HasArgProperties() || func.GetChildren().empty()) {
    return nullptr;
  }
  if (func.Function().GetStability() != FunctionStability::CONSISTENT) {
    return nullptr;
  }
  if (BaseStatistics::GetStatsType(func.GetReturnType()) !=
        StatisticsType::NUMERIC_STATS ||
      func.GetReturnType().InternalType() == PhysicalType::BOOL) {
    return nullptr;
  }

  std::vector<Value> lo_args(func.GetChildren().size());
  std::vector<Value> hi_args(func.GetChildren().size());
  // SPECIAL_HANDLING means the function may produce nulls on non-null inputs
  // (e.g. try_cast).
  bool output_can_have_null = (func.Function().GetNullHandling() !=
                               FunctionNullHandling::DEFAULT_NULL_HANDLING);

  for (idx_t i = 0; i < func.GetChildren().size(); i++) {
    auto& child = *func.GetChildren()[i];
    auto& cs = child_stats[i];
    const auto props = func.Function().GetArgProperties(i);

    if (child.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
      auto& v = downCast<BoundConstantExpression>(child).GetValue();
      if (v.IsNull()) {
        return nullptr;
      }
      lo_args[i] = v;
      hi_args[i] = v;
      continue;
    }

    auto m = props.monotonicity;
    if (cs.CanHaveNull()) {
      output_can_have_null = true;
    }
    if (cs.GetStatsType() != StatisticsType::NUMERIC_STATS ||
        !NumericStats::HasMinMax(cs) ||
        NumericStats::HoldsValuesBelowInfinity(cs)) {
      return nullptr;
    }
    Value lo = NumericStats::Min(cs);
    Value hi = NumericStats::Max(cs);
    if (!IsFiniteBound(lo) || !IsFiniteBound(hi)) {
      return nullptr;
    }

    if (!IsKnownMonotonic(m)) {
      return nullptr;
    }

    if (m == Monotonicity::CONSTANT) {
      lo_args[i] = lo;
      hi_args[i] = std::move(lo);
      continue;
    }
    if (IsMonotonicIncreasing(m)) {
      lo_args[i] = std::move(lo);
      hi_args[i] = std::move(hi);
    } else {
      D_ASSERT(IsMonotonicDecreasing(m));
      lo_args[i] = std::move(hi);
      hi_args[i] = std::move(lo);
    }
  }

  Value out_lo, out_hi;
  if (!TryEvaluateAtConstants(context, func, lo_args, out_lo) ||
      !TryEvaluateAtConstants(context, func, hi_args, out_hi)) {
    return nullptr;
  }
  // NaN/NULL at a corner means the input was NaN/NULL (column contains NaN, or
  // year(±infinity)). NaN is excluded even though DuckDB orders it above all
  // other values: negate(NaN) = NaN, which would violate NON_INCREASING if NaN
  // were treated as a valid corner. Bail instead.
  const auto is_unusable = [](const Value& v) {
    if (v.IsNull()) {
      return true;
    }
    switch (v.type().id()) {
      case LogicalTypeId::DOUBLE:
        return Value::IsNan(v.GetValue<double>());
      case LogicalTypeId::FLOAT:
        return Value::IsNan(v.GetValue<float>());
      default:
        return false;
    }
  };
  if (is_unusable(out_lo) || is_unusable(out_hi)) {
    return nullptr;
  }
  if (out_hi < out_lo) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Monotonic arg annotation violated for ",
              SQLQuotedIdentifier::ToString(func.Function().GetName()),
              ": output min exceeds output max"));
  }

  auto result = NumericStats::CreateEmpty(func.GetReturnType());
  NumericStats::SetMin(result, out_lo);
  NumericStats::SetMax(result, out_hi);

  result.Set(StatsInfo::CAN_HAVE_VALID_VALUES);
  if (output_can_have_null) {
    result.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  }
  return result.ToUnique();
}

std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(
  BoundFunctionExpression& func, std::unique_ptr<Expression>& expr_ptr) {
  if (func.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
    return PropagateBetween(func, expr_ptr);
  }
  if (BoundComparisonExpression::IsComparison(func)) {
    return PropagateComparison(func, expr_ptr);
  }
  if (SubqueryValue::IsValue(func) && SubqueryValue::CanThrow(func)) {
    auto& computation = func.GetChildrenMutable()[0];
    auto propagated = computation->Copy();
    auto value_stats = PropagateExpression(propagated);
    if (ReadColumns(*propagated) == ReadColumns(*computation)) {
      computation = std::move(propagated);
    }
    return value_stats;
  }
  std::vector<BaseStatistics> stats;
  stats.reserve(func.GetChildrenMutable().size());
  for (idx_t i = 0; i < func.GetChildrenMutable().size(); i++) {
    auto stat = PropagateExpression(func.GetChildrenMutable()[i]);
    if (!stat) {
      stats.push_back(BaseStatistics::CreateUnknown(
        func.GetChildrenMutable()[i]->GetReturnType()));
    } else {
      stats.push_back(stat->Copy());
    }
  }
  if (func.Function().GetName() == InvokeFun::Name) {
    return PropagateInvoke(func, stats);
  }
  auto constant_stats = PropagateConstantInputs(context, func, stats);
  if (constant_stats) {
    return constant_stats;
  }
  if (func.Function().HasStatisticsCallback()) {
    FunctionStatisticsInput input(func, func.BindInfo().get(), stats,
                                  &expr_ptr);
    input.statistics_hidden = statistics_hidden;
    return func.Function().GetStatisticsCallback()(context, input);
  }
  return PropagateMonotoneBounds(context, func, stats);
}

std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateInvoke(
  BoundFunctionExpression& invoke, const std::vector<BaseStatistics>& stats) {
  auto& children = invoke.GetChildrenMutable();
  auto& lambda = downCast<BoundLambdaExpression>(*children[0]);
  const auto parameter_count = lambda.ParameterCount();
  std::vector<BaseStatistics> columns;
  columns.reserve(children.size() - 1);
  for (idx_t column = 0; column + 1 < children.size(); column++) {
    columns.push_back(
      stats[column < parameter_count ? parameter_count - column : column + 1]
        .Copy());
  }
  auto body = lambda.LambdaExpr()->Copy();
  auto outer_columns = lambda_columns;
  lambda_columns = &columns;
  auto result = PropagateExpression(body);
  lambda_columns = outer_columns;
  std::shared_ptr<Expression> shared_body = std::move(body);
  lambda.SetLambdaExpr(shared_body);
  downCast<LambdaFunctionData>(*invoke.BindInfoMutable())
    .SetLambdaExpression(std::move(shared_body));
  return result;
}

}  // namespace duckdb
