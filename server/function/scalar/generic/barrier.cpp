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

#include "server/planner/expression/barrier.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <optional>

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {
namespace {

struct BarrierBindData final : public VariableReturnBindData {
  BarrierBindData(LogicalType type,
                  std::optional<std::vector<column_t>> view_condition_columns)
    : VariableReturnBindData(std::move(type)),
      view_condition_columns(std::move(view_condition_columns)) {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<BarrierBindData>(stype, view_condition_columns);
  }

  bool Equals(const FunctionData& other_p) const final {
    const auto& other = downCast<BarrierBindData>(other_p);
    return stype == other.stype &&
           view_condition_columns == other.view_condition_columns;
  }

  std::optional<std::vector<column_t>> view_condition_columns;
};

const BarrierBindData& BindDataOf(const Expression& barrier) {
  return downCast<BarrierBindData>(
    *downCast<BoundFunctionExpression>(barrier).BindInfo());
}

void BarrierFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  result.Reference(args.data[0]);
}

std::unique_ptr<FunctionData> BarrierBind(BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  bound_function.SetReturnType(arguments[0]->GetReturnType());
  return std::make_unique<BarrierBindData>(bound_function.GetReturnType(),
                                           std::nullopt);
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

idx_t ExpressionBarrier::Level(const Expression& expr) {
  idx_t level = 0;
  ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
    level = std::max(level, Level(child));
  });
  return level + (IsBarrier(expr) ? 1 : 0);
}

ExpressionBarrier::Levels ExpressionBarrier::LevelsOf(
  const Expression& filter) {
  if (filter.GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
    const auto level = Level(filter);
    return {.highest = level, .lowest = level};
  }
  std::optional<Levels> levels;
  for (const auto& child :
       downCast<BoundConjunctionExpression>(filter).GetChildren()) {
    if (ExpressionFilter::IsOptionalExpression(*child)) {
      continue;
    }
    const auto level = Level(*child);
    if (!levels) {
      levels = {.highest = level, .lowest = level};
    }
    levels->highest = std::max(levels->highest, level);
  }
  return levels.value_or(Levels{.highest = 0, .lowest = 0});
}

ExpressionBarrier::Levels ExpressionBarrier::LevelsOf(
  const TableFilter& filter) {
  return LevelsOf(
    *ExpressionFilter::GetExpressionFilter(filter, "LevelsOf").expr);
}

void ExpressionBarrier::Sort(
  std::vector<std::unique_ptr<Expression>>& filters) {
  absl::c_stable_sort(filters, [](const auto& left, const auto& right) {
    return Level(*left) < Level(*right);
  });
}

bool ExpressionBarrier::WaitsFor(const Expression& expr, column_t column) {
  const auto* columns =
    IsBarrier(expr) ? &BindDataOf(expr).view_condition_columns : nullptr;
  return !columns || !*columns || absl::c_contains(**columns, column);
}

std::unique_ptr<Expression> ExpressionBarrier::Wrap(
  std::unique_ptr<Expression> expr,
  std::optional<std::vector<column_t>> view_condition_columns) {
  if (IsBarrier(*expr)) {
    view_condition_columns = BindDataOf(*expr).view_condition_columns;
  }
  auto return_type = expr->GetReturnType();
  auto function = GetBarrierFunction(return_type);

  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(std::move(expr));
  return std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction(function), std::move(arguments),
    std::make_unique<BarrierBindData>(return_type,
                                      std::move(view_condition_columns)));
}

}  // namespace duckdb
