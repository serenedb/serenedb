////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/planner/filter/compile_zonemap.hpp"

#include <optional>

#include "iresearch/formats/column/filter/conjunction_verdict.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/barrier.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {
namespace {

FilterPropagateResult NotVerdict(FilterPropagateResult child_result) {
  if (child_result == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  if (child_result == FilterPropagateResult::FILTER_TRUE_OR_NULL) {
    return FilterPropagateResult::FILTER_FALSE_OR_NULL;
  }
  return FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

template<bool NEGATED>
class BoolZonemapChecker final : public ZonemapChecker {
 public:
  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    if (stats.GetType().id() != LogicalTypeId::BOOLEAN) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    if (!stats.CanHaveNoNull()) {
      return FilterPropagateResult::FILTER_FALSE_OR_NULL;
    }
    if (!NumericStats::HasMinMax(stats)) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    const auto min_value = NumericStats::GetMinUnsafe<bool>(stats);
    if (min_value != NumericStats::GetMaxUnsafe<bool>(stats)) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    if (min_value == NEGATED) {
      return stats.CanHaveNull() ? FilterPropagateResult::FILTER_FALSE_OR_NULL
                                 : FilterPropagateResult::FILTER_ALWAYS_FALSE;
    }
    return stats.CanHaveNull() ? FilterPropagateResult::FILTER_TRUE_OR_NULL
                               : FilterPropagateResult::FILTER_ALWAYS_TRUE;
  }
};

class NotZonemapChecker final : public ZonemapChecker {
 public:
  explicit NotZonemapChecker(std::unique_ptr<ZonemapChecker> child_p)
    : child(std::move(child_p)) {}

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    return NotVerdict(child->Check(stats, context));
  }

  bool IsFullyCompiled() const final { return child->IsFullyCompiled(); }

 private:
  std::unique_ptr<ZonemapChecker> child;
};

class PruneCallbackZonemapChecker final : public ZonemapChecker {
 public:
  PruneCallbackZonemapChecker(
    const BoundFunctionExpression& function_p,
    std::vector<std::unique_ptr<BaseStatistics>> constant_stats_p,
    std::vector<idx_t> column_children_p)
    : function(function_p),
      constant_stats(std::move(constant_stats_p)),
      column_children(std::move(column_children_p)) {
    child_stats.reserve(constant_stats.size());
    for (auto& stats : constant_stats) {
      child_stats.emplace_back(stats.get());
    }
  }

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    for (auto child_idx : column_children) {
      child_stats[child_idx] = &stats;
    }
    FunctionStatisticsPruneInput input(function, function.BindInfo().get(),
                                       child_stats);
    return function.Function().GetFilterPruneCallback()(input);
  }

  bool IsFullyCompiled() const final { return false; }

 private:
  const BoundFunctionExpression& function;
  std::vector<std::unique_ptr<BaseStatistics>> constant_stats;
  std::vector<idx_t> column_children;
  mutable std::vector<optional_ptr<const BaseStatistics>> child_stats;
};

//! Everything else: delegate the subtree to the expression walk.
class FallbackZonemapChecker final : public ZonemapChecker {
 public:
  FallbackZonemapChecker(const Expression& expr_p, bool use_context_p)
    : expr(expr_p), use_context(use_context_p) {}

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    return ExpressionFilter::CheckExpressionStatistics(
      use_context ? context : nullptr, expr, stats);
  }

  bool IsFullyCompiled() const final { return false; }

 private:
  const Expression& expr;
  bool use_context;
};

//! Compilation outcome of a subtree: a checker, a compile-time-constant verdict
//! (folded by the enclosing conjunction, materialized only at the top), or
//! neither -- the subtree needs the statistics remaps of the walk (materialized
//! as FallbackZonemapChecker by the enclosure).
struct CompileResult {
  CompileResult() = default;
  template<typename T>
  CompileResult(std::unique_ptr<T> checker_p)
    : checker(std::move(checker_p)) {  // NOLINT
  }
  CompileResult(FilterPropagateResult verdict_p)
    : verdict(verdict_p) {  // NOLINT
  }

  std::unique_ptr<ZonemapChecker> checker;
  std::optional<FilterPropagateResult> verdict;
};

CompileResult CompileChecker(const Expression& expr, bool use_context);

bool IsColumnRef(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_REF &&
         downCast<BoundReferenceExpression>(expr).Index() == 0;
}

bool MayDeriveStats(const Expression& expr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_REF:
      return IsColumnRef(expr);
    case ExpressionClass::BOUND_CONSTANT:
    case ExpressionClass::BOUND_FUNCTION:
    case ExpressionClass::BOUND_CASE:
      return true;
    case ExpressionClass::BOUND_OPERATOR:
      return expr.GetExpressionType() == ExpressionType::OPERATOR_COALESCE &&
             !downCast<BoundOperatorExpression>(expr).GetChildren().empty();
    default:
      return false;
  }
}

CompileResult CompileRemappedInput(const Expression& input) {
  if (MayDeriveStats(input)) {
    return {};
  }
  return FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

CompileResult CompileComparison(const BoundFunctionExpression& func) {
  auto comparison = func.GetExpressionType();
  auto& left = BoundComparisonExpression::Left(func);
  auto& right = BoundComparisonExpression::Right(func);
  optional_ptr<const Expression> input;
  optional_ptr<const BoundConstantExpression> constant_expr;
  if (right.GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
    input = &left;
    constant_expr = &downCast<BoundConstantExpression>(right);
  } else if (left.GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
    input = &right;
    constant_expr = &downCast<BoundConstantExpression>(left);
    comparison = FlipComparisonExpression(comparison);
  } else {
    if (MayDeriveStats(left) && MayDeriveStats(right)) {
      return {};
    }
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  if (!IsColumnRef(*input)) {
    return CompileRemappedInput(*input);
  }
  auto& value = constant_expr->GetValue();
  if (value.IsNull()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& input_type = input->GetReturnType();
  if (input_type.id() == LogicalTypeId::VARIANT ||
      value.type().id() == LogicalTypeId::VARIANT) {
    return {};
  }
  if (value.type() != input_type) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  return ZonemapChecker::CompileComparison(comparison, value);
}

CompileResult CompileBetween(const BoundFunctionExpression& between) {
  auto& lower = BoundBetweenExpression::LowerBound(between);
  auto& upper = BoundBetweenExpression::UpperBound(between);
  if (lower.GetExpressionType() != ExpressionType::VALUE_CONSTANT ||
      upper.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& lower_value = downCast<BoundConstantExpression>(lower).GetValue();
  auto& upper_value = downCast<BoundConstantExpression>(upper).GetValue();
  if (lower_value.IsNull() || upper_value.IsNull()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& input = BoundBetweenExpression::Input(between);
  if (!IsColumnRef(input)) {
    return CompileRemappedInput(input);
  }
  auto& input_type = input.GetReturnType();
  if (input_type.id() == LogicalTypeId::VARIANT ||
      lower_value.type() != input_type || upper_value.type() != input_type) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  const auto lower_comparison =
    BoundBetweenExpression::LowerComparisonType(between);
  const auto upper_comparison =
    BoundBetweenExpression::UpperComparisonType(between);
  return ZonemapChecker::CompileBetween(lower_comparison, lower_value,
                                        upper_comparison, upper_value);
}

CompileResult CompileIn(const BoundOperatorExpression& op) {
  if (op.GetChildren().size() <= 1) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& input = *op.GetChildren()[0];
  if (!IsColumnRef(input)) {
    return CompileRemappedInput(input);
  }
  auto& input_type = input.GetReturnType();
  std::vector<const Value*> values;
  values.reserve(op.GetChildren().size() - 1);
  for (idx_t i = 1; i < op.GetChildren().size(); i++) {
    auto& child = *op.GetChildren()[i];
    if (child.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    auto& value = downCast<BoundConstantExpression>(child).GetValue();
    if (value.type() != input_type) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    if (!value.IsNull()) {
      values.push_back(&value);
    }
  }
  if (values.empty()) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  return ZonemapChecker::CompileIn(input_type, values);
}

CompileResult CompileNot(const BoundOperatorExpression& op, bool use_context) {
  if (op.GetChildren().size() != 1) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& child = *op.GetChildren()[0];
  if (child.GetExpressionType() == ExpressionType::COMPARE_IN) {
    auto& in_children = downCast<BoundOperatorExpression>(child).GetChildren();
    if (in_children.size() == 2 &&
        in_children[1]->GetExpressionType() == ExpressionType::VALUE_CONSTANT &&
        downCast<BoundConstantExpression>(*in_children[1])
          .GetValue()
          .IsNull()) {
      return FilterPropagateResult::FILTER_FALSE_OR_NULL;
    }
  }
  if (child.GetExpressionClass() == ExpressionClass::BOUND_REF) {
    if (IsColumnRef(child) &&
        child.GetReturnType().id() == LogicalTypeId::BOOLEAN) {
      return std::make_unique<BoolZonemapChecker<true>>();
    }
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto compiled = CompileChecker(child, use_context);
  if (compiled.verdict) {
    return NotVerdict(*compiled.verdict);
  }
  if (!compiled.checker) {
    return {};
  }
  return std::make_unique<NotZonemapChecker>(std::move(compiled.checker));
}

CompileResult CompileOperator(const BoundOperatorExpression& op,
                              bool use_context) {
  switch (op.GetExpressionType()) {
    case ExpressionType::OPERATOR_IS_NULL:
    case ExpressionType::OPERATOR_IS_NOT_NULL: {
      if (op.GetChildren().empty()) {
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
      auto& child = *op.GetChildren()[0];
      if (!IsColumnRef(child)) {
        return CompileRemappedInput(child);
      }
      return ZonemapChecker::CompileNullCheck(op.GetExpressionType() ==
                                              ExpressionType::OPERATOR_IS_NULL);
    }
    case ExpressionType::COMPARE_IN:
      return CompileIn(op);
    case ExpressionType::OPERATOR_NOT:
      return CompileNot(op, use_context);
    default:
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
}

CompileResult CompileOptionalFilter(
  const BoundFunctionExpression& func,
  optional_ptr<const Expression> child_filter) {
  if (!child_filter || func.GetChildren().empty()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& column = *func.GetChildren()[0];
  if (!IsColumnRef(column)) {
    return CompileRemappedInput(column);
  }
  return CompileChecker(*child_filter, false);
}

CompileResult CompilePruneCallback(const BoundFunctionExpression& func) {
  auto callback = func.Function().GetFilterPruneCallback();
  auto bind_info = func.BindInfo().get();
  if (callback == OptionalFilterScalarFun::FilterPrune) {
    if (!bind_info) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    return CompileOptionalFilter(
      func,
      downCast<OptionalFilterFunctionData>(*bind_info).child_filter_expr.get());
  }
  if (callback == SelectivityOptionalFilterScalarFun::FilterPrune) {
    if (!bind_info) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    return CompileOptionalFilter(
      func, downCast<SelectivityOptionalFilterFunctionData>(*bind_info)
              .child_filter_expr.get());
  }
  if (callback == DynamicFilterScalarFun::FilterPrune) {
    if (!bind_info) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    auto& data = downCast<DynamicFilterFunctionData>(*bind_info);
    if (!data.filter_data || func.GetChildren().empty()) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    auto& column = *func.GetChildren()[0];
    if (!IsColumnRef(column)) {
      return CompileRemappedInput(column);
    }
    return ZonemapChecker::CompileDynamic(data.filter_data,
                                          column.GetReturnType());
  }
  auto& children = func.GetChildren();
  std::vector<std::unique_ptr<BaseStatistics>> constant_stats;
  std::vector<idx_t> column_children;
  constant_stats.reserve(children.size());
  for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
    auto& child = *children[child_idx];
    std::unique_ptr<BaseStatistics> child_stats;
    if (IsColumnRef(child)) {
      column_children.push_back(child_idx);
    } else if (child.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
      child_stats = BaseStatistics::FromConstant(
                      downCast<BoundConstantExpression>(child).GetValue())
                      .ToUnique();
    } else if (MayDeriveStats(child)) {
      return {};
    }
    constant_stats.push_back(std::move(child_stats));
  }
  return std::make_unique<PruneCallbackZonemapChecker>(
    func, std::move(constant_stats), std::move(column_children));
}

CompileResult CompileFunction(const BoundFunctionExpression& func,
                              bool use_context) {
  if (ExpressionBarrier::IsBarrier(func)) {
    return CompileChecker(*func.GetChildren()[0], use_context);
  }
  if (func.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
    return CompileBetween(func);
  }
  if (BoundComparisonExpression::IsComparison(func.GetExpressionType())) {
    return CompileComparison(func);
  }
  if (!func.Function().HasFilterPruneCallback()) {
    if (func.GetReturnType().id() != LogicalTypeId::BOOLEAN) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    return {};
  }
  return CompilePruneCallback(func);
}

template<bool IS_AND>
bool CollectConjunctionChildren(
  const BoundConjunctionExpression& conj, bool use_context,
  std::vector<std::unique_ptr<ZonemapChecker>>& children,
  FilterPropagateResult& folded,
  std::optional<FilterPropagateResult>& stop_verdict) {
  for (auto& child : conj.GetChildren()) {
    if (stop_verdict) {
      return true;
    }
    if (child->GetExpressionType() == conj.GetExpressionType()) {
      if (!CollectConjunctionChildren<IS_AND>(
            downCast<BoundConjunctionExpression>(*child), use_context, children,
            folded, stop_verdict)) {
        return false;
      }
      continue;
    }
    auto compiled = CompileChecker(*child, use_context);
    if (compiled.verdict) {
      auto verdict = *compiled.verdict;
      if (verdict == ConjunctionIdentity<IS_AND>()) {
        continue;
      }
      if (IS_AND && IsTerminal<IS_AND>(verdict)) {
        children.push_back(ZonemapChecker::CompileVerdict(verdict));
        stop_verdict = verdict;
        continue;
      }
      if (!IS_AND && verdict == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
        return false;
      }
      if (!IS_AND && folded == FilterPropagateResult::NO_PRUNING_POSSIBLE) {
        continue;
      }
      folded = CombineConjunction<IS_AND>(folded, verdict);
      continue;
    }
    if (!compiled.checker) {
      compiled.checker =
        std::make_unique<FallbackZonemapChecker>(*child, use_context);
    }
    children.push_back(std::move(compiled.checker));
  }
  return true;
}

template<bool IS_AND>
CompileResult CompileConjunction(const BoundConjunctionExpression& conj,
                                 bool use_context) {
  std::vector<std::unique_ptr<ZonemapChecker>> children;
  children.reserve(conj.GetChildren().size());
  auto folded = ConjunctionIdentity<IS_AND>();
  std::optional<FilterPropagateResult> stop_verdict;
  if (!CollectConjunctionChildren<IS_AND>(conj, use_context, children, folded,
                                          stop_verdict)) {
    return FilterPropagateResult::FILTER_ALWAYS_TRUE;
  }
  if (children.empty()) {
    return folded;
  }
  if (children.size() == 1) {
    if (stop_verdict) {
      return *stop_verdict;
    }
    if (folded == ConjunctionIdentity<IS_AND>()) {
      return std::move(children[0]);
    }
  }
  if constexpr (IS_AND) {
    return ZonemapChecker::CompileAnd(std::move(children), folded);
  } else {
    return ZonemapChecker::CompileOr(std::move(children), folded);
  }
}

CompileResult CompileChecker(const Expression& expr, bool use_context) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_CONJUNCTION: {
      auto& conj = downCast<BoundConjunctionExpression>(expr);
      switch (conj.GetExpressionType()) {
        case ExpressionType::CONJUNCTION_AND:
          return CompileConjunction<true>(conj, use_context);
        case ExpressionType::CONJUNCTION_OR:
          return CompileConjunction<false>(conj, use_context);
        default:
          return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
    }
    case ExpressionClass::BOUND_OPERATOR:
      return CompileOperator(downCast<BoundOperatorExpression>(expr),
                             use_context);
    case ExpressionClass::BOUND_FUNCTION:
      return CompileFunction(downCast<BoundFunctionExpression>(expr),
                             use_context);
    case ExpressionClass::BOUND_REF:
      if (IsColumnRef(expr) &&
          expr.GetReturnType().id() == LogicalTypeId::BOOLEAN) {
        return std::make_unique<BoolZonemapChecker<false>>();
      }
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    default:
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
}

}  // namespace

std::unique_ptr<ZonemapChecker> CompileZonemapChecker(const Expression& expr) {
  auto compiled = CompileChecker(expr, true);
  if (compiled.checker) {
    return std::move(compiled.checker);
  }
  if (compiled.verdict) {
    return ZonemapChecker::CompileVerdict(*compiled.verdict);
  }
  return std::make_unique<FallbackZonemapChecker>(expr, true);
}

}  // namespace duckdb
