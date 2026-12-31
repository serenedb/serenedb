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

#include <absl/algorithm/container.h>

#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/column/filter/conjunction_verdict.hpp"
#include "iresearch/formats/column/output.hpp"
#include "iresearch/types/cast/statistics.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/function/scalar_function.hpp"
#include "server/optimizer/statistics/expression/derived.hpp"
#include "server/optimizer/statistics_propagator.hpp"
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
    const auto min_v = NumericStats::GetMinUnsafe<bool>(stats);
    const auto max_v = NumericStats::GetMaxUnsafe<bool>(stats);
    if (min_v != max_v) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    return min_v == NEGATED ? FalseUnlessNull(stats.CanHaveNull())
                            : TrueUnlessNull(stats.CanHaveNull());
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

class DerivedInputZonemapChecker final : public ZonemapChecker {
 public:
  DerivedInputZonemapChecker(DerivedStatistics input_p,
                             std::unique_ptr<ZonemapChecker> checker_p,
                             idx_t column_count_p)
    : input(std::move(input_p)),
      checker(std::move(checker_p)),
      column_count(column_count_p) {}

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    const auto derived = input.Derive(context, {&stats, column_count});
    return derived ? checker->Check(*derived, context)
                   : FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }

  bool IsFullyCompiled() const final { return false; }

 private:
  mutable DerivedStatistics input;
  std::unique_ptr<ZonemapChecker> checker;
  idx_t column_count;
};

class OperandsZonemapChecker final : public ZonemapChecker {
 public:
  OperandsZonemapChecker(ExpressionType comparison_p, DerivedStatistics left_p,
                         DerivedStatistics right_p, idx_t column_count_p)
    : comparison(comparison_p),
      left(std::move(left_p)),
      right(std::move(right_p)),
      column_count(column_count_p) {}

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    const auto left_stats = left.Derive(context, {&stats, column_count});
    if (!left_stats) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    const auto right_stats = right.Derive(context, {&stats, column_count});
    return right_stats ? StatisticsPropagator::PropagateComparison(
                           *left_stats, *right_stats, comparison)
                       : FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }

  bool IsFullyCompiled() const final { return false; }

 private:
  ExpressionType comparison;
  mutable DerivedStatistics left;
  mutable DerivedStatistics right;
  idx_t column_count;
};

bool TryGetVariantComparisonStatsType(const LogicalType& typed_type,
                                      const LogicalType& constant_type,
                                      LogicalType& comparison_type) {
  if (typed_type == constant_type) {
    comparison_type = typed_type;
    return true;
  }
  if (!typed_type.IsIntegral() || !constant_type.IsIntegral()) {
    return false;
  }
  if (!LogicalType::DefaultTryGetMaxLogicalType(typed_type, constant_type,
                                                comparison_type)) {
    return false;
  }
  return comparison_type.IsIntegral();
}

class VariantZonemapChecker final : public ZonemapChecker {
 public:
  VariantZonemapChecker(ExpressionType comparison_p, Value constant_p)
    : comparison(comparison_p), constant(std::move(constant_p)) {}

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    if (stats.GetStatsType() != StatisticsType::VARIANT_STATS ||
        !VariantStats::IsShredded(stats)) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    auto& shredded_stats = VariantStats::GetShreddedStats(stats);
    if (!VariantShreddedStats::IsFullyShredded(shredded_stats)) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    auto& typed_stats = VariantStats::GetTypedStats(shredded_stats);
    if (typed_stats.GetType() != typed_type) {
      Compile(typed_stats.GetType());
    }
    if (!checker || !typed_stats.CanHaveNoNull()) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    if (typed_constant.type() == typed_type) {
      return checker->Check(typed_stats, context);
    }
    const auto cast_stats = CastStatistics::TryPropagate(
      typed_stats, typed_type, typed_constant.type());
    return cast_stats ? checker->Check(*cast_stats, context)
                      : FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }

  bool IsFullyCompiled() const final { return false; }

 private:
  void Compile(const LogicalType& type) const {
    typed_type = type;
    checker.reset();
    if (type.IsNested() || type.id() == LogicalTypeId::VARIANT) {
      return;
    }
    if (constant.type().id() == LogicalTypeId::VARIANT) {
      constant = VariantValue::GetValue(constant);
    }
    LogicalType comparison_type;
    if (constant.IsNull() ||
        !TryGetVariantComparisonStatsType(type, constant.type(),
                                          comparison_type)) {
      return;
    }
    if (auto cast_constant = constant.DefaultTryCastAs(comparison_type)) {
      typed_constant = std::move(*cast_constant);
      checker = ZonemapChecker::CompileComparison(comparison, typed_constant);
    }
  }

  ExpressionType comparison;
  mutable Value constant;
  mutable LogicalType typed_type;
  mutable Value typed_constant;
  mutable std::unique_ptr<ZonemapChecker> checker;
};

class PruneCallbackZonemapChecker final : public ZonemapChecker {
 public:
  PruneCallbackZonemapChecker(const BoundFunctionExpression& function_p,
                              idx_t column_count_p)
    : function(function_p), column_count(column_count_p) {
    auto& children = function.GetChildren();
    arguments.reserve(children.size());
    child_stats.resize(children.size());
    for (idx_t i = 0; i < children.size(); i++) {
      auto& argument = arguments.emplace_back(*children[i], column_count);
      if (BoundConstantExpression::TryGet(*children[i])) {
        child_stats[i] = argument.Derive(nullptr, {});
      } else if (argument.CanDerive()) {
        derived_children.push_back(i);
      }
    }
  }

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    // Derive the statistics of each argument. This lets a callback prune
    // regardless of which argument is the column and which is the constant
    // (e.g. `foo(col, const)` vs `foo(const, col`). Entries are null when an
    // argument's stats can't be derived.
    for (auto child_idx : derived_children) {
      child_stats[child_idx] =
        arguments[child_idx].Derive(context, {&stats, column_count});
    }
    FunctionStatisticsPruneInput input(function, function.BindInfo().get(),
                                       child_stats);
    return function.Function().GetFilterPruneCallback()(input);
  }

  bool IsFullyCompiled() const final { return false; }

 private:
  const BoundFunctionExpression& function;
  idx_t column_count;
  std::vector<idx_t> derived_children;
  mutable std::vector<DerivedStatistics> arguments;
  mutable std::vector<optional_ptr<const BaseStatistics>> child_stats;
};

//! Compilation outcome of a subtree: a checker, or without one a
//! compile-time-constant verdict (folded by the enclosing conjunction,
//! materialized only at the top).
struct CompileResult {
  template<typename T>
  CompileResult(std::unique_ptr<T> checker_p)
    : checker(std::move(checker_p)) {  // NOLINT
  }
  CompileResult(FilterPropagateResult verdict_p)
    : verdict(verdict_p) {  // NOLINT
  }

  std::unique_ptr<ZonemapChecker> checker;
  FilterPropagateResult verdict = FilterPropagateResult::NO_PRUNING_POSSIBLE;
};

CompileResult CompileChecker(const Expression& expr, idx_t column_count);

bool IsColumnRef(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_REF &&
         downCast<BoundReferenceExpression>(expr).Index() == 0;
}

CompileResult CompileOverOperand(const Expression& operand, idx_t column_count,
                                 CompileResult compiled) {
  if (!compiled.checker || IsColumnRef(operand)) {
    return compiled;
  }
  DerivedStatistics input{operand, column_count};
  if (!input.CanDerive()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  return std::make_unique<DerivedInputZonemapChecker>(
    std::move(input), std::move(compiled.checker), column_count);
}

template<bool NEGATED>
CompileResult CompileBoolean(const Expression& operand, idx_t column_count) {
  if (operand.GetReturnType().id() != LogicalTypeId::BOOLEAN) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  return CompileOverOperand(operand, column_count,
                            std::make_unique<BoolZonemapChecker<NEGATED>>());
}

CompileResult CompileComparison(const BoundFunctionExpression& func,
                                idx_t column_count) {
  const auto [input, right, comparison] =
    BoundComparisonExpression::ConstantOnTheRight(func);
  const auto* constant = BoundConstantExpression::TryGet(right);
  if (!constant) {
    DerivedStatistics left_input{input, column_count};
    DerivedStatistics right_input{right, column_count};
    if (!left_input.CanDerive() || !right_input.CanDerive()) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    return std::make_unique<OperandsZonemapChecker>(
      comparison, std::move(left_input), std::move(right_input), column_count);
  }
  if (!IsColumnRef(input)) {
    if (const auto length = ExpressionFilter::GetLengthComparison(func);
        length && IsColumnRef(*length->function.input)) {
      return ZonemapChecker::CompileLength(
        length->function.output, length->comparison, length->constant);
    }
  }
  if (constant->IsNull()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& input_type = input.GetReturnType();
  if (input_type.id() == LogicalTypeId::VARIANT) {
    return CompileOverOperand(
      input, column_count,
      std::make_unique<VariantZonemapChecker>(comparison, *constant));
  }
  if (constant->type() != input_type) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  return CompileOverOperand(
    input, column_count,
    ZonemapChecker::CompileComparison(comparison, *constant));
}

//! `input BETWEEN lower AND upper` prunes when the input's derived range is
//! entirely outside [lower, upper] (always-false) or entirely inside it
//! (always-true). `input` may itself be a monotone function whose stats are
//! derived.
CompileResult CompileBetween(const BoundFunctionExpression& between,
                             idx_t column_count) {
  const auto* lower_value = BoundConstantExpression::TryGetNotNull(
    BoundBetweenExpression::LowerBound(between));
  const auto* upper_value = BoundConstantExpression::TryGetNotNull(
    BoundBetweenExpression::UpperBound(between));
  if (!lower_value || !upper_value) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& input = BoundBetweenExpression::Input(between);
  auto& input_type = input.GetReturnType();
  if (input_type.id() == LogicalTypeId::VARIANT ||
      lower_value->type() != input_type || upper_value->type() != input_type) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  const auto lower_comparison =
    BoundBetweenExpression::LowerComparisonType(between);
  const auto upper_comparison =
    BoundBetweenExpression::UpperComparisonType(between);
  return CompileOverOperand(
    input, column_count,
    ZonemapChecker::CompileBetween(lower_comparison, *lower_value,
                                   upper_comparison, *upper_value));
}

CompileResult CompileIn(const BoundOperatorExpression& op, idx_t column_count) {
  if (op.GetChildren().size() <= 1) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& input = *op.GetChildren()[0];
  auto& input_type = input.GetReturnType();
  std::vector<const Value*> values;
  values.reserve(op.GetChildren().size() - 1);
  for (idx_t i = 1; i < op.GetChildren().size(); i++) {
    const auto* value = BoundConstantExpression::TryGet(*op.GetChildren()[i]);
    if (!value || value->type() != input_type) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    if (!value->IsNull()) {
      values.push_back(value);
    }
  }
  if (values.empty()) {
    return input.CanThrow() ? FilterPropagateResult::NO_PRUNING_POSSIBLE
                            : FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  return CompileOverOperand(input, column_count,
                            ZonemapChecker::CompileIn(input_type, values));
}

bool IsInListWithNull(const Expression& expr) {
  if (expr.GetExpressionType() != ExpressionType::COMPARE_IN ||
      expr.CanThrow()) {
    return false;
  }
  const std::span children =
    downCast<BoundOperatorExpression>(expr).GetChildren();
  return absl::c_any_of(children.subspan(1),
                        [](const std::unique_ptr<Expression>& child) {
                          const auto* value =
                            BoundConstantExpression::TryGet(*child);
                          return value && value->IsNull();
                        });
}

CompileResult CompileNot(const BoundOperatorExpression& op,
                         idx_t column_count) {
  if (op.GetChildren().size() != 1) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& child = *op.GetChildren()[0];
  if (IsInListWithNull(child)) {
    // A match is false and a non-match is NULL after NOT; neither passes a
    // filter.
    return FilterPropagateResult::FILTER_FALSE_OR_NULL;
  }
  if (child.GetExpressionClass() == ExpressionClass::BOUND_REF) {
    return CompileBoolean<true>(child, column_count);
  }
  auto compiled = CompileChecker(child, column_count);
  if (!compiled.checker) {
    return NotVerdict(compiled.verdict);
  }
  return std::make_unique<NotZonemapChecker>(std::move(compiled.checker));
}

CompileResult CompileOperator(const BoundOperatorExpression& op,
                              idx_t column_count) {
  switch (op.GetExpressionType()) {
    case ExpressionType::OPERATOR_IS_NULL:
    case ExpressionType::OPERATOR_IS_NOT_NULL:
      if (op.GetChildren().empty()) {
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
      return CompileOverOperand(
        *op.GetChildren()[0], column_count,
        ZonemapChecker::CompileNullCheck(op.GetExpressionType() ==
                                         ExpressionType::OPERATOR_IS_NULL));
    case ExpressionType::COMPARE_IN:
      return CompileIn(op, column_count);
    case ExpressionType::OPERATOR_NOT:
      return CompileNot(op, column_count);
    default:
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
}

CompileResult CompileOptionalFilter(const BoundFunctionExpression& func,
                                    idx_t column_count) {
  const auto child_filter = ExpressionFilter::GetOptionalFilterChild(func);
  if (!child_filter || func.GetChildren().empty()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  return CompileOverOperand(*func.GetChildren()[0], column_count,
                            CompileChecker(*child_filter, 1));
}

CompileResult CompileDynamicFilter(const BoundFunctionExpression& func,
                                   idx_t column_count) {
  if (!func.BindInfo() || func.GetChildren().empty()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& filter_data =
    downCast<DynamicFilterFunctionData>(*func.BindInfo()).filter_data;
  if (!filter_data) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& column = *func.GetChildren()[0];
  return CompileOverOperand(
    column, column_count,
    ZonemapChecker::CompileDynamic(filter_data, column.GetReturnType()));
}

CompileResult CompileFunction(const BoundFunctionExpression& func,
                              idx_t column_count) {
  if (ExpressionBarrier::IsBarrier(func)) {
    // pruning never evaluates the expression, and only ever removes rows - the
    // barrier can be seen through
    return CompileChecker(*func.GetChildren()[0], column_count);
  }
  if (func.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
    return CompileBetween(func, column_count);
  }
  if (BoundComparisonExpression::IsComparison(func.GetExpressionType())) {
    return CompileComparison(func, column_count);
  }
  if (ExpressionFilter::IsRootOptionalExpression(func)) {
    return CompileOptionalFilter(func, column_count);
  }
  if (func.Function().GetName() == DynamicFilterScalarFun::NAME) {
    return CompileDynamicFilter(func, column_count);
  }
  if (func.Function().HasFilterPruneCallback()) {
    return std::make_unique<PruneCallbackZonemapChecker>(func, column_count);
  }
  return CompileBoolean<false>(func, column_count);
}

template<bool IS_AND>
bool CollectConjunctionChildren(
  const BoundConjunctionExpression& conj, idx_t column_count,
  std::vector<std::unique_ptr<ZonemapChecker>>& children,
  FilterPropagateResult& folded,
  std::optional<FilterPropagateResult>& stop_verdict) {
  for (auto& child : conj.GetChildren()) {
    if (stop_verdict) {
      return true;
    }
    if (child->GetExpressionType() == conj.GetExpressionType()) {
      if (!CollectConjunctionChildren<IS_AND>(
            downCast<BoundConjunctionExpression>(*child), column_count,
            children, folded, stop_verdict)) {
        return false;
      }
      continue;
    }
    auto compiled = CompileChecker(*child, column_count);
    if (compiled.checker) {
      children.push_back(std::move(compiled.checker));
      continue;
    }
    const auto verdict = compiled.verdict;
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
  }
  return true;
}

template<bool IS_AND>
CompileResult CompileConjunction(const BoundConjunctionExpression& conj,
                                 idx_t column_count) {
  std::vector<std::unique_ptr<ZonemapChecker>> children;
  children.reserve(conj.GetChildren().size());
  auto folded = ConjunctionIdentity<IS_AND>();
  std::optional<FilterPropagateResult> stop_verdict;
  if (!CollectConjunctionChildren<IS_AND>(conj, column_count, children, folded,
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

CompileResult CompileChecker(const Expression& expr, idx_t column_count) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_CONJUNCTION: {
      auto& conj = downCast<BoundConjunctionExpression>(expr);
      switch (conj.GetExpressionType()) {
        case ExpressionType::CONJUNCTION_AND:
          return CompileConjunction<true>(conj, column_count);
        case ExpressionType::CONJUNCTION_OR:
          return CompileConjunction<false>(conj, column_count);
        default:
          return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
    }
    case ExpressionClass::BOUND_OPERATOR:
      return CompileOperator(downCast<BoundOperatorExpression>(expr),
                             column_count);
    case ExpressionClass::BOUND_FUNCTION:
      return CompileFunction(downCast<BoundFunctionExpression>(expr),
                             column_count);
    case ExpressionClass::BOUND_REF:
      return CompileBoolean<false>(expr, column_count);
    default:
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
}

std::unique_ptr<ZonemapChecker> CompileOverColumns(const Expression& expr,
                                                   idx_t column_count) {
  auto compiled = CompileChecker(expr, column_count);
  return compiled.checker ? std::move(compiled.checker)
                          : ZonemapChecker::CompileVerdict(compiled.verdict);
}

}  // namespace

std::unique_ptr<ZonemapChecker> CompileZonemapChecker(const Expression& expr) {
  return CompileOverColumns(expr, 1);
}

MultiColumnChecker::MultiColumnChecker(const ExpressionFilter& filter)
  : _checker{CompileOverColumns(*filter.expr, filter.column_indexes.size())},
    _column_count{filter.column_indexes.size()} {}

FilterPropagateResult MultiColumnChecker::Check(
  std::span<const BaseStatistics> columns, ClientContext& context) const {
  SDB_ASSERT(columns.size() == _column_count);
  return _checker->Check(columns.front(), context);
}

}  // namespace duckdb
