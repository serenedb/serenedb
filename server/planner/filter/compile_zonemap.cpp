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
#include <span>

#include "iresearch/formats/column/filter/conjunction_verdict.hpp"
#include "iresearch/formats/column/output.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/utils/debug/assert.hpp"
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

template<bool NEGATED>
class BoolZonemapChecker final : public ZonemapChecker {
 public:
  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    return ExpressionFilter::CheckBooleanStatistics(stats, NEGATED);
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
  FallbackZonemapChecker(const Expression& expr_p, idx_t column_count_p,
                         bool use_context_p)
    : expr(expr_p), column_count(column_count_p), use_context(use_context_p) {}

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    return ExpressionFilter::CheckExpressionStatistics(
      use_context ? context : nullptr, expr, std::span(&stats, column_count));
  }

  bool IsFullyCompiled() const final { return false; }

 private:
  const Expression& expr;
  idx_t column_count;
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

CompileResult CompileChecker(const Expression& expr, idx_t column_count,
                             bool use_context);

bool IsColumnRef(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_REF &&
         downCast<BoundReferenceExpression>(expr).Index() == 0;
}

bool MayDeriveStats(const Expression& expr, idx_t column_count) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_REF:
      return downCast<BoundReferenceExpression>(expr).Index() < column_count;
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

CompileResult CompileRemappedInput(const Expression& input,
                                   idx_t column_count) {
  if (MayDeriveStats(input, column_count)) {
    return {};
  }
  return FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

CompileResult CompileComparison(const BoundFunctionExpression& func,
                                idx_t column_count) {
  const auto [input, right, comparison] =
    BoundComparisonExpression::ConstantOnTheRight(func);
  const auto* constant = BoundConstantExpression::TryGet(right);
  if (!constant) {
    if (MayDeriveStats(input, column_count) &&
        MayDeriveStats(right, column_count)) {
      return {};
    }
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  if (!IsColumnRef(input)) {
    if (const auto length = ExpressionFilter::GetLengthComparison(func);
        length && IsColumnRef(*length->function.input)) {
      return ZonemapChecker::CompileLength(
        length->function.output, length->comparison, length->constant);
    }
    return CompileRemappedInput(input, column_count);
  }
  auto& value = *constant;
  if (value.IsNull()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& input_type = input.GetReturnType();
  if (input_type.id() == LogicalTypeId::VARIANT ||
      value.type().id() == LogicalTypeId::VARIANT) {
    return {};
  }
  if (value.type() != input_type) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  return ZonemapChecker::CompileComparison(comparison, value);
}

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
  if (!IsColumnRef(input)) {
    return CompileRemappedInput(input, column_count);
  }
  auto& input_type = input.GetReturnType();
  if (input_type.id() == LogicalTypeId::VARIANT ||
      lower_value->type() != input_type || upper_value->type() != input_type) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  const auto lower_comparison =
    BoundBetweenExpression::LowerComparisonType(between);
  const auto upper_comparison =
    BoundBetweenExpression::UpperComparisonType(between);
  return ZonemapChecker::CompileBetween(lower_comparison, *lower_value,
                                        upper_comparison, *upper_value);
}

CompileResult CompileIn(const BoundOperatorExpression& op, idx_t column_count) {
  if (op.GetChildren().size() <= 1) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& input = *op.GetChildren()[0];
  if (!IsColumnRef(input)) {
    return CompileRemappedInput(input, column_count);
  }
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
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  return ZonemapChecker::CompileIn(input_type, values);
}

CompileResult CompileNot(const BoundOperatorExpression& op, idx_t column_count,
                         bool use_context) {
  if (op.GetChildren().size() != 1) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& child = *op.GetChildren()[0];
  if (ExpressionFilter::IsInListWithNull(child)) {
    // A match is false and a non-match is NULL after NOT; neither passes a
    // filter.
    return FilterPropagateResult::FILTER_FALSE_OR_NULL;
  }
  if (child.GetExpressionClass() == ExpressionClass::BOUND_REF) {
    if (IsColumnRef(child) &&
        child.GetReturnType().id() == LogicalTypeId::BOOLEAN) {
      return std::make_unique<BoolZonemapChecker<true>>();
    }
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto compiled = CompileChecker(child, column_count, use_context);
  if (compiled.verdict) {
    return NotVerdict(*compiled.verdict);
  }
  if (!compiled.checker) {
    return {};
  }
  return std::make_unique<NotZonemapChecker>(std::move(compiled.checker));
}

CompileResult CompileOperator(const BoundOperatorExpression& op,
                              idx_t column_count, bool use_context) {
  switch (op.GetExpressionType()) {
    case ExpressionType::OPERATOR_IS_NULL:
    case ExpressionType::OPERATOR_IS_NOT_NULL: {
      if (op.GetChildren().empty()) {
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
      auto& child = *op.GetChildren()[0];
      if (!IsColumnRef(child)) {
        return CompileRemappedInput(child, column_count);
      }
      return ZonemapChecker::CompileNullCheck(op.GetExpressionType() ==
                                              ExpressionType::OPERATOR_IS_NULL);
    }
    case ExpressionType::COMPARE_IN:
      return CompileIn(op, column_count);
    case ExpressionType::OPERATOR_NOT:
      return CompileNot(op, column_count, use_context);
    default:
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
}

CompileResult CompileOptionalFilter(const BoundFunctionExpression& func,
                                    optional_ptr<const Expression> child_filter,
                                    idx_t column_count) {
  if (!child_filter || func.GetChildren().empty()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& column = *func.GetChildren()[0];
  if (!IsColumnRef(column)) {
    return CompileRemappedInput(column, column_count);
  }
  return CompileChecker(*child_filter, 1, false);
}

CompileResult CompilePruneCallback(const BoundFunctionExpression& func,
                                   idx_t column_count) {
  auto callback = func.Function().GetFilterPruneCallback();
  auto bind_info = func.BindInfo().get();
  if (callback == OptionalFilterScalarFun::FilterPrune) {
    if (!bind_info) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    return CompileOptionalFilter(
      func,
      downCast<OptionalFilterFunctionData>(*bind_info).child_filter_expr.get(),
      column_count);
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
      return CompileRemappedInput(column, column_count);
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
    } else if (const auto* value = BoundConstantExpression::TryGet(child)) {
      child_stats = BaseStatistics::FromConstant(*value).ToUnique();
    } else if (MayDeriveStats(child, column_count)) {
      return {};
    }
    constant_stats.push_back(std::move(child_stats));
  }
  return std::make_unique<PruneCallbackZonemapChecker>(
    func, std::move(constant_stats), std::move(column_children));
}

CompileResult CompileFunction(const BoundFunctionExpression& func,
                              idx_t column_count, bool use_context) {
  if (ExpressionBarrier::IsBarrier(func)) {
    return CompileChecker(*func.GetChildren()[0], column_count, use_context);
  }
  if (func.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
    return CompileBetween(func, column_count);
  }
  if (BoundComparisonExpression::IsComparison(func.GetExpressionType())) {
    return CompileComparison(func, column_count);
  }
  if (!func.Function().HasFilterPruneCallback()) {
    if (func.GetReturnType().id() != LogicalTypeId::BOOLEAN) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    return {};
  }
  return CompilePruneCallback(func, column_count);
}

template<bool IS_AND>
bool CollectConjunctionChildren(
  const BoundConjunctionExpression& conj, idx_t column_count, bool use_context,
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
            use_context, children, folded, stop_verdict)) {
        return false;
      }
      continue;
    }
    auto compiled = CompileChecker(*child, column_count, use_context);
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
      compiled.checker = std::make_unique<FallbackZonemapChecker>(
        *child, column_count, use_context);
    }
    children.push_back(std::move(compiled.checker));
  }
  return true;
}

template<bool IS_AND>
CompileResult CompileConjunction(const BoundConjunctionExpression& conj,
                                 idx_t column_count, bool use_context) {
  std::vector<std::unique_ptr<ZonemapChecker>> children;
  children.reserve(conj.GetChildren().size());
  auto folded = ConjunctionIdentity<IS_AND>();
  std::optional<FilterPropagateResult> stop_verdict;
  if (!CollectConjunctionChildren<IS_AND>(conj, column_count, use_context,
                                          children, folded, stop_verdict)) {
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

CompileResult CompileChecker(const Expression& expr, idx_t column_count,
                             bool use_context) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_CONJUNCTION: {
      auto& conj = downCast<BoundConjunctionExpression>(expr);
      switch (conj.GetExpressionType()) {
        case ExpressionType::CONJUNCTION_AND:
          return CompileConjunction<true>(conj, column_count, use_context);
        case ExpressionType::CONJUNCTION_OR:
          return CompileConjunction<false>(conj, column_count, use_context);
        default:
          return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
    }
    case ExpressionClass::BOUND_OPERATOR:
      return CompileOperator(downCast<BoundOperatorExpression>(expr),
                             column_count, use_context);
    case ExpressionClass::BOUND_FUNCTION:
      return CompileFunction(downCast<BoundFunctionExpression>(expr),
                             column_count, use_context);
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

std::unique_ptr<ZonemapChecker> CompileOverColumns(const Expression& expr,
                                                   idx_t column_count) {
  auto compiled = CompileChecker(expr, column_count, true);
  if (compiled.checker) {
    return std::move(compiled.checker);
  }
  if (compiled.verdict) {
    return ZonemapChecker::CompileVerdict(*compiled.verdict);
  }
  return std::make_unique<FallbackZonemapChecker>(expr, column_count, true);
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
