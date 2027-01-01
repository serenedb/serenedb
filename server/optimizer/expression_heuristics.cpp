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

#include "server/optimizer/expression_heuristics.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/fixed_array.h>

#include <algorithm>
#include <ranges>
#include <span>
#include <utility>

#include "iresearch/runtime/filter_reorder.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/lambda_functions.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/expression/barrier.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression/subquery_value.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/filter/set.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

struct ExpressionCosts {
  std::unique_ptr<Expression> expr;
  idx_t cost;

  bool operator==(const ExpressionCosts& p) const { return cost == p.cost; }
  bool operator<(const ExpressionCosts& p) const { return cost < p.cost; }
};

std::vector<ExpressionCosts> Reorder(
  std::span<std::unique_ptr<Expression>> expressions, bool failing_stay) {
  std::vector<ExpressionCosts> expression_costs;
  expression_costs.reserve(expressions.size());
  idx_t block = 0;
  for (auto& expr : expressions) {
    expression_costs.push_back({nullptr, ExpressionHeuristics::Cost(*expr)});
    expression_costs.back().expr = std::move(expr);
    if (failing_stay && expression_costs.back().expr->CanThrow()) {
      if (expression_costs.size() - 1 - block > 1) {
        sort(expression_costs.begin() + NumericCast<int64_t>(block),
             expression_costs.end() - 1);
      }
      block = expression_costs.size();
    }
  }
  sort(expression_costs.begin() + NumericCast<int64_t>(block),
       expression_costs.end());
  return expression_costs;
}

void ReorderFast(std::span<std::unique_ptr<Expression>> expressions) {
  while (expressions.back()->CanThrow()) {
    expressions = expressions.first(expressions.size() - 1);
    if (expressions.size() == 1) {
      return;
    }
  }
  absl::FixedArray<ExpressionCosts, 12,
                   irs::DefaultInitAllocator<ExpressionCosts>>
    costs(expressions.size());
  auto non_failing = costs.begin();
  auto failing = costs.end();
  idx_t max_cost = 0;
  for (auto& expr : expressions) {
    const bool can_throw = &expr != &expressions.back() && expr->CanThrow();
    auto& entry = can_throw ? *--failing : *non_failing++;
    entry.expr.swap(expr);
    if (can_throw) {
      entry.cost = std::exchange(max_cost, 0);
    } else {
      entry.cost = ExpressionHeuristics::Cost(*entry.expr);
      max_cost = std::max(max_cost, entry.cost);
    }
  }
  absl::c_sort(std::span{costs.begin(), failing});

  auto out = expressions.begin();
  auto next = costs.begin();
  for (auto it = costs.end(); it != failing;) {
    auto& [expr, required_cost] = *--it;
    const auto cost = next == failing ? 0 : ExpressionHeuristics::Cost(*expr);
    while (next != failing &&
           (next->cost <= required_cost || next->cost < cost)) {
      out++->swap(next++->expr);
    }
    out++->swap(expr);
  }
  while (next != failing) {
    out++->swap(next++->expr);
  }
}

}  // namespace

std::unique_ptr<LogicalOperator> ExpressionHeuristics::Rewrite(
  std::unique_ptr<LogicalOperator> op) {
  if (Settings::Get<FilterReorderSetting>(optimizer.context) !=
      FilterReorder::NEVER) {
    VisitOperator(*op);
  }
  return op;
}

void ExpressionHeuristics::VisitOperator(LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
    // reorder all filter expressions
    if (op.expressions.size() > 1) {
      ReorderExpressions(op.expressions);
    }
  }

  // traverse recursively through the operator tree
  VisitOperatorChildren(op);
  VisitOperatorExpressions(op);
}

std::unique_ptr<Expression> ExpressionHeuristics::VisitReplace(
  BoundConjunctionExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  const auto sortable = [](const std::unique_ptr<Expression>& left,
                           const std::unique_ptr<Expression>& right) {
    return !left->IsVolatile() && !right->IsVolatile();
  };
  for (auto operands :
       expr.GetChildrenMutable() | std::views::chunk_by(sortable)) {
    ReorderExpressions(operands);
  }
  return nullptr;
}

void ExpressionHeuristics::ReorderExpressions(
  std::span<std::unique_ptr<Expression>> expressions) {
  if (expressions.size() < 2) {
    return;
  }
  for (auto& expr : expressions) {
    if (ExpressionBarrier::Contains(*expr)) {
      return;
    }
  }
  std::vector<ExpressionCosts> expression_costs;
  switch (Settings::Get<FilterReorderSetting>(optimizer.context)) {
    case FilterReorder::NEVER:
      return;
    case FilterReorder::SAFE:
      expression_costs = Reorder(expressions, true);
      break;
    case FilterReorder::FAST:
      return ReorderFast(expressions);
    case FilterReorder::ALWAYS:
      expression_costs = Reorder(expressions, false);
      break;
  }
  for (idx_t i = 0; i < expression_costs.size(); i++) {
    expressions[i] = std::move(expression_costs[i].expr);
  }
}

idx_t ExpressionHeuristics::BetweenExpressionCost(
  const BoundFunctionExpression& expr) {
  auto& input = BoundBetweenExpression::Input(expr);
  auto& lower_bound = BoundBetweenExpression::LowerBound(expr);
  auto& upper_bound = BoundBetweenExpression::UpperBound(expr);
  return Cost(input) + Cost(lower_bound) + Cost(upper_bound) + 10;
}

idx_t ExpressionHeuristics::ExpressionCost(const BoundCaseExpression& expr) {
  // CASE WHEN check THEN result_if_true ELSE result_if_false END
  idx_t case_cost = 0;
  for (auto& case_check : expr.CaseChecks()) {
    case_cost += Cost(*case_check.then_expr);
    case_cost += Cost(*case_check.when_expr);
  }
  case_cost += Cost(expr.Else());
  return case_cost;
}

idx_t ExpressionHeuristics::CastExpressionCost(
  const BoundFunctionExpression& expr) {
  // OPERATOR_CAST
  // determine cast cost by comparing cast_expr.source_type and
  // cast_expr_target_type
  auto source_type = BoundCastExpression::SourceType(expr);
  idx_t cast_cost = 0;
  if (expr.GetReturnType() != source_type) {
    // if cast from or to varchar
    // TODO: we might want to add more cases
    if (expr.GetReturnType().id() == LogicalTypeId::VARCHAR ||
        source_type.id() == LogicalTypeId::VARCHAR ||
        expr.GetReturnType().id() == LogicalTypeId::BLOB ||
        source_type.id() == LogicalTypeId::BLOB) {
      cast_cost = 200;
    } else {
      cast_cost = 5;
    }
  }
  return Cost(BoundCastExpression::Child(expr)) + cast_cost;
}

idx_t ExpressionHeuristics::ComparisonExpressionCost(
  const BoundFunctionExpression& expr) {
  // COMPARE_EQUAL, COMPARE_NOTEQUAL, COMPARE_GREATERTHAN,
  // COMPARE_GREATERTHANOREQUALTO, COMPARE_LESSTHAN, COMPARE_LESSTHANOREQUALTO
  auto& left = BoundComparisonExpression::Left(expr);
  auto& right = BoundComparisonExpression::Right(expr);
  return Cost(left) + 5 + Cost(right);
}

idx_t ExpressionHeuristics::ExpressionCost(
  const BoundConjunctionExpression& expr) {
  // CONJUNCTION_AND, CONJUNCTION_OR
  idx_t cost = 5;
  for (auto& child : expr.GetChildren()) {
    cost += Cost(*child);
  }
  return cost;
}

idx_t ExpressionHeuristics::ExpressionCost(
  const BoundFunctionExpression& expr) {
  if (expr.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
    return BetweenExpressionCost(expr);
  }
  if (BoundComparisonExpression::IsComparison(expr)) {
    return ComparisonExpressionCost(expr);
  }
  if (BoundCastExpression::IsCast(expr)) {
    return CastExpressionCost(expr);
  }
  static const irs::containers::FlatHashMap<std::string_view, idx_t>
    function_costs = {{SubqueryValue::NAME, 0},
                      {"+", 5},
                      {"-", 5},
                      {"&", 5},
                      {"xor", 5},
                      {">>", 5},
                      {"<<", 5},
                      {"@", 5},
                      {"*", 10},
                      {"%", 10},
                      {"/", 15},
                      {"//", 15},
                      {"date_part", 20},
                      {"year", 20},
                      {"round", 100},
                      {"~~", 200},
                      {"!~~", 200},
                      {"regexp_matches", 200},
                      {"||", 200}};

  idx_t cost_children = 0;
  for (auto& child : expr.GetChildren()) {
    cost_children += Cost(*child);
  }
  if (expr.Function().HasBindLambdaCallback() && expr.BindInfo()) {
    if (auto lambda = downCast<LambdaFunctionData>(*expr.BindInfo())
                        .GetLambdaExpression()) {
      cost_children += Cost(*lambda);
    }
  }

  auto cost_function = function_costs.find(expr.Function().GetPrimaryName());
  if (cost_function != function_costs.end()) {
    return cost_children + cost_function->second;
  } else {
    return cost_children + 1000;
  }
}

idx_t ExpressionHeuristics::ExpressionCost(const BoundOperatorExpression& expr,
                                           ExpressionType expr_type) {
  idx_t sum = 0;
  for (auto& child : expr.GetChildren()) {
    sum += Cost(*child);
  }

  // OPERATOR_IS_NULL, OPERATOR_IS_NOT_NULL
  if (expr_type == ExpressionType::OPERATOR_IS_NULL ||
      expr_type == ExpressionType::OPERATOR_IS_NOT_NULL) {
    return sum + 5;
  } else if (expr_type == ExpressionType::COMPARE_IN ||
             expr_type == ExpressionType::COMPARE_NOT_IN) {
    // COMPARE_IN, COMPARE_NOT_IN
    return sum + (expr.GetChildren().size() - 1) * 100;
  } else if (expr_type == ExpressionType::OPERATOR_NOT) {
    // OPERATOR_NOT
    return sum + 10;  // TODO: evaluate via measured runtimes
  } else {
    return sum + 1000;
  }
}

idx_t ExpressionHeuristics::ExpressionCost(PhysicalType return_type,
                                           idx_t multiplier) {
  // TODO: adjust values according to benchmark results
  switch (return_type) {
    case PhysicalType::VARCHAR:
      return 5 * multiplier;
    case PhysicalType::FLOAT:
    case PhysicalType::DOUBLE:
      return 2 * multiplier;
    default:
      return 1 * multiplier;
  }
}

idx_t ExpressionHeuristics::Cost(const Expression& expr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_CASE: {
      auto& case_expr = downCast<BoundCaseExpression>(expr);
      return ExpressionCost(case_expr);
    }
    case ExpressionClass::BOUND_CONJUNCTION: {
      auto& conj_expr = downCast<BoundConjunctionExpression>(expr);
      return ExpressionCost(conj_expr);
    }
    case ExpressionClass::BOUND_FUNCTION: {
      auto& func_expr = downCast<BoundFunctionExpression>(expr);
      return ExpressionCost(func_expr);
    }
    case ExpressionClass::BOUND_OPERATOR: {
      auto& op_expr = downCast<BoundOperatorExpression>(expr);
      return ExpressionCost(op_expr, expr.GetExpressionType());
    }
    case ExpressionClass::BOUND_COLUMN_REF: {
      auto& col_expr = downCast<BoundColumnRefExpression>(expr);
      return ExpressionCost(col_expr.GetReturnType().InternalType(), 8);
    }
    case ExpressionClass::BOUND_CONSTANT: {
      auto& const_expr = downCast<BoundConstantExpression>(expr);
      return ExpressionCost(const_expr.GetReturnType().InternalType(), 1);
    }
    case ExpressionClass::BOUND_PARAMETER: {
      auto& const_expr = downCast<BoundParameterExpression>(expr);
      return ExpressionCost(const_expr.GetReturnType().InternalType(), 1);
    }
    case ExpressionClass::BOUND_REF: {
      auto& col_expr = downCast<BoundReferenceExpression>(expr);
      return ExpressionCost(col_expr.GetReturnType().InternalType(), 8);
    }
    default: {
      break;
    }
  }

  // return a very high value if nothing matches
  return 1000;
}

idx_t ExpressionHeuristics::Cost(const TableFilter& filter) {
  auto& expr_filter =
    ExpressionFilter::GetExpressionFilter(filter, "ExpressionHeuristics::Cost");
  auto& expr = *expr_filter.expr;
  if (ExpressionBarrier::Contains(expr)) {
    // a barrier filter is always evaluated last, so that it never runs on rows
    // another filter removes
    return std::numeric_limits<idx_t>::max();
  }
  if (expr.CanThrow()) {
    return NumericLimits<idx_t>::Maximum() - 1;
  }
  if (ExpressionFilter::ContainsInternalFunction(
        expr, DynamicFilterScalarFun::NAME)) {
    return 0;
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto& func = downCast<BoundFunctionExpression>(expr);
    if (func.Function().GetName() == OptionalFilterScalarFun::NAME) {
      return 0;
    }
    if (func.Function().GetName() == SelectivityOptionalFilterScalarFun::NAME &&
        func.BindInfo()) {
      auto optional_child = ExpressionFilter::GetOptionalFilterChild(func);
      return optional_child ? Cost(*optional_child) : 0;
    }
  }
  if (ExpressionFilter::IsOptionalExpression(expr)) {
    return 0;
  }
  return Cost(expr);
}

std::vector<idx_t> ExpressionHeuristics::GetInitialOrder(
  const TableFilterSet& table_filters) {
  struct FilterCost {
    idx_t index;
    idx_t cost;

    bool operator==(const FilterCost& p) const { return cost == p.cost; }
    bool operator<(const FilterCost& p) const { return cost < p.cost; }
  };
  std::vector<FilterCost> filter_costs;
  idx_t filter_index = 0;
  for (auto& entry : table_filters) {
    FilterCost cost;
    cost.index = filter_index;
    cost.cost = Cost(entry.Filter());
    filter_costs.push_back(cost);
    filter_index++;
  }
  // sort by cost and put back in place
  sort(filter_costs.begin(), filter_costs.end());
  std::vector<idx_t> initial_permutation;
  for (const auto& filter_cost : filter_costs) {
    initial_permutation.push_back(filter_cost.index);
  }
  return initial_permutation;
}

}  // namespace duckdb
