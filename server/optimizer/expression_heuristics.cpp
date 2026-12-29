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

#include <ranges>

#include "iresearch/runtime/filter_reorder.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/lambda_functions.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/expression/barrier.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/list.hpp"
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

std::vector<ExpressionCosts> ReorderAlways(
  std::span<std::unique_ptr<Expression>> expressions) {
  std::vector<ExpressionCosts> expression_costs;
  expression_costs.reserve(expressions.size());
  for (auto& expr : expressions) {
    expression_costs.push_back({nullptr, ExpressionHeuristics::Cost(*expr)});
    expression_costs.back().expr = std::move(expr);
  }
  sort(expression_costs.begin(), expression_costs.end());
  return expression_costs;
}

std::vector<ExpressionCosts> ReorderSafe(
  std::span<std::unique_ptr<Expression>> expressions) {
  std::vector<ExpressionCosts> expression_costs;
  expression_costs.reserve(expressions.size());
  idx_t block = 0;
  for (auto& expr : expressions) {
    expression_costs.push_back({nullptr, ExpressionHeuristics::Cost(*expr)});
    expression_costs.back().expr = std::move(expr);
    if (expression_costs.back().expr->CanThrow()) {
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

std::vector<ExpressionCosts> ReorderFast(
  std::span<std::unique_ptr<Expression>> expressions) {
  std::vector<idx_t> costs(expressions.size());
  std::vector<idx_t> non_failing;
  std::vector<std::pair<idx_t, idx_t>> failing;
  idx_t max_cost = 0;
  for (idx_t i = 0; i < expressions.size(); i++) {
    costs[i] = ExpressionHeuristics::Cost(*expressions[i]);
    if (expressions[i]->CanThrow()) {
      failing.emplace_back(i, max_cost);
      max_cost = 0;
    } else {
      non_failing.push_back(i);
      max_cost = std::max(max_cost, costs[i]);
    }
  }
  sort(non_failing.begin(), non_failing.end(),
       [&](idx_t l, idx_t r) { return costs[l] < costs[r]; });

  std::vector<ExpressionCosts> expression_costs;
  expression_costs.reserve(expressions.size());
  auto emit = [&](idx_t i) {
    expression_costs.push_back({std::move(expressions[i]), costs[i]});
  };
  idx_t next = 0;
  for (auto& [idx, required_cost] : failing) {
    while (next < non_failing.size() &&
           (costs[non_failing[next]] <= required_cost ||
            costs[non_failing[next]] < costs[idx])) {
      emit(non_failing[next++]);
    }
    emit(idx);
  }
  while (next < non_failing.size()) {
    emit(non_failing[next++]);
  }
  return expression_costs;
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
      expression_costs = ReorderSafe(expressions);
      break;
    case FilterReorder::FAST:
      expression_costs = ReorderFast(expressions);
      break;
    case FilterReorder::ALWAYS:
      expression_costs = ReorderAlways(expressions);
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
                      {"~~*", 200},
                      {"!~~*", 200},
                      {"contains", 200},
                      {"prefix", 200},
                      {"suffix", 200},
                      {"regexp_matches", 2000},
                      {"regexp_full_match", 2000},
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

idx_t ExpressionHeuristics::Work(const Expression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto& func = downCast<BoundFunctionExpression>(expr);
    const auto& name = func.Function().GetName();
    if (name == DynamicFilterScalarFun::NAME) {
      const auto& column = *func.GetChildren().front();
      return Cost(column) + 5 +
             ExpressionCost(column.GetReturnType().InternalType(), 1);
    }
    if ((name == OptionalFilterScalarFun::NAME ||
         name == SelectivityOptionalFilterScalarFun::NAME) &&
        func.BindInfo()) {
      if (const auto child = ExpressionFilter::GetOptionalFilterChild(func)) {
        return Work(*child);
      }
    }
  }
  return Cost(expr);
}

std::optional<idx_t> ExpressionHeuristics::Price(const TableFilter& filter) {
  if (const auto cost = Cost(filter); cost != 0) {
    return Price(cost);
  }
  return Price(Work(*ExpressionFilter::GetExpressionFilter(
                       filter, "ExpressionHeuristics::Price")
                       .expr));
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
  for (idx_t i = 0; i < filter_costs.size(); i++) {
    initial_permutation.push_back(filter_costs[i].index);
  }
  return initial_permutation;
}

}  // namespace duckdb
