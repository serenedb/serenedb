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

#include "server/planner/expression/window.hpp"

#include <absl/algorithm/container.h>

#include <span>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/operator/window.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

namespace {

bool CanPushdownFilter(
  std::span<const column_binding_set_t> window_exprs_partition_bindings,
  const Expression& filter) {
  return !ExpressionIterator::AnyExpression<BoundColumnRefExpression>(
    filter, [&](const BoundColumnRefExpression& colref) {
      return absl::c_any_of(
        window_exprs_partition_bindings,
        [&](const column_binding_set_t& partition_bindings) {
          return !partition_bindings.contains(colref.Binding());
        });
    });
}

std::unique_ptr<Expression> MakeUnary(ExpressionType type,
                                      const LogicalType& return_type,
                                      std::unique_ptr<Expression> child) {
  auto result = std::make_unique<BoundOperatorExpression>(type, return_type);
  result->GetChildrenMutable().push_back(std::move(child));
  return result;
}

std::unique_ptr<Filter> CreateAuxiliaryFilter(ClientContext& context,
                                              const Expression& partition,
                                              const Filter& filter) {
  // Must be comparison
  if (!BoundComparisonExpression::IsComparison(*filter.filter)) {
    return nullptr;
  }

  // Must compare an expression to a constant
  auto& func = downCast<BoundFunctionExpression>(*filter.filter);
  auto& children = func.GetChildren();
  idx_t const_idx = 0;
  for (; const_idx < children.size(); ++const_idx) {
    if (children[const_idx]->IsFoldable()) {
      break;
    }
  }
  if (const_idx >= children.size()) {
    return nullptr;
  }

  // Every partitioning must have a child equal to the free side of the
  // comparison
  const auto& expr = *children[1 - const_idx];
  const auto& partition_func = downCast<BoundFunctionExpression>(partition);
  if (!expr.Equals(*partition_func.GetChildren()[0])) {
    return nullptr;
  }

  // It must preserve ordering
  const auto arg_props = partition_func.Function().GetArgProperties(0);
  if (!IsMonotonicIncreasing(arg_props.monotonicity)) {
    return nullptr;
  }

  // Orient the comparison so the constant is on the rhs
  auto aux_type = filter.filter->GetExpressionType();
  if (!const_idx) {
    aux_type = FlipComparisonExpression(aux_type);
  }

  switch (aux_type) {
    case ExpressionType::COMPARE_NOTEQUAL:
    case ExpressionType::COMPARE_DISTINCT_FROM:
    case ExpressionType::COMPARE_EQUAL:
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      // (In)equality is only preserved with strictness
      if (!IsStrict(arg_props.monotonicity)) {
        return nullptr;
      }
      break;
    case ExpressionType::COMPARE_LESSTHAN:
      // Lack of strictness means we have to use a non-strict comparison
      if (!IsStrict(arg_props.monotonicity)) {
        aux_type = ExpressionType::COMPARE_LESSTHANOREQUALTO;
      }
      [[fallthrough]];
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      break;
    case ExpressionType::COMPARE_GREATERTHAN:
      // Lack of strictness means we have to use a non-strict comparison
      if (!IsStrict(arg_props.monotonicity)) {
        aux_type = ExpressionType::COMPARE_GREATERTHANOREQUALTO;
      }
      [[fallthrough]];
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      break;
    default:
      return nullptr;
  }

  // Generate an auxiliary filter b 𝜃 c => e(b) 𝜃' e(c), which keeps the rows
  // without an e(b)
  auto e_b = partition_func.Copy();
  auto c_b = partition_func.Copy();
  downCast<BoundFunctionExpression>(*c_b).GetChildrenMutable()[0] =
    children[const_idx]->Copy();
  Value bound;
  if (!ExpressionExecutor::TryEvaluateFoldable(context, *c_b, bound) ||
      bound.IsNull()) {
    return nullptr;
  }
  if (e_b->CanThrow()) {
    const auto type = e_b->GetReturnType();
    e_b = MakeUnary(ExpressionType::OPERATOR_TRY, type, std::move(e_b));
  }
  std::unique_ptr<Expression> without_value;
  if (aux_type != ExpressionType::COMPARE_DISTINCT_FROM) {
    without_value = MakeUnary(ExpressionType::OPERATOR_IS_NULL,
                              LogicalType::BOOLEAN, e_b->Copy());
  }
  auto aux_expr = BoundComparisonExpression::Create(
    aux_type, std::move(e_b),
    std::make_unique<BoundConstantExpression>(std::move(bound)));
  if (without_value) {
    aux_expr = std::make_unique<BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_OR, std::move(aux_expr),
      std::move(without_value));
  }
  auto aux_filter = std::make_unique<Filter>(std::move(aux_expr));
  aux_filter->ExtractBindings();
  aux_filter->ExtractBarrier();

  return aux_filter;
}

}  // namespace

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownWindow(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_WINDOW);
  auto& window = downCast<LogicalWindow>(*op);
  FilterPushdown pushdown(optimizer, options);

  // 1. Loop through the expressions, find the window expressions and
  // investigate the partitions if a filter applies to a partition in each
  // window expression then you can push the filter into the children.
  std::vector<column_binding_set_t> window_exprs_partition_bindings;
  struct PartitionFunction {
    std::reference_wrapper<const Expression> function;
    idx_t window_count;
  };
  std::vector<PartitionFunction> window_partition_funcs;
  expression_map_t<idx_t> function_positions;
  for (auto& expr : window.expressions) {
    if (expr->GetExpressionClass() != ExpressionClass::BOUND_WINDOW) {
      continue;
    }
    auto& window_expr = downCast<BoundWindowExpression>(*expr);
    auto& partitions = window_expr.Partitions();
    if (partitions.empty()) {
      // If any window expression does not have partitions, we cannot push any
      // filters. all window expressions need to be partitioned by the same
      // column in order to push down the window.
      return FinishPushdown(std::move(op));
    }
    column_binding_set_t partition_bindings;
    // 2. Get the binding information of the partitions of the window expression
    for (auto& partition_expr : partitions) {
      switch (partition_expr->GetExpressionType()) {
        // TODO: Add expressions for function expressions like FLOOR, CEIL etc.
        case ExpressionType::BOUND_COLUMN_REF: {
          auto& partition_col =
            downCast<BoundColumnRefExpression>(*partition_expr);
          partition_bindings.insert(partition_col.Binding());
          break;
        }
        case ExpressionType::BOUND_FUNCTION:
          // Partition expressions of the form e(b) filtered by b 𝜃 c
          // can push down a weaker copy of the filter e(b) 𝜃' e(c)
          // as long as e is order preserving.
          if (partition_expr->IsConsistent()) {
            auto& partition_func =
              downCast<BoundFunctionExpression>(*partition_expr);
            auto& children = partition_func.GetChildren();
            if (children.size() == 1) {
              const auto [position, is_new] = function_positions.try_emplace(
                ExpressionKey(partition_func), window_partition_funcs.size());
              if (is_new) {
                window_partition_funcs.push_back({partition_func, 0});
              }
              auto& window_count =
                window_partition_funcs[position->second].window_count;
              if (window_count == window_exprs_partition_bindings.size()) {
                window_count++;
              }
            }
          }
          break;
        default:
          break;
      }
    }
    window_exprs_partition_bindings.push_back(std::move(partition_bindings));
  }

  if (window_exprs_partition_bindings.empty()) {
    return FinishPushdown(std::move(op));
  }

  std::vector<std::unique_ptr<Filter>> leftover_filters;
  for (idx_t i = 0; i < filters.size(); i++) {
    // If a filter is on a partition in every window expression it can be pushed
    // down.
    if (CanPushdownFilter(window_exprs_partition_bindings,
                          *filters.at(i)->filter) &&
        !filters.at(i)->filter->IsVolatile()) {
      pushdown.filters.push_back(std::move(filters.at(i)));
      continue;
    }

    // Now look for filters of the form b 𝜃 c, 𝜃 𝜖 { < <= = >= > IDF INDF}, b 𝜖
    // P If the partition expression e(b) is order-preserving, we can inject
    // (not push down!) a predicate of the form e(b) 𝜃' e(c)
    for (const auto& [function, window_count] : window_partition_funcs) {
      // Skip partition functions that are not in all window functions
      if (window_count != window_exprs_partition_bindings.size()) {
        continue;
      }
      auto aux_filter =
        CreateAuxiliaryFilter(optimizer.context, function, *filters.at(i));
      if (aux_filter) {
        pushdown.filters.push_back(std::move(aux_filter));
      }
    }
    leftover_filters.push_back(std::move(filters.at(i)));
  }

  op->children[0] = pushdown.Rewrite(std::move(op->children[0]));
  filters = std::move(leftover_filters);
  return PushFinalFilters(std::move(op));
}

}  // namespace duckdb
