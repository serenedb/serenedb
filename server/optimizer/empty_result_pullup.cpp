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

#include "server/optimizer/empty_result_pullup.hpp"

#include <absl/algorithm/container.h>

#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/any_join.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/type.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> EmptyResultPullup::PullUpEmptyJoinChildren(
  std::unique_ptr<LogicalOperator> op) {
  JoinType join_type = JoinType::INVALID;
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
           op->type == LogicalOperatorType::LOGICAL_ANY_JOIN ||
           op->type == LogicalOperatorType::LOGICAL_ASOF_JOIN ||
           op->type == LogicalOperatorType::LOGICAL_EXCEPT);
  switch (op->type) {
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
      join_type = downCast<LogicalComparisonJoin>(*op).join_type;
      break;
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
      join_type = downCast<LogicalAnyJoin>(*op).join_type;
      break;
    case LogicalOperatorType::LOGICAL_EXCEPT:
      join_type = JoinType::ANTI;
      break;
    default:
      break;
  }

  switch (join_type) {
    case JoinType::SEMI:
    case JoinType::RIGHT_SEMI:
    case JoinType::INNER: {
      for (auto& child : op->children) {
        if (child->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
          op = std::make_unique<LogicalEmptyResult>(std::move(op));
          break;
        }
      }
      break;
    }
    // For ANTI joins, if the side that only filters is empty, the whole join
    // collapses to the other child
    case JoinType::RIGHT_ANTI:
    case JoinType::ANTI: {
      const idx_t kept = join_type == JoinType::ANTI ? 0 : 1;
      if (op->children[1 - kept]->type ==
            LogicalOperatorType::LOGICAL_EMPTY_RESULT &&
          op->type != LogicalOperatorType::LOGICAL_EXCEPT) {
        const auto columns = op->GetColumnBindings();
        op =
          LogicalFilter::SelectColumns(std::move(op->children[kept]), columns);
        break;
      }
      if (op->children[kept]->type ==
          LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
        op = std::make_unique<LogicalEmptyResult>(std::move(op));
      }
      break;
    }
    case JoinType::MARK:
    case JoinType::SINGLE:
    case JoinType::LEFT:
    case JoinType::RIGHT: {
      if (op->children[join_type == JoinType::RIGHT]->type ==
          LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
        op = std::make_unique<LogicalEmptyResult>(std::move(op));
      }
      break;
    }
    default:
      break;
  }
  return op;
}

std::unique_ptr<LogicalOperator> EmptyResultPullup::Optimize(
  std::unique_ptr<LogicalOperator> op, std::span<const ColumnBinding> bounds) {
  std::vector<ColumnBinding> inputs;
  if (op->type == LogicalOperatorType::LOGICAL_LIMIT) {
    EnumerateExpressions(*op, [&](std::unique_ptr<Expression>* expr) {
      CollectColumns(**expr, inputs);
    });
  } else if (!bounds.empty() &&
             (op->type == LogicalOperatorType::LOGICAL_PROJECTION ||
              op->type ==
                LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY)) {
    const auto table = op->type == LogicalOperatorType::LOGICAL_PROJECTION
                         ? downCast<LogicalProjection>(*op).table_index
                         : downCast<LogicalAggregate>(*op).aggregate_index;
    for (const auto& bound : bounds) {
      if (bound.table_index == table) {
        CollectColumns(*op->expressions[bound.column_index], inputs);
      }
    }
  }
  if (!inputs.empty()) {
    bounds = inputs;
  }
  for (idx_t i = 0; i < op->children.size(); i++) {
    op->children[i] = Optimize(std::move(op->children[i]), bounds);
    if (i == 0 && op->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
        op->children[0]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
      empty_ctes.insert(downCast<LogicalMaterializedCTE>(*op).table_index);
    }
  }
  switch (op->type) {
    case LogicalOperatorType::LOGICAL_CTE_REF:
      if (empty_ctes.contains(downCast<LogicalCTERef>(*op).cte_index)) {
        op = std::make_unique<LogicalEmptyResult>(std::move(op));
      }
      return op;
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_TOP_N:
    case LogicalOperatorType::LOGICAL_UNNEST:
    case LogicalOperatorType::LOGICAL_WINDOW:
    case LogicalOperatorType::LOGICAL_GET:
    case LogicalOperatorType::LOGICAL_INTERSECT:
    case LogicalOperatorType::LOGICAL_PIVOT:
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
      for (idx_t i = 0; i < op->children.size(); ++i) {
        if (op->children[i]->type ==
            LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
          if (op->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT &&
              !bounds.empty()) {
            auto& other = *op->children[1 - i];
            if (absl::c_any_of(other.GetColumnBindings(),
                               [&](const auto& column) {
                                 return absl::c_linear_search(bounds, column);
                               }) &&
                other.HasVolatileExpressions()) {
              return op;
            }
          }
          op = std::make_unique<LogicalEmptyResult>(std::move(op));
          break;
        }
      }
      return op;
    }
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      auto& aggregate = downCast<LogicalAggregate>(*op);
      if (op->children[0]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT &&
          !aggregate.groups.empty() &&
          absl::c_none_of(aggregate.grouping_sets, &GroupingSet::empty)) {
        op = std::make_unique<LogicalEmptyResult>(std::move(op));
      }
      return op;
    }
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE: {
      D_ASSERT(op->children.size() == 2);
      if (op->children[1]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
        if (op->children[0]->HasSideEffects()) {
          return op;
        }
        op = std::make_unique<LogicalEmptyResult>(std::move(op));
        break;
      }
      return op;
    }
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      op = PullUpEmptyJoinChildren(std::move(op));
      break;
    }
    default:
      break;
  }
  return op;
}

}  // namespace duckdb
