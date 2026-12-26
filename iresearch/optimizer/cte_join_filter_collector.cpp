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

#include "iresearch/optimizer/cte_join_filter_collector.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/expression_barrier.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_distinct.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

CTEJoinFilterCollector::CTEJoinFilterCollector(
  const irs::containers::FlatHashMap<TableIndex, TableIndex>& targets)
  : join_targets(targets) {}

std::vector<CTEJoinFilter> CTEJoinFilterCollector::Collect(
  LogicalOperator& op,
  const irs::containers::FlatHashMap<TableIndex, TableIndex>& targets) {
  CTEJoinFilterCollector collector(targets);
  collector.VisitOperator(op);
  return std::move(collector.join_filters);
}

static bool CanPassCTEJoinFilter(LogicalOperator& op) {
  bool safe = true;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](std::unique_ptr<Expression>* expr) {
      safe &= !(*expr)->IsVolatile() && !(*expr)->CanThrow() &&
              !(*expr)->RequiresOrderedExecution() &&
              !ExpressionBarrier::Contains(**expr);
    });
  return safe;
}

static bool ContainsCTEJoinKeys(LogicalOperator& op,
                                const std::vector<ColumnBinding>& keys) {
  auto bindings = op.GetColumnBindings();
  for (auto& key : keys) {
    if (!absl::c_linear_search(bindings, key)) {
      return false;
    }
  }
  return true;
}

static bool MapCTEJoinProjection(LogicalProjection& projection,
                                 std::vector<ColumnBinding>& keys) {
  for (auto& key : keys) {
    if (key.table_index != projection.table_index) {
      return false;
    }
    auto& expr = projection.GetExpression(key);
    if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
      return false;
    }
    key = downCast<BoundColumnRefExpression>(expr).Binding();
  }
  return true;
}

static optional_ptr<LogicalCTERef> FindCTEJoinSource(
  LogicalOperator& op, std::vector<ColumnBinding>& keys) {
  if (!ContainsCTEJoinKeys(op, keys)) {
    return nullptr;
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_CTE_REF: {
      auto& ref = downCast<LogicalCTERef>(op);
      return ref.is_recurring ? nullptr : &ref;
    }
    case LogicalOperatorType::LOGICAL_PROJECTION:
      if (!MapCTEJoinProjection(downCast<LogicalProjection>(op), keys)) {
        return nullptr;
      }
      break;
    case LogicalOperatorType::LOGICAL_FILTER:
      break;
    default:
      return nullptr;
  }
  return FindCTEJoinSource(*op.children[0], keys);
}

void CTEJoinFilterCollector::VisitOperator(LogicalOperator& op) {
  for (auto& child : op.children) {
    VisitOperator(*child);
  }
  if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
      downCast<LogicalComparisonJoin>(op).join_type != JoinType::INNER ||
      !CanPassCTEJoinFilter(op)) {
    return;
  }
  auto& join = downCast<LogicalComparisonJoin>(op);
  std::vector<ColumnBinding> left_keys, right_keys;
  std::vector<ExpressionType> comparisons;
  for (auto& condition : join.conditions) {
    if (!condition.IsComparison() ||
        (condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
         condition.GetComparisonType() !=
           ExpressionType::COMPARE_NOT_DISTINCT_FROM) ||
        condition.GetLHS().GetExpressionClass() !=
          ExpressionClass::BOUND_COLUMN_REF ||
        condition.GetRHS().GetExpressionClass() !=
          ExpressionClass::BOUND_COLUMN_REF) {
      continue;
    }
    left_keys.push_back(
      downCast<BoundColumnRefExpression>(condition.GetLHS()).Binding());
    right_keys.push_back(
      downCast<BoundColumnRefExpression>(condition.GetRHS()).Binding());
    comparisons.push_back(condition.GetComparisonType());
  }
  if (comparisons.empty()) {
    return;
  }
  for (idx_t side = 0; side < 2; side++) {
    auto source_keys = side == 0 ? left_keys : right_keys;
    auto source = FindCTEJoinSource(*op.children[side], source_keys);
    if (source) {
      PushFilter(*op.children[1 - side], *source, source_keys,
                 side == 0 ? right_keys : left_keys, comparisons);
    }
  }
}

void CTEJoinFilterCollector::PushFilter(
  LogicalOperator& op, const LogicalCTERef& source,
  const std::vector<ColumnBinding>& source_keys,
  std::vector<ColumnBinding> target_keys,
  const std::vector<ExpressionType>& comparisons) {
  if (!ContainsCTEJoinKeys(op, target_keys) || !CanPassCTEJoinFilter(op)) {
    return;
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_CTE_REF:
      AddFilter(source, downCast<LogicalCTERef>(op), source_keys, target_keys,
                comparisons);
      return;
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
      PushFilter(*op.children[1], source, source_keys, std::move(target_keys),
                 comparisons);
      return;
    case LogicalOperatorType::LOGICAL_PROJECTION:
      if (!MapCTEJoinProjection(downCast<LogicalProjection>(op), target_keys)) {
        return;
      }
      break;
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
      break;
    case LogicalOperatorType::LOGICAL_DISTINCT:
      if (downCast<LogicalDistinct>(op).distinct_type !=
          DistinctType::DISTINCT) {
        return;
      }
      break;
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      auto& aggregate = downCast<LogicalAggregate>(op);
      for (auto& key : target_keys) {
        if (key.table_index != aggregate.group_index) {
          return;
        }
        for (auto& grouping_set : aggregate.grouping_sets) {
          if (!grouping_set.count(key.column_index)) {
            return;
          }
        }
        auto& group = aggregate.GetGroupExpression(key.column_index);
        if (group.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
          return;
        }
        key = downCast<BoundColumnRefExpression>(group).Binding();
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_UNION: {
      auto bindings = op.GetColumnBindings();
      for (auto& child : op.children) {
        auto child_bindings = child->GetColumnBindings();
        auto child_keys = target_keys;
        for (auto& key : child_keys) {
          auto position = absl::c_find(bindings, key) - bindings.begin();
          key = child_bindings[position];
        }
        PushFilter(*child, source, source_keys, std::move(child_keys),
                   comparisons);
      }
      return;
    }
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      auto& join = downCast<LogicalComparisonJoin>(op);
      if (join.join_type != JoinType::INNER &&
          join.join_type != JoinType::LEFT &&
          join.join_type != JoinType::SEMI &&
          join.join_type != JoinType::ANTI &&
          join.join_type != JoinType::MARK) {
        return;
      }
      if (ContainsCTEJoinKeys(*op.children[0], target_keys)) {
        PushFilter(*op.children[0], source, source_keys, target_keys,
                   comparisons);
      }
      if (join.join_type == JoinType::INNER &&
          ContainsCTEJoinKeys(*op.children[1], target_keys)) {
        PushFilter(*op.children[1], source, source_keys, std::move(target_keys),
                   comparisons);
      }
      return;
    }
    default:
      return;
  }
  PushFilter(*op.children[0], source, source_keys, std::move(target_keys),
             comparisons);
}

void CTEJoinFilterCollector::AddFilter(
  const LogicalCTERef& source, const LogicalCTERef& target,
  const std::vector<ColumnBinding>& source_keys,
  const std::vector<ColumnBinding>& target_keys,
  const std::vector<ExpressionType>& comparisons) {
  D_ASSERT(!comparisons.empty() && source_keys.size() == comparisons.size() &&
           target_keys.size() == comparisons.size());
  auto target_entry = join_targets.find(target.cte_index);
  if (source.is_recurring || target.is_recurring ||
      source.cte_index == target.cte_index ||
      target_entry == join_targets.end() ||
      target_entry->second != target.table_index) {
    return;
  }
  CTEJoinFilter filter;
  filter.source = source.cte_index;
  filter.target = target.cte_index;
  filter.target_scan = target.table_index;
  filter.comparisons = comparisons;
  for (idx_t i = 0; i < comparisons.size(); i++) {
    D_ASSERT(source_keys[i].table_index == source.table_index);
    D_ASSERT(target_keys[i].table_index == target.table_index);
    filter.source_columns.push_back(source_keys[i].column_index);
    filter.target_columns.push_back(target_keys[i].column_index);
  }
  for (auto& existing : join_filters) {
    if (existing.source == filter.source && existing.target == filter.target &&
        existing.target_scan == filter.target_scan &&
        existing.source_columns == filter.source_columns &&
        existing.target_columns == filter.target_columns &&
        existing.comparisons == filter.comparisons) {
      return;
    }
  }
  join_filters.push_back(std::move(filter));
}

}  // namespace duckdb
