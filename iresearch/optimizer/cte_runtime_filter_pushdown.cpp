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

#include <absl/algorithm/container.h>
#include <absl/container/btree_map.h>

#include "iresearch/execution/operator/join/physical_comparison_join.hpp"
#include "iresearch/optimizer/join_filter_pushdown_optimizer.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool ContainsRecursiveCTE(const LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
    return true;
  }
  for (auto& child : op.children) {
    if (ContainsRecursiveCTE(*child)) {
      return true;
    }
  }
  return false;
}

void JoinFilterPushdownOptimizer::Optimize(LogicalOperator& op) {
  if (!ContainsRecursiveCTE(op)) {
    CollectCTEFilters(op);
  }
  VisitOperator(op);
}

void JoinFilterPushdownOptimizer::CollectCTEFilters(LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
    CollectCTEFilters(*op.children[1]);
    GenerateCTEFilters(downCast<LogicalMaterializedCTE>(op));
    CollectCTEFilters(*op.children[0]);
    return;
  }
  for (auto& child : op.children) {
    CollectCTEFilters(*child);
  }
}

static void CollectCTEConsumers(
  LogicalOperator& op, TableIndex cte_index,
  std::vector<std::reference_wrapper<LogicalCTERef>>& references,
  std::vector<std::reference_wrapper<LogicalComparisonJoin>>& joins) {
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    auto& ref = downCast<LogicalCTERef>(op);
    if (ref.cte_index == cte_index) {
      references.push_back(ref);
    }
  } else if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    joins.push_back(downCast<LogicalComparisonJoin>(op));
  }
  for (auto& child : op.children) {
    CollectCTEConsumers(*child, cte_index, references, joins);
  }
}

struct CTEFilterContribution {
  LogicalComparisonJoin& join;
  idx_t consumer_idx;
  JoinFilterPushdownColumn column;
};

void JoinFilterPushdownOptimizer::GenerateCTEFilters(
  LogicalMaterializedCTE& cte) {
  std::vector<std::reference_wrapper<LogicalCTERef>> references;
  std::vector<std::reference_wrapper<LogicalComparisonJoin>> joins;
  CollectCTEConsumers(*cte.children[1], cte.table_index, references, joins);
  if (references.size() < 2 || joins.empty()) {
    return;
  }
  cte.children[0]->ResolveOperatorTypes();
  auto bindings = cte.children[0]->GetColumnBindings();
  irs::containers::FlatHashMap<TableIndex, idx_t> consumer_indexes;
  for (auto& ref : references) {
    auto& consumer = ref.get();
    if (consumer.is_recurring || consumer.correlated_columns != 0 ||
        consumer.chunk_types != cte.children[0]->types ||
        !consumer_indexes.emplace(consumer.table_index, consumer_indexes.size())
           .second) {
      return;
    }
  }

  reference_map_t<
    LogicalGet,
    absl::btree_map<ProjectionIndex, std::vector<CTEFilterContribution>>>
    contributions;
  for (auto& join_ref : joins) {
    auto& join = join_ref.get();
    if (!CanGenerateJoinFilters(join)) {
      continue;
    }
    PhysicalComparisonJoin::ReorderConditions(join.conditions);
    std::vector<JoinFilterPushdownColumn> columns;
    for (idx_t i = 0; i < join.conditions.size(); i++) {
      auto& condition = join.conditions[i];
      JoinFilterPushdownColumn column;
      if (!condition.IsComparison() ||
          condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
          !JoinFilterPushdownUtil::PushdownJoinFilterExpression(
            condition.GetLHS(), column)) {
        continue;
      }
      column.join_filter_idx = i;
      columns.push_back(std::move(column));
    }
    reference_map_t<LogicalCTERef, std::vector<JoinFilterPushdownColumn>>
      targets;
    GetCTEFilterTargets(*join.children[0], columns, targets);
    for (auto& target : targets) {
      auto& ref = target.first.get();
      auto consumer = consumer_indexes.find(ref.table_index);
      if (ref.cte_index != cte.table_index ||
          consumer == consumer_indexes.end()) {
        continue;
      }
      for (auto& column : target.second) {
        column.probe_column_index =
          bindings.at(column.probe_column_index.column_index.GetIndex());
      }
      for (auto& scan :
           GetPushdownFilterTargets(*cte.children[0], target.second)) {
        auto& scan_contributions = contributions[scan.get];
        for (auto& column : scan.columns) {
          const auto index = column.probe_column_index.column_index;
          scan_contributions[index].emplace_back(join, consumer->second,
                                                 std::move(column));
        }
      }
    }
  }
  for (auto& scan : contributions) {
    auto& get = scan.first.get();
    for (auto& entry : scan.second) {
      std::vector<bool> covered(references.size(), false);
      for (auto& contribution : entry.second) {
        covered[contribution.consumer_idx] = true;
      }
      if (absl::c_linear_search(covered, false)) {
        continue;
      }
      if (!get.dynamic_filters) {
        get.dynamic_filters = std::make_shared<DynamicTableFilterSet>();
      }
      auto alternatives =
        get.dynamic_filters->AddDisjunction(entry.first, references.size());
      for (auto& contribution : entry.second) {
        JoinFilterPushdownFilter filter;
        filter.dynamic_filters = alternatives[contribution.consumer_idx];
        filter.columns.push_back(std::move(contribution.column));
        filter.estimated_scan_cardinality =
          get.has_estimated_cardinality ? get.estimated_cardinality : 0;
        cte_filters[contribution.join].push_back(std::move(filter));
      }
    }
  }
}

}  // namespace duckdb
