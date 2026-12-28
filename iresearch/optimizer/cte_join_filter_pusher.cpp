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

#include "iresearch/optimizer/cte_join_filter_pusher.hpp"

#include <absl/strings/str_cat.h>

#include <cmath>

#include "iresearch/optimizer/cte_join_filter_collector.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/optimizer/relation_statistics/relation_statistics_extractor.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

CTEJoinFilterPusher::CTEJoinFilterPusher(Optimizer& optimizer)
  : optimizer(optimizer) {}

bool CTEJoinFilterPusher::HasValidDependency(const MaterializedCTEInfo& info) {
  auto& cte = downCast<LogicalMaterializedCTE>(info.materialized_cte);
  return cte.filter_dependency &&
         cte.filter_dependency->MatchesConsumers(info.references);
}

void CTEJoinFilterPusher::FindCandidates(LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
    auto& cte = downCast<LogicalMaterializedCTE>(op);
    auto info = std::make_unique<MaterializedCTEInfo>(op);
    auto& cte_info = *info;
    cte_info.position = cte_count++;
    if (cte_info_map.try_emplace(cte.table_index, &cte_info).second) {
      ctes.push_back(std::move(info));
    }
    FindCandidates(*op.children[0]);
    cte_info.body_begin = cte_count;
    FindCandidates(*op.children[1]);
    cte_info.body_end = cte_count;
    return;
  }
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    auto& ref = downCast<LogicalCTERef>(op);
    auto entry = cte_info_map.find(ref.cte_index);
    if (entry != cte_info_map.end()) {
      entry->second->references.push_back(ref);
    }
    return;
  }
  for (auto& child : op.children) {
    FindCandidates(*child);
  }
}

void CTEJoinFilterPusher::Optimize(LogicalOperator& op) {
  // Bound the extra scan/hash-build cost and require a substantial reduction in
  // retained keys.
  static constexpr double MAX_SOURCE_RATIO = 0.25;
  static constexpr double MAX_KEY_RATIO = 0.5;
  irs::containers::FlatHashMap<TableIndex, TableIndex> join_targets;
  ctes.clear();
  cte_info_map.clear();
  cte_count = 0;
  FindCandidates(op);
  for (auto& info : ctes) {
    if (HasValidDependency(*info)) {
      auto& cte = downCast<LogicalMaterializedCTE>(info->materialized_cte);
      join_targets.emplace(cte.table_index, cte.filter_dependency->row_scan);
    }
  }
  if (join_targets.empty()) {
    return;
  }
  auto join_filters = CTEJoinFilterCollector::Collect(op, join_targets);
  if (join_filters.empty()) {
    return;
  }

  irs::containers::FlatHashMap<TableIndex, RelationStats> restricted_stats;
  for (auto& target_info : ctes) {
    auto& info = *target_info;
    if (!HasValidDependency(info)) {
      continue;
    }
    auto& cte = downCast<LogicalMaterializedCTE>(info.materialized_cte);
    const auto target = cte.table_index;
    RelationStatsExtractor extractor(
      optimizer.context,
      [&](TableIndex index) -> optional_ptr<LogicalOperator> {
        auto entry = cte_info_map.find(index);
        return entry == cte_info_map.end()
                 ? nullptr
                 : entry->second->materialized_cte.children[0].get();
      });
    auto target_stats = extractor.Extract(*cte.children[0]);
    if (!target_stats || target_stats->cardinality == 0) {
      continue;
    }
    optional_ptr<CTEJoinFilter> best;
    double best_fraction = 1;
    idx_t best_source_count = 0;
    for (auto& filter : join_filters) {
      if (filter.target != target ||
          filter.target_scan != cte.filter_dependency->row_scan) {
        continue;
      }
      auto source_entry = cte_info_map.find(filter.source);
      if (source_entry == cte_info_map.end()) {
        continue;
      }
      auto& source_info = *source_entry->second;
      if (info.position < source_info.body_begin ||
          info.position >= source_info.body_end) {
        continue;
      }
      auto& source_cte = source_info.materialized_cte;
      auto cached = restricted_stats.find(filter.source);
      optional_ptr<const RelationStats> source_stats =
        cached == restricted_stats.end()
          ? extractor.Extract(*source_cte.children[0])
          : &cached->second;
      // An extra scan and hash build should be small relative to the input
      // being restricted.
      if (!source_stats ||
          static_cast<double>(source_stats->cardinality) >
            static_cast<double>(target_stats->cardinality) * MAX_SOURCE_RATIO) {
        continue;
      }
      double fraction = 1;
      bool valid_columns = true;
      for (idx_t i = 0; i < filter.comparisons.size(); i++) {
        auto source_col = filter.source_columns[i].GetIndex();
        auto target_col = filter.target_columns[i].GetIndex();
        if (source_col >= source_stats->columns.size() ||
            target_col >= target_stats->columns.size()) {
          valid_columns = false;
          break;
        }
        auto& source_distinct =
          source_stats->columns[source_col].distinct_count;
        auto& target_distinct =
          target_stats->columns[target_col].distinct_count;
        if (target_distinct.source == DistinctCountSource::CARDINALITY ||
            target_distinct.distinct_count == 0) {
          continue;
        }
        auto source_count =
          std::min(source_distinct.distinct_count, source_stats->cardinality);
        auto target_count =
          std::min(target_distinct.distinct_count, target_stats->cardinality);
        fraction = std::min(
          static_cast<double>(source_count) / static_cast<double>(target_count),
          fraction);
      }
      if (valid_columns && fraction <= MAX_KEY_RATIO &&
          (!best || fraction < best_fraction ||
           (fraction == best_fraction &&
            source_stats->cardinality < best_source_count))) {
        best = filter;
        best_fraction = fraction;
        best_source_count = source_stats->cardinality;
      }
    }
    if (!best) {
      continue;
    }
    auto& source_cte = cte_info_map[best->source]->materialized_cte;
    source_cte.children[0]->ResolveOperatorTypes();
    auto& source_types = source_cte.children[0]->types;
    std::vector<Identifier> names;
    names.reserve(source_types.size());
    for (idx_t i = 0; i < source_types.size(); i++) {
      names.emplace_back(absl::StrCat("key_", i));
    }
    auto source_ref = std::make_unique<LogicalCTERef>(
      optimizer.binder.GenerateTableIndex(), best->source, source_types,
      std::move(names));
    auto source_bindings = source_ref->GetColumnBindings();
    auto target_bindings = cte.children[0]->GetColumnBindings();
    cte.children[0]->ResolveOperatorTypes();
    auto join = std::make_unique<LogicalComparisonJoin>(JoinType::SEMI);
    for (idx_t i = 0; i < best->comparisons.size(); i++) {
      auto source_col = best->source_columns[i].GetIndex();
      auto target_col = best->target_columns[i].GetIndex();
      join->conditions.emplace_back(
        std::make_unique<BoundColumnRefExpression>(
          cte.children[0]->types[target_col], target_bindings[target_col]),
        std::make_unique<BoundColumnRefExpression>(source_types[source_col],
                                                   source_bindings[source_col]),
        best->comparisons[i]);
    }
    auto stats = *target_stats;
    stats.cardinality = LossyNumericCast<idx_t>(
      std::ceil(static_cast<double>(stats.cardinality) * best_fraction));
    for (auto& column : stats.columns) {
      column.distinct_count.distinct_count =
        std::min(column.distinct_count.distinct_count, stats.cardinality);
    }
    restricted_stats.emplace(target, std::move(stats));
    cte_info_map[best->source]->references.push_back(*source_ref);
    join->children.push_back(std::move(cte.children[0]));
    join->children.push_back(std::move(source_ref));
    cte.children[0] = std::move(join);
#ifdef D_ASSERT_IS_ENABLED
    if (DUCKDB_DEBUG_VERIFY_ENABLED()) {
      CTEJoinFilterPusher fresh(optimizer);
      fresh.FindCandidates(op);
      D_ASSERT(fresh.cte_info_map.size() == cte_info_map.size());
      for (auto& fresh_entry : fresh.cte_info_map) {
        auto current = cte_info_map.find(fresh_entry.first);
        D_ASSERT(current != cte_info_map.end());
        auto& fresh_info = *fresh_entry.second;
        auto& current_info = *current->second;
        D_ASSERT(&fresh_info.materialized_cte ==
                 &current_info.materialized_cte);
        D_ASSERT(fresh_info.position == current_info.position &&
                 fresh_info.body_begin == current_info.body_begin &&
                 fresh_info.body_end == current_info.body_end);
        reference_set_t<LogicalCTERef> current_references(
          current_info.references.begin(), current_info.references.end());
        D_ASSERT(current_references.size() == fresh_info.references.size());
        for (auto& ref : fresh_info.references) {
          D_ASSERT(current_references.find(ref) != current_references.end());
        }
      }
    }
#endif
  }
  return;
}

}  // namespace duckdb
