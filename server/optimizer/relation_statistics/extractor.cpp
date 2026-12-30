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

#include "server/optimizer/relation_statistics/extractor.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/optimizer/relation_statistics/helper.hpp"
#include "server/planner/operator/cteref.hpp"

namespace duckdb {

RelationStatsExtractor::RelationStatsExtractor(ClientContext& context)
  : context(context) {}

RelationStatsExtractor::RelationStatsExtractor(
  ClientContext& context, relation_stats_cte_callback_t cte_callback)
  : context(context), cte_callback(std::move(cte_callback)) {}

optional_ptr<const RelationStats> RelationStatsExtractor::Extract(
  LogicalOperator& op) {
  StackDepth::Check();
  const auto [entry, is_new] = known.try_emplace(op);
  auto& stats = entry->second;
  if (is_new) {
    auto result = ExtractInternal(op);
    if (result && result->stats_initialized &&
        result->MatchesBindings(op.GetColumnBindings())) {
      result->Verify(op.GetColumnBindings());
      stats = std::move(*result);
    }
  }
  if (!stats.stats_initialized) {
    return nullptr;
  }
  return stats;
}

std::optional<RelationStats> RelationStatsExtractor::ExtractInternal(
  LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    return ExtractCTERef(downCast<LogicalCTERef>(op));
  }
  if (op.type == LogicalOperatorType::LOGICAL_EXPLAIN) {
    return RelationStatisticsHelper::ExtractExplainStats(op);
  }

  std::vector<std::reference_wrapper<const RelationStats>> child_stats;
  child_stats.reserve(op.children.size());
  for (auto& child : op.children) {
    auto stats = Extract(*child);
    if (!stats) {
      return {};
    }
    child_stats.push_back(*stats);
  }
  return RelationStatisticsHelper::ExtractOperatorStats(op, context,
                                                        child_stats);
}

std::optional<RelationStats> RelationStatsExtractor::ExtractCTERef(
  LogicalCTERef& cte_ref) {
  if (cte_ref.is_recurring || !cte_callback) {
    return {};
  }
  auto definition = cte_callback(cte_ref.cte_index);
  if (!definition) {
    return {};
  }
  auto definition_stats = Extract(*definition);
  if (!definition_stats) {
    return {};
  }
  return RelationStatisticsHelper::RebindOutputStats(*definition_stats,
                                                     cte_ref);
}

}  // namespace duckdb
