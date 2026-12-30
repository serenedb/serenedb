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

#pragma once

#include <functional>
#include <optional>

#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "server/optimizer/relation_statistics/relation_statistics.hpp"

namespace duckdb {

class ClientContext;
class LogicalCTERef;
class LogicalOperator;

using relation_stats_cte_callback_t =
  std::function<optional_ptr<LogicalOperator>(TableIndex)>;

class RelationStatsExtractor {
 public:
  explicit RelationStatsExtractor(ClientContext& context) : context(context) {}
  RelationStatsExtractor(ClientContext& context,
                         relation_stats_cte_callback_t cte_callback)
    : context(context), cte_callback(std::move(cte_callback)) {}

 public:
  optional_ptr<const RelationStats> Extract(LogicalOperator& op);

 private:
  std::optional<RelationStats> ExtractInternal(LogicalOperator& op);
  std::optional<RelationStats> ExtractCTERef(LogicalCTERef& cte_ref);

 private:
  ClientContext& context;
  relation_stats_cte_callback_t cte_callback;
  irs::containers::NodeHashMap<
    std::reference_wrapper<LogicalOperator>, RelationStats,
    ReferenceHashFunction<LogicalOperator>, ReferenceEquality<LogicalOperator>>
    cache;
  reference_set_t<LogicalOperator> active_operators;
  reference_set_t<LogicalOperator> failed_operators;
  idx_t extracted_operator_count = 0;
};

}  // namespace duckdb
