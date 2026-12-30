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

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/optimizer/join_order/query_graph_manager.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class JoinOrderOptimizer {
 public:
  explicit JoinOrderOptimizer(ClientContext& context);

 public:
  JoinOrderOptimizer CreateChildOptimizer();
  //! Perform join reordering inside a plan
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> plan,
    optional_ptr<RelationStats> stats = nullptr);
  //! Adds/gets materialized CTE stats
  bool AddMaterializedCTEStats(TableIndex index, RelationStats&& stats);
  void RemoveMaterializedCTEStats(TableIndex index) {
    cte_scopes->materialized_cte_stats.erase(index);
  }
  RelationStats GetMaterializedCTEStats(TableIndex index);

 private:
  struct CTEScopes {
    irs::containers::FlatHashMap<TableIndex, RelationStats>
      materialized_cte_stats;
    irs::containers::FlatHashSet<TableIndex> recursive_cte_indexes;
  };

  JoinOrderOptimizer(ClientContext& context,
                     std::shared_ptr<CTEScopes> cte_scopes_p)
    : context(context),
      cte_scopes(std::move(cte_scopes_p)),
      query_graph_manager(context),
      recursive_cte_indexes(cte_scopes->recursive_cte_indexes) {}

  ClientContext& context;
  std::shared_ptr<CTEScopes> cte_scopes;

  //! manages the query graph, relations, and edges between relations
  QueryGraphManager query_graph_manager;

  //! The set of filters extracted from the query graph
  std::vector<std::unique_ptr<Expression>> filters;
  //! The set of filter infos created from the extracted filters
  std::vector<std::unique_ptr<FilterInfo>> filter_infos;
  //! A map of all expressions a given expression has to be equivalent to. This
  //! is used to add "implied join edges". i.e. in the join A=B AND B=C, the
  //! equivalence set of {B} is {A, C}, thus we can add an implied join edge {A
  //! = C}
  expression_map_t<std::vector<FilterInfo*>> equivalence_sets;

 public:
  irs::containers::FlatHashSet<TableIndex>& recursive_cte_indexes;
  bool counts_duplicates = false;
};

}  // namespace duckdb
