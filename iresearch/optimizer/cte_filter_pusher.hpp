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

#pragma once

#include <absl/container/btree_map.h>

#include "iresearch/common/common.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/table_index.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

class LogicalOperator;
class LogicalCTERef;
class Optimizer;

class CTEFilterPusher {
 public:
  explicit CTEFilterPusher(Optimizer& optimizer);
  //! Push consumer predicates and eligible join-key restrictions into
  //! materialized CTEs.
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);
  //! Discard planner guarantees before transformations that do not preserve
  //! consumer identity.
  static void ClearDependencies(LogicalOperator& op);

 private:
  struct CTEReference {
    optional_ptr<LogicalOperator> filter;
    std::reference_wrapper<LogicalCTERef> ref;
  };
  //! CTE info needed for creating OR filters that can be pushed down
  struct MaterializedCTEInfo {
    explicit MaterializedCTEInfo(LogicalOperator& materialized_cte);
    LogicalOperator& materialized_cte;
    absl::btree_multimap<idx_t, CTEReference> references;
    idx_t definition_begin = 0;
    idx_t definition_end = 0;
    bool has_filter_dependency;

    std::vector<std::reference_wrapper<LogicalOperator>> Filters();
    std::vector<std::reference_wrapper<LogicalCTERef>> References() const;
    bool AllReferencesAreFiltered() const;
  };

 private:
  //! Find all materialized CTEs and their refs
  void FindCandidates(LogicalOperator& op);
  void RefreshDefinition(
    MaterializedCTEInfo& info,
    const irs::containers::FlatHashSet<TableIndex>& referenced_ctes);
  bool CanPushFilter(MaterializedCTEInfo& info);
  bool HasValidDependency(const MaterializedCTEInfo& info);
  //! Creates an OR filter and pushes it into a materialized CTE
  void PushFilterIntoCTE(MaterializedCTEInfo& info);

 private:
  //! The optimizer
  Optimizer& optimizer;
  std::vector<std::unique_ptr<MaterializedCTEInfo>> ctes;
  irs::containers::FlatHashMap<TableIndex, MaterializedCTEInfo*> cte_info_map;
  idx_t position = 0;
  bool refreshing = false;
};

}  // namespace duckdb
