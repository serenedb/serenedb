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

#include "iresearch/types/table_index.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/parser/tree_delete.hpp"
#include "server/planner/column_binding.hpp"

namespace duckdb {

class LogicalFilter;
class LogicalOperator;
class LogicalCTERef;
class LogicalMaterializedCTE;
class Optimizer;

class CTEFilterPusher {
 public:
  explicit CTEFilterPusher(Optimizer& optimizer_p) : optimizer(optimizer_p) {}
  //! Push consumer predicates and eligible join-key restrictions into
  //! materialized CTEs.
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);
  //! Discard planner guarantees before transformations that do not preserve
  //! consumer identity.
  static void ClearDependencies(LogicalOperator& op);

 private:
  struct Consumer {
    std::reference_wrapper<LogicalCTERef> ref;
    optional_ptr<std::unique_ptr<LogicalOperator>> filter;
    bool can_be_skipped;
  };

  void Visit(std::unique_ptr<LogicalOperator>& op,
             optional_ptr<std::unique_ptr<LogicalOperator>> filter);
  void Restrict(LogicalMaterializedCTE& cte, std::vector<Consumer>& consumers);
  static void RemoveEnforcedConjuncts(
    const LogicalFilter& cte_filter,
    const std::vector<ColumnBinding>& cte_bindings,
    std::vector<Consumer>& consumers);

  Optimizer& optimizer;
  irs::containers::FlatHashMap<TableIndex, std::vector<Consumer>> cte_consumers;
  idx_t recursive_steps = 0;
};

}  // namespace duckdb
