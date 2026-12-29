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

#include <optional>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/list.hpp"
#include "server/planner/operator/deep_copy.hpp"
#include "server/planner/operator/list.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class LogicalOperator;
class Optimizer;

class CTEInlining {
 public:
  explicit CTEInlining(Optimizer& optimizer);
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);
  static bool EndsInAggregate(const LogicalOperator& op);

 private:
  struct CTEScan {
    optional_ptr<LogicalOperator> op;
    std::reference_wrapper<std::unique_ptr<LogicalOperator>> slot;
  };
  struct SubtreeInfo {
    bool has_side_effects = false;
    idx_t base_table_references = 0;

    void Add(const SubtreeInfo& other, idx_t times = 1);
  };

  SubtreeInfo TryInlining(std::unique_ptr<LogicalOperator>& op);
  SubtreeInfo TryInliningCTE(std::unique_ptr<LogicalOperator>& op,
                             const SubtreeInfo& definition,
                             const SubtreeInfo& body);
  idx_t Inline(LogicalOperator& materialized_cte,
               const std::vector<idx_t>& scan_ids,
               std::optional<PlanCopyRows> copied_rows);
  void RemoveCTE(std::unique_ptr<LogicalOperator>& op, bool definition_moved);
  bool RegisterScans(std::unique_ptr<LogicalOperator>& op);
  void UnregisterScans(LogicalOperator& plan);
  void MoveScan(std::unique_ptr<LogicalOperator>& slot);

 private:
  //! The optimizer
  Optimizer& optimizer;

  std::vector<CTEScan> scans;
  irs::containers::FlatHashMap<const LogicalOperator*, idx_t> scan_index;
  irs::containers::FlatHashMap<TableIndex, std::vector<idx_t>> cte_scans;
};

}  // namespace duckdb
