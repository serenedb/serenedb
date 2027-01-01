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
#include "iresearch/utils/containers/reference_map.hpp"
#include "server/execution/join/filter_pushdown.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

class Optimizer;

enum class EqualityPropagation : uint8_t {
  DISABLED,
  ENABLED,
};

//! The JoinFilterPushdownOptimizer links comparison joins to data sources to
//! enable dynamic execution-time filter pushdown
class JoinFilterPushdownOptimizer : public LogicalOperatorVisitor {
 public:
  explicit JoinFilterPushdownOptimizer(Optimizer& optimizer)
    : optimizer(optimizer) {}

 public:
  void Optimize(LogicalOperator& op);
  void VisitOperator(LogicalOperator& op) override;
  //! Find scan targets independently for each column, allowing both
  //! NULL-retaining and NULL-rejecting filters. Equality propagation can return
  //! multiple equivalent columns per scan; single-column callers leave it
  //! disabled. Only the join filter pushdown continues into secure views
  //! (cross_secure_views): the other callers act on what they find, e.g. a
  //! target's estimated cardinality, which must not depend on a view's contents
  static std::vector<PushdownFilterTarget> GetPushdownFilterTargets(
    LogicalOperator& op, const std::vector<JoinFilterPushdownColumn>& columns,
    EqualityPropagation equality_propagation = EqualityPropagation::DISABLED,
    bool cross_secure_views = false);
  static std::vector<PushdownFilterTarget> GetPushdownFilterTargets(
    LogicalOperator& op, ColumnBinding column, bool for_scan_order = false);
  //! Find the scans of the pipeline that a group by or DISTINCT reads from, for
  //! the bound it sets while it reads them
  static std::vector<PushdownFilterTarget> GetBoundFilterTargets(
    LogicalOperator& producer, ColumnBinding column,
    bool for_scan_order = false);

  static bool IsFiltering(
    const LogicalOperator& op,
    reference_memo_t<const LogicalOperator, bool>& filtering);

 private:
  void CollectCTEFilters(LogicalOperator& op);
  void GenerateCTEFilters(LogicalMaterializedCTE& cte);
  void GenerateJoinFilters(LogicalComparisonJoin& join);
  static bool CanGenerateJoinFilters(const LogicalComparisonJoin& join);
  static void GetCTEFilterTargets(
    LogicalOperator& op, const std::vector<JoinFilterPushdownColumn>& columns,
    reference_map_t<LogicalCTERef, std::vector<JoinFilterPushdownColumn>>&
      targets);

 private:
  Optimizer& optimizer;
  reference_memo_t<const LogicalOperator, bool> filtering;
  reference_map_t<LogicalComparisonJoin, std::vector<JoinFilterPushdownFilter>>
    cte_filters;
};

}  // namespace duckdb
