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

#include "iresearch/optimizer/column_binding_replacer.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/subquery/flatten_dependent_join.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

class LogicalMaterializedCTE;

enum class NullRejection : uint8_t {
  NONE,
  NULL_TEST,
  COMPARISON,
};

class DependentJoinCTERewriter {
 public:
  static void Rewrite(Binder& binder, std::unique_ptr<LogicalOperator>& plan);

 private:
  struct RewriteResult;
  explicit DependentJoinCTERewriter(Binder& binder);

  void Rewrite(std::unique_ptr<LogicalOperator>& plan);
  void ConvertFilteredMarks(
    std::unique_ptr<LogicalOperator>& plan,
    const irs::containers::FlatHashMap<TableIndex, idx_t>& marker_reads);
  RewriteResult RewriteDependentJoins(
    std::unique_ptr<LogicalOperator>& plan,
    const std::unique_ptr<LogicalOperator>& rewrite_root,
    NullRejection filter_above = NullRejection::NONE,
    const conditions_t& throwing_conditions = {},
    bool preserve_evidence_side = false);
  RewriteResult MaterializeDomain(
    std::unique_ptr<LogicalOperator>& plan,
    const std::unique_ptr<LogicalOperator>& rewrite_root,
    NullRejection filter_above, bool can_throw_above,
    bool conditions_stay_above, bool preserve_evidence_side,
    bool preserve_nested_evidence_side,
    optional_ptr<LogicalMaterializedCTE> input_domain);

 private:
  Binder& binder;
  bool eliminate_domains;
  std::vector<TableIndex> generated_dedup_cte_indexes;
  irs::containers::FlatHashSet<TableIndex> partial_dedup_cte_indexes;
  irs::containers::FlatHashSet<TableIndex> outer_rows_cte_indexes;
  std::set<TableIndex> marker_indexes;
  std::set<TableIndex> preserve_marker_indexes;
  std::set<TableIndex> preserve_nested_marker_indexes;
  irs::containers::FlatHashSet<const LogicalOperator*> unique_scalar_joins;
};

}  // namespace duckdb
