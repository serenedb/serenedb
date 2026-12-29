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

#include <memory>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

class JoinElimination;
class PipelineInfo;

struct DistinctGroupRef {
  column_binding_set_t distinct_group;
  irs::containers::FlatHashSet<ProjectionIndex> ref_column_ids;
};

class PlanPositions {
 public:
  void Build(LogicalOperator& op);
  bool InSubtree(LogicalOperator& subtree_root, TableIndex table_index) const;

 private:
  irs::containers::FlatHashMap<TableIndex, optional_idx> table_positions;
  reference_map_t<LogicalOperator, std::pair<idx_t, idx_t>> subtrees;
  idx_t next_position = 0;
};

class PipelineInfo {
 public:
  std::unique_ptr<LogicalOperator> root = nullptr;
  irs::containers::FlatHashMap<TableIndex, column_binding_set_t>
    distinct_groups;

  bool inner_referenced_above = false;
  bool outer_distinct_above = false;

  optional_ptr<LogicalOperator> join_parent = nullptr;
  idx_t join_index = 0;

 public:
  PipelineInfo CreateChild(const PlanPositions& positions,
                           LogicalOperator& child_root) const {
    auto result = PipelineInfo();
    for (auto& entry : distinct_groups) {
      if (positions.InSubtree(child_root, entry.first)) {
        result.distinct_groups.insert(entry);
      }
    }
    return result;
  }
};

using DistinctCTEs =
  irs::containers::FlatHashMap<TableIndex, std::vector<ProjectionIndex>>;

class JoinElimination : public LogicalOperatorVisitor {
 public:
  JoinElimination()
    : referenced_tables(own_referenced_tables),
      positions(own_positions),
      distinct_ctes(own_distinct_ctes) {}
  JoinElimination(
    irs::containers::FlatHashMap<TableIndex, idx_t>& referenced_tables_p,
    PlanPositions& positions_p, DistinctCTEs& distinct_ctes_p)
    : referenced_tables(referenced_tables_p),
      positions(positions_p),
      distinct_ctes(distinct_ctes_p) {}

  void OptimizeChildren(LogicalOperator& op,
                        optional_ptr<LogicalOperator> parent, idx_t idx);
  // with specific condition we can eliminate a (left/right, semi, inner) join.
  // exemplify left/right join eliminaion condition:
  // 1. output can only have outer table columns
  // 2. join result cannot filter by inner table columns(ex. in where clause/
  // having clause ...)
  // 3. must ensure each outer row can match at most one inner table row, such
  // as:
  //  1) inner table join condition is unique(ex. 1. join conditions have inner
  //  table's primary key 2. inner table join condition columns contains a whole
  //  distinct group) 2) join result columns contains a whole distinct group
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);
  void OptimizeInternal(std::unique_ptr<LogicalOperator> op);
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;

  bool RemovedJoin() const { return removed_join; }

  std::unique_ptr<JoinElimination> CreateChildren(LogicalOperator& op,
                                                  idx_t child_idx) {
    auto result = std::make_unique<JoinElimination>(referenced_tables,
                                                    positions, distinct_ctes);
    result->pipe_info =
      pipe_info.CreateChild(positions, *op.children[child_idx]);
    result->selections.Add({op, child_idx, result->pipe_info.root});
    return result;
  }

 private:
  std::unique_ptr<LogicalOperator> TryEliminateJoin();
  bool CanEliminateJoin(LogicalComparisonJoin& join, idx_t inner_idx);
  // void ExtractDistinctReferences(vector<Expression> &expressions, idx_t
  // target_table_index);
  bool ContainDistinctGroup(std::vector<ColumnBinding>& exprs);
  void OptimizeInputs(LogicalOperator& op);
  void AddDistinctCTE(TableIndex cte_index,
                      const std::vector<ColumnBinding>& cte_columns,
                      const PipelineInfo& definition);

  PipelineInfo pipe_info;
  irs::containers::FlatHashMap<TableIndex, idx_t> own_referenced_tables;
  irs::containers::FlatHashMap<TableIndex, idx_t>& referenced_tables;
  PlanPositions own_positions;
  PlanPositions& positions;
  DistinctCTEs own_distinct_ctes;
  DistinctCTEs& distinct_ctes;
  std::vector<TableIndex> references;
  ChildSelections selections;
  bool removed_join = false;

  optional_ptr<LogicalOperator> children_root;
  std::vector<std::unique_ptr<JoinElimination>> children;

  std::unique_ptr<JoinElimination> left_child;
  std::unique_ptr<JoinElimination> right_child;
};

}  // namespace duckdb
