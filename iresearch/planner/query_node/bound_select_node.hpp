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

#include "iresearch/common/index_vector.hpp"
#include "iresearch/parser/expression_map.hpp"
#include "iresearch/parser/group_by_node.hpp"
#include "iresearch/parser/parsed_data/sample_options.hpp"
#include "iresearch/planner/bound_query_node.hpp"
#include "iresearch/planner/expression_binder/select_bind_state.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class BoundGroupByNode {
 public:
  //! The total set of all group expressions
  std::vector<std::unique_ptr<Expression>> group_expressions;
  //! The different grouping sets as they map to the group expressions
  std::vector<GroupingSet> grouping_sets;
};

struct BoundUnnestNode {
  //! The index of the UNNEST node
  TableIndex index;
  //! The set of expressions
  std::vector<std::unique_ptr<Expression>> expressions;
  struct Call {
    std::unique_ptr<ParsedExpression> written;
    std::unique_ptr<Expression> value;
    bool is_volatile;
  };
  std::vector<Call> calls;
};

using BoundUnnestMap = irs::containers::NodeHashMap<idx_t, BoundUnnestNode>;

class BoundUnnestCollection {
 public:
  BoundUnnestMap& SelectList() { return select_list; }
  const BoundUnnestMap& SelectList() const { return select_list; }
  BoundUnnestMap& GroupBy() { return group_by; }
  const BoundUnnestMap& GroupBy() const { return group_by; }

 private:
  BoundUnnestMap select_list;
  BoundUnnestMap group_by;
};

//! Bound equivalent of SelectNode
class BoundSelectNode : public BoundQueryNode {
 public:
  //! Bind information
  SelectBindState bind_state;
  //! The projection list
  std::vector<std::unique_ptr<Expression>> select_list;
  //! The FROM clause
  BoundStatement from_table;
  //! list of groups
  BoundGroupByNode groups;
  //! HAVING clause
  std::unique_ptr<Expression> having;
  //! QUALIFY clause
  std::unique_ptr<Expression> qualify;

  //! The amount of columns in the final result
  idx_t column_count;
  //! The amount of bound columns in the select list
  idx_t bound_column_count = 0;

  //! Index used by the LogicalProjection
  TableIndex projection_index;

  //! Group index used by the LogicalAggregate (only used if HasAggregation is
  //! true)
  TableIndex group_index;
  //! Table index for the projection child of the group op
  TableIndex group_projection_index;
  //! Aggregate index used by the LogicalAggregate (only used if HasAggregation
  //! is true)
  TableIndex aggregate_index;
  //! Index used for GROUPINGS column references
  TableIndex groupings_index;
  //! Aggregate functions to compute (only used if HasAggregation is true)
  std::vector<std::unique_ptr<Expression>> aggregates;

  //! GROUPING function calls
  std::vector<std::vector<ProjectionIndex>> grouping_functions;

  //! Map from aggregate function to aggregate index (used to eliminate
  //! duplicate aggregates)
  expression_map_t<ProjectionIndex> aggregate_map;
  struct VolatileAggregate {
    QueryLocation location;
    uint32_t place;
    ProjectionIndex index;
  };
  std::vector<VolatileAggregate> volatile_aggregates;

  //! Window index used by the LogicalWindow (only used if HasWindow is true)
  TableIndex window_index;
  //! Window functions to compute (only used if HasWindow is true)
  std::vector<std::unique_ptr<Expression>> windows;

  //! UNNEST expressions, split by SELECT-list and GROUP BY binding context
  BoundUnnestCollection unnests;

  //! Index of pruned node
  TableIndex prune_index;
  bool need_prune = false;

  TableIndex lateral_index;
  bool lateral_aliases_by_value = false;

 public:
  TableIndex GetRootIndex() override {
    return need_prune ? prune_index : projection_index;
  }
};

}  // namespace duckdb
