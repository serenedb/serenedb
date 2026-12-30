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

#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/optimizer/join_order/join_relation_set.hpp"
#include "server/parser/tree_delete.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/operator/join_type.hpp"

namespace duckdb {

//! Filter info struct that is used by the cardinality estimator to set the
//! initial cardinality but is also eventually transformed into a query edge.
class FilterInfo {
 public:
  FilterInfo(std::unique_ptr<Expression> filter, JoinRelationSet& set,
             idx_t filter_index, JoinType join_type = JoinType::INNER)
    : filter(std::move(filter)),
      set(set),
      filter_index(filter_index),
      join_type(join_type) {}

 public:
  void SetLeftSet(optional_ptr<JoinRelationSet> left_set_new) {
    left_set = left_set_new;
  }
  void SetRightSet(optional_ptr<JoinRelationSet> right_set_new) {
    right_set = right_set_new;
  }

 public:
  std::unique_ptr<Expression> filter;
  std::reference_wrapper<JoinRelationSet> set;
  idx_t filter_index;
  JoinType join_type;
  bool from_residual_predicate = false;
  //! Whether this predicate originated from a LogicalFilter rather than a join
  //! condition.
  bool from_logical_filter = false;
  //! Logical filters above a LEFT join can depend on NULL-extended rows and
  //! must remain filters.
  bool must_remain_filter = false;
  //! Filters carrying a barrier must not be pushed below any join in the
  //! reordered plan - they are only placed once the entire join tree has been
  //! built.
  bool must_remain_at_root = false;
  optional_ptr<JoinRelationSet> left_set;
  optional_ptr<JoinRelationSet> right_set;
  ColumnBinding left_binding;
  ColumnBinding right_binding;
  //! Index of the equivalence group for INNER equality/IS NOT DISTINCT FROM
  //! join filters. All filters transitively connected by equality (a=b, b=c ->
  //! a=c all share the same index). Used by cardinality estimation to skip
  //! redundant transitive conditions.
  optional_idx edge_equivalence_index;
  //! Original binary operator that supplied this costing predicate, if any.
  optional_idx source_operator_index;
};

}  // namespace duckdb
