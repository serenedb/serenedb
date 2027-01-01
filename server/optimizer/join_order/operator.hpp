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

#include <span>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/optimizer/join_order/join_relation_set.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/operator/join_side.hpp"

namespace duckdb {

class ClientContext;

enum class JoinOrderOperatorType : uint8_t {
  INNER,
  LEFT,
  SEMI,
  ANTI,
  CROSS_PRODUCT,
};

struct JoinOrderConflictRule {
  JoinOrderConflictRule(JoinRelationSet& trigger_p,
                        JoinRelationSet& requirement_p)
    : trigger(trigger_p), requirement(requirement_p) {}

  std::reference_wrapper<JoinRelationSet> trigger;
  std::reference_wrapper<JoinRelationSet> requirement;
};

//! Conflict descriptor for a binary operator occurrence in the original join
//! tree.
//!
//! The representation follows CD-C from "On the Correct and Complete
//! Enumeration of the Core Search Space": syntactic eligibility is expanded
//! into a total eligibility set, while conditional dependencies remain conflict
//! rules evaluated when the operator is considered for a candidate partition.
struct JoinOrderOperator {
  JoinOrderOperator(idx_t index_p, JoinOrderOperatorType type_p,
                    JoinRelationSet& left_relations_p,
                    JoinRelationSet& right_relations_p,
                    JoinRelationSet& syntactic_set_p,
                    std::vector<JoinCondition> conditions_p)
    : index(index_p),
      type(type_p),
      left_relations(left_relations_p),
      right_relations(right_relations_p),
      syntactic_set(syntactic_set_p),
      total_set(syntactic_set_p),
      left_total_set(syntactic_set_p),
      right_total_set(syntactic_set_p),
      conditions(std::move(conditions_p)) {}

  idx_t index;
  JoinOrderOperatorType type;
  //! Whether the complete conditions must be applied by this operator
  //! occurrence. This is decided before conflict rule simplification, which can
  //! erase conflicts already absorbed by the syntactic eligibility set.
  bool must_apply_as_operator = false;
  bool selects_outer_rows = false;
  bool looks_up_outer_rows = false;
  //! Tables below the operator's original left and right inputs.
  std::reference_wrapper<JoinRelationSet> left_relations;
  std::reference_wrapper<JoinRelationSet> right_relations;
  //! SES, TES, and their orientation-specific partitions.
  std::reference_wrapper<JoinRelationSet> syntactic_set;
  std::reference_wrapper<JoinRelationSet> total_set;
  std::reference_wrapper<JoinRelationSet> left_total_set;
  std::reference_wrapper<JoinRelationSet> right_total_set;
  std::vector<JoinOrderConflictRule> conflict_rules;
  //! Operators originally below the left and right inputs, used while
  //! constructing CD-C rules.
  std::vector<std::reference_wrapper<JoinOrderOperator>> left_operators;
  std::vector<std::reference_wrapper<JoinOrderOperator>> right_operators;
  //! Complete semantic conditions owned by this operator occurrence.
  std::vector<JoinCondition> conditions;
  //! Predicate copies used only for cardinality estimation and query-graph
  //! connectivity.
  std::vector<idx_t> costing_predicate_indices;
};

class JoinOrderConflictDetector {
 public:
  static void Build(
    std::span<std::unique_ptr<JoinOrderOperator>> operators,
    JoinRelationSetManager& set_manager,
    const irs::containers::FlatHashMap<TableIndex, RelationIndex>&
      relation_mapping,
    optional_ptr<ClientContext> context = nullptr);
  static bool IsApplicable(const JoinOrderOperator& op,
                           const JoinRelationSet& left,
                           const JoinRelationSet& right);
  static bool MustApplyAsOperator(const JoinOrderOperator& op);
  static bool IsCompletedBy(const JoinOrderOperator& op,
                            const JoinRelationSet& relations);
  static bool IsCommutative(JoinOrderOperatorType type);
};

}  // namespace duckdb
