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

#include "iresearch/types/expression_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/optimizer/join_order/filter_info.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/operator/join_type.hpp"

namespace duckdb {

enum class JoinPredicateClass {
  INNER_EQUALITY,
  INNER_NON_EQUALITY,
  LEFT_JOIN,
  SEMI_ANTI_JOIN,
  OTHER,
};

struct JoinOrderUtil {
  //! Return the comparison type when the predicate expression itself is a
  //! comparison.
  static ExpressionType GetJoinPredicateComparisonType(
    const FilterInfo& filter);
  //! Classify the predicate for equivalence closure, denominator assembly and
  //! cost-model use.
  static JoinPredicateClass ClassifyJoinPredicate(const FilterInfo& filter);
  static bool HasAnyValidJoinBinding(const FilterInfo& filter);
  static bool HasValidJoinEndpoints(const FilterInfo& filter);
  static bool HasDisjointJoinEndpoints(const FilterInfo& filter);
  static RelationIndex GetBindingRelation(const ColumnBinding& binding);
};

class JoinPredicate {
 public:
  JoinPredicate(idx_t index, FilterInfo& filter,
                JoinPredicateClass predicate_class,
                ColumnBinding left_equality_binding,
                ColumnBinding right_equality_binding);

 public:
  idx_t GetIndex() const { return index; }
  FilterInfo& GetFilter() const { return filter.get(); }
  JoinPredicateClass GetPredicateClass() const { return predicate_class; }
  JoinType GetJoinType() const { return filter.get().join_type; }
  ExpressionType GetComparisonType() const { return comparison_type; }
  JoinRelationSet& GetLeftSet() const;
  JoinRelationSet& GetRightSet() const;
  optional_ptr<JoinRelationSet> GetLeftSetOptional() const {
    return filter.get().left_set;
  }
  optional_ptr<JoinRelationSet> GetRightSetOptional() const {
    return filter.get().right_set;
  }
  const ColumnBinding& GetStatsBinding(bool left) const {
    return left ? filter.get().left_binding : filter.get().right_binding;
  }
  const ColumnBinding& GetEqualityBinding(bool left) const {
    return left ? left_equality_binding : right_equality_binding;
  }
  bool HasValidJoinEndpoints() const {
    return JoinOrderUtil::HasValidJoinEndpoints(filter.get());
  }
  bool HasDisjointJoinEndpoints() const {
    return JoinOrderUtil::HasDisjointJoinEndpoints(filter.get());
  }
  bool HasAnyValidStatsBinding() const {
    return JoinOrderUtil::HasAnyValidJoinBinding(filter.get());
  }
  bool HasValidEqualityBindings() const;
  bool CanBuildEqualityClosure() const;
  bool CanBuildSelectivityDomain() const;
  bool IsEquivalencePredicate() const { return CanBuildEqualityClosure(); }
  void SetEqualityClassIndex(optional_idx equality_class_index);
  optional_idx GetEqualityClassIndex() const { return equality_class_index; }

 private:
  idx_t index;
  std::reference_wrapper<FilterInfo> filter;
  JoinPredicateClass predicate_class;
  ExpressionType comparison_type;
  ColumnBinding left_equality_binding;
  ColumnBinding right_equality_binding;
  optional_idx equality_class_index;
};

struct JoinEqualityPredicateEdge {
 public:
  JoinEqualityPredicateEdge(JoinPredicate& predicate,
                            RelationIndex left_relation,
                            RelationIndex right_relation,
                            ColumnBinding left_binding,
                            ColumnBinding right_binding)
    : predicate(predicate),
      left_relation(left_relation),
      right_relation(right_relation),
      left_binding(left_binding),
      right_binding(right_binding) {}

 public:
  std::reference_wrapper<JoinPredicate> predicate;
  RelationIndex left_relation;
  RelationIndex right_relation;
  ColumnBinding left_binding;
  ColumnBinding right_binding;
};

struct JoinEqualityClass {
  idx_t index = DConstants::INVALID_INDEX;
  column_binding_set_t columns;
  irs::containers::FlatHashSet<RelationIndex> relations;
  std::vector<JoinEqualityPredicateEdge> edges;
};

struct RelationPairEqualitySummary {
  bool HasDirectCompositeEquality() const;

  std::vector<idx_t> direct_equality_class_indices;
  column_binding_set_t first_relation_bindings;
  column_binding_set_t second_relation_bindings;
};

class JoinPredicateModel {
 public:
  void Clear();
  JoinPredicate& RegisterPredicate(FilterInfo& filter,
                                   JoinPredicateClass predicate_class,
                                   ColumnBinding left_equality_binding,
                                   ColumnBinding right_equality_binding);
  void AddEqualityClass(JoinEqualityClass equality_class);
  void AddDirectEqualityPairClass(JoinRelationSet& pair,
                                  idx_t equality_class_index,
                                  ColumnBinding first_binding,
                                  ColumnBinding second_binding);

  const std::vector<std::reference_wrapper<JoinPredicate>>& GetPredicates()
    const {
    return all_predicates;
  }
  const std::vector<std::reference_wrapper<JoinPredicate>>&
  GetSelectivityPredicates() const {
    return selectivity_predicates;
  }
  const std::vector<std::reference_wrapper<JoinPredicate>>& GetGraphPredicates()
    const {
    return graph_predicates;
  }
  const std::vector<JoinEqualityClass>& GetEqualityClasses() const {
    return equality_classes;
  }
  bool HasLeftJoinPredicates() const { return has_left_join_predicates; }

  bool HasDirectCompositeEquality(JoinRelationSet& pair) const;

 private:
  static bool ContainsClassIndex(const std::vector<idx_t>& class_indices,
                                 idx_t equality_class_index) {
    return absl::c_linear_search(class_indices, equality_class_index);
  }

 private:
  std::vector<std::unique_ptr<JoinPredicate>> predicates;
  std::vector<std::reference_wrapper<JoinPredicate>> all_predicates;
  std::vector<std::reference_wrapper<JoinPredicate>> equality_join_predicates;
  std::vector<std::reference_wrapper<JoinPredicate>> selectivity_predicates;
  std::vector<std::reference_wrapper<JoinPredicate>> graph_predicates;
  bool has_left_join_predicates = false;
  std::vector<JoinEqualityClass> equality_classes;
  reference_map_t<JoinRelationSet, RelationPairEqualitySummary> equality_pairs;
};

}  // namespace duckdb
