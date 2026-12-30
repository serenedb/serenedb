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

#include "server/optimizer/join_order/join_predicate.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/debug/d_assert.hpp"
#include "server/planner/expression/comparison.hpp"

namespace duckdb {

ExpressionType JoinOrderUtil::GetJoinPredicateComparisonType(
  const FilterInfo& filter) {
  if (!filter.filter) {
    return ExpressionType::INVALID;
  }
  if (!BoundComparisonExpression::IsComparison(*filter.filter)) {
    return ExpressionType::INVALID;
  }
  return filter.filter->GetExpressionType();
}

JoinPredicateClass JoinOrderUtil::ClassifyJoinPredicate(
  const FilterInfo& filter) {
  switch (filter.join_type) {
    case JoinType::INNER: {
      const auto comparison_type = GetJoinPredicateComparisonType(filter);
      if (comparison_type == ExpressionType::COMPARE_EQUAL ||
          comparison_type == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
        return JoinPredicateClass::INNER_EQUALITY;
      }
      return comparison_type == ExpressionType::INVALID
               ? JoinPredicateClass::OTHER
               : JoinPredicateClass::INNER_NON_EQUALITY;
    }
    case JoinType::LEFT:
      return JoinPredicateClass::LEFT_JOIN;
    case JoinType::SEMI:
    case JoinType::ANTI:
      return JoinPredicateClass::SEMI_ANTI_JOIN;
    default:
      return JoinPredicateClass::OTHER;
  }
}

bool JoinOrderUtil::HasAnyValidJoinBinding(const FilterInfo& filter) {
  return filter.left_binding.table_index.IsValid() ||
         filter.right_binding.table_index.IsValid();
}

bool JoinOrderUtil::HasValidJoinEndpoints(const FilterInfo& filter) {
  return filter.left_set && filter.right_set && !filter.left_set->Empty() &&
         !filter.right_set->Empty() && filter.left_set != filter.right_set;
}

bool JoinOrderUtil::HasDisjointJoinEndpoints(const FilterInfo& filter) {
  if (!HasValidJoinEndpoints(filter)) {
    return false;
  }
  auto& left = *filter.left_set;
  auto& right = *filter.right_set;
  for (idx_t left_idx = 0; left_idx < left.count; left_idx++) {
    for (idx_t right_idx = 0; right_idx < right.count; right_idx++) {
      if (left.relations[left_idx] == right.relations[right_idx]) {
        return false;
      }
    }
  }
  return true;
}

RelationIndex JoinOrderUtil::GetBindingRelation(const ColumnBinding& binding) {
  D_ASSERT(binding.table_index.IsValid());
  return RelationIndex(binding.table_index.index);
}

JoinPredicate::JoinPredicate(idx_t index, FilterInfo& filter,
                             JoinPredicateClass predicate_class,
                             ColumnBinding left_equality_binding,
                             ColumnBinding right_equality_binding)
  : index(index),
    filter(filter),
    predicate_class(predicate_class),
    comparison_type(JoinOrderUtil::GetJoinPredicateComparisonType(filter)),
    left_equality_binding(left_equality_binding),
    right_equality_binding(right_equality_binding) {}

JoinRelationSet& JoinPredicate::GetLeftSet() const {
  D_ASSERT(filter.get().left_set);
  return *filter.get().left_set;
}

JoinRelationSet& JoinPredicate::GetRightSet() const {
  D_ASSERT(filter.get().right_set);
  return *filter.get().right_set;
}

bool JoinPredicate::HasValidEqualityBindings() const {
  return left_equality_binding.table_index.IsValid() &&
         right_equality_binding.table_index.IsValid();
}

bool JoinPredicate::CanBuildEqualityClosure() const {
  return predicate_class == JoinPredicateClass::INNER_EQUALITY &&
         HasValidEqualityBindings() && HasValidJoinEndpoints();
}

bool JoinPredicate::CanBuildSelectivityDomain() const {
  if (!HasValidJoinEndpoints() || !HasAnyValidStatsBinding()) {
    return false;
  }
  return predicate_class != JoinPredicateClass::INNER_EQUALITY ||
         !CanBuildEqualityClosure();
}

void JoinPredicate::SetEqualityClassIndex(optional_idx equality_class_index) {
  this->equality_class_index = equality_class_index;
  filter.get().edge_equivalence_index = equality_class_index;
}

bool RelationPairEqualitySummary::HasDirectCompositeEquality() const {
  return direct_equality_class_indices.size() >= 2 &&
         first_relation_bindings.size() >= 2 &&
         second_relation_bindings.size() >= 2;
}

void JoinPredicateModel::Clear() {
  predicates.clear();
  all_predicates.clear();
  equality_join_predicates.clear();
  selectivity_predicates.clear();
  graph_predicates.clear();
  has_left_join_predicates = false;
  equality_classes.clear();
  equality_pairs.clear();
}

JoinPredicate& JoinPredicateModel::RegisterPredicate(
  FilterInfo& filter, JoinPredicateClass predicate_class,
  ColumnBinding left_equality_binding, ColumnBinding right_equality_binding) {
  auto predicate = std::make_unique<JoinPredicate>(
    predicates.size(), filter, predicate_class, left_equality_binding,
    right_equality_binding);
  auto& result = *predicate;
  predicates.push_back(std::move(predicate));
  all_predicates.emplace_back(result);
  if (predicate_class == JoinPredicateClass::LEFT_JOIN) {
    has_left_join_predicates = true;
  }
  if (result.HasDisjointJoinEndpoints()) {
    graph_predicates.emplace_back(result);
  }
  if (result.CanBuildSelectivityDomain()) {
    selectivity_predicates.emplace_back(result);
  }
  return result;
}

void JoinPredicateModel::AddEqualityClass(JoinEqualityClass equality_class) {
  D_ASSERT(equality_class.index == equality_classes.size());
  for (auto& edge : equality_class.edges) {
    equality_join_predicates.push_back(edge.predicate);
  }
  equality_classes.push_back(std::move(equality_class));
}

void JoinPredicateModel::AddDirectEqualityPairClass(
  JoinRelationSet& pair, idx_t equality_class_index,
  ColumnBinding first_binding, ColumnBinding second_binding) {
  auto& summary = equality_pairs[pair];
  if (!ContainsClassIndex(summary.direct_equality_class_indices,
                          equality_class_index)) {
    summary.direct_equality_class_indices.push_back(equality_class_index);
  }
  summary.first_relation_bindings.insert(first_binding);
  summary.second_relation_bindings.insert(second_binding);
}

bool JoinPredicateModel::HasDirectCompositeEquality(
  JoinRelationSet& pair) const {
  auto entry = equality_pairs.find(pair);
  if (entry == equality_pairs.end()) {
    return false;
  }
  return entry->second.HasDirectCompositeEquality();
}

}  // namespace duckdb
