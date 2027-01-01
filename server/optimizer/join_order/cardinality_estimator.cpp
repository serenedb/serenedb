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

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <math.h>

#include <algorithm>
#include <array>
#include <functional>
#include <span>
#include <vector>

#include "iresearch/types/limits.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/system/printer.hpp"
#include "server/optimizer/join_order/join_node.hpp"
#include "server/optimizer/join_order/query_graph_manager.hpp"
#include "server/optimizer/relation_statistics/helper.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/join_type.hpp"

namespace duckdb {

struct DenomInfo {
 public:
  DenomInfo(JoinRelationSet& numerator_relations, double denominator)
    : numerator_relations(numerator_relations), denominator(denominator) {}

 public:
  JoinRelationSet& numerator_relations;
  double denominator;
};

struct DomainEstimate {
 public:
  DomainEstimate();

 public:
  idx_t GetDistinctCount() const;
  bool HasReliableDistinctCount() const;
  idx_t GetReliableDistinctCount() const;
  void Update(const DistinctCount& distinct_count);

 private:
  optional_idx reliable_distinct_count;
  optional_idx min_max_distinct_count;
  idx_t fallback_distinct_count;
};

static bool IsReliableDistinctCount(DistinctCountSource source) {
  return source == DistinctCountSource::HLL ||
         source == DistinctCountSource::EXACT;
}

static void UpdateMaxDistinctCount(optional_idx& target, idx_t distinct_count) {
  if (target.IsValid()) {
    target = std::max(target.GetIndex(), distinct_count);
    return;
  }
  target = distinct_count;
}

DomainEstimate::DomainEstimate()
  : fallback_distinct_count(std::numeric_limits<idx_t>::max()) {}

idx_t DomainEstimate::GetDistinctCount() const {
  if (reliable_distinct_count.IsValid()) {
    return reliable_distinct_count.GetIndex();
  }
  if (min_max_distinct_count.IsValid()) {
    return min_max_distinct_count.GetIndex();
  }
  return fallback_distinct_count;
}

bool DomainEstimate::HasReliableDistinctCount() const {
  return reliable_distinct_count.IsValid();
}

idx_t DomainEstimate::GetReliableDistinctCount() const {
  D_ASSERT(reliable_distinct_count.IsValid());
  return reliable_distinct_count.GetIndex();
}

void DomainEstimate::Update(const DistinctCount& distinct_count) {
  if (IsReliableDistinctCount(distinct_count.source)) {
    UpdateMaxDistinctCount(reliable_distinct_count,
                           distinct_count.distinct_count);
  } else if (distinct_count.source == DistinctCountSource::MIN_MAX) {
    UpdateMaxDistinctCount(min_max_distinct_count,
                           distinct_count.distinct_count);
  } else {
    fallback_distinct_count =
      std::min(distinct_count.distinct_count, fallback_distinct_count);
  }
}

struct RelationsSetToStats {
 public:
  explicit RelationsSetToStats(const column_binding_set_t& column_binding_set)
    : equivalent_relations(column_binding_set) {}

 public:
  //! Column binding sets that are equivalent in a join plan.
  column_binding_set_t equivalent_relations;
  DomainEstimate domain_estimate;
  std::vector<std::reference_wrapper<JoinPredicate>> predicates;
  std::vector<std::string> column_names;
};

struct FilterInfoWithTotalDomains {
  FilterInfoWithTotalDomains(JoinPredicate& predicate,
                             RelationsSetToStats& relation_set_to_stats)
    : predicate(predicate),
      domain_estimate(relation_set_to_stats.domain_estimate) {}

 public:
  double GetDistinctCount() const;
  bool HasReliableDistinctCount() const;
  idx_t GetReliableDistinctCount() const;
  ExpressionType GetComparisonType();
  bool IsInnerEquality();
  FilterInfo& GetFilter() const;
  JoinPredicate& GetPredicate() const;

 public:
  std::reference_wrapper<JoinPredicate> predicate;
  std::reference_wrapper<const DomainEstimate> domain_estimate;
};

struct Subgraph2Denominator {
 public:
  Subgraph2Denominator() : relations(nullptr), numerator_relations(nullptr) {}

 public:
  optional_ptr<JoinRelationSet> relations;
  optional_ptr<JoinRelationSet> numerator_relations;
  double denom{1};
};

struct LeftJoinDenomInfo {
 public:
  LeftJoinDenomInfo(JoinRelationSet& numerator_relations, double denominator)
    : numerator_relations(numerator_relations), denominator(denominator) {}

 public:
  JoinRelationSet& numerator_relations;
  double denominator;
};

//! Two relations joined by equalities of several columns
struct CompositeJoinPair {
 public:
  //! The row-count cap is only plausible when the candidate key cardinality is
  //! within the same order of magnitude as an observed single-column domain.
  //! Otherwise broad fact-to-fact joins can look like key lookups.
  static constexpr double MAX_CARDINALITY_TO_DISTINCT_RATIO = 8;

  CompositeJoinPair(const JoinRelationSet& relations, double distinct_count)
    : relations(relations),
      first_distinct_count(distinct_count),
      max_distinct_count(distinct_count) {}

  bool CanApplyCap(double cap) const {
    return max_distinct_count > 0 &&
           cap <= max_distinct_count * MAX_CARDINALITY_TO_DISTINCT_RATIO;
  }

 public:
  std::reference_wrapper<const JoinRelationSet> relations;
  double first_distinct_count;
  double max_distinct_count;
  bool is_capped = false;
};

struct CardinalityEstimatorState {
  std::vector<RelationsSetToStats> relation_set_stats;
  // Must be a double. Otherwise we can lose significance between different join
  // orders.
  reference_map_t<JoinRelationSet, double> relation_set_2_cardinality;
  //! The cardinality of each relation on its own, at least one
  std::vector<double> relation_cardinality;
  std::vector<RelationStats> relation_stats;
  std::vector<optional_ptr<FilterInfo>> or_filters;
};

CardinalityEstimator::CardinalityEstimator(
  JoinRelationSetManager& set_manager,
  const JoinPredicateModel& predicate_model)
  : state(std::make_unique<CardinalityEstimatorState>()),
    set_manager(set_manager),
    predicate_model(predicate_model) {}

CardinalityEstimator::~CardinalityEstimator() = default;

double FilterInfoWithTotalDomains::GetDistinctCount() const {
  return static_cast<double>(domain_estimate.get().GetDistinctCount());
}

bool FilterInfoWithTotalDomains::HasReliableDistinctCount() const {
  return domain_estimate.get().HasReliableDistinctCount();
}

idx_t FilterInfoWithTotalDomains::GetReliableDistinctCount() const {
  return domain_estimate.get().GetReliableDistinctCount();
}

ExpressionType FilterInfoWithTotalDomains::GetComparisonType() {
  return GetPredicate().GetComparisonType();
}

bool FilterInfoWithTotalDomains::IsInnerEquality() {
  return GetPredicate().IsEquivalencePredicate();
}

FilterInfo& FilterInfoWithTotalDomains::GetFilter() const {
  return GetPredicate().GetFilter();
}

JoinPredicate& FilterInfoWithTotalDomains::GetPredicate() const {
  return predicate.get();
}

// The filter was made on top of a logical sample or other projection,
// but no specific columns are referenced. See issue 4978 number 4.
bool CardinalityEstimator::EmptyFilter(const FilterInfo& filter_info) {
  if (!filter_info.left_set && !filter_info.right_set) {
    return true;
  }
  return false;
}

void CardinalityEstimator::AddRelationStats(const FilterInfo& filter_info) {
  D_ASSERT(!filter_info.set.get().Empty());
  // Use whichever binding is valid: prefer left_binding, fall back to
  // right_binding. left_binding may be INVALID_INDEX when left_set is empty
  // (e.g. residual predicates or single-column filters where only the right
  // side references a relation).
  auto binding = filter_info.left_binding;
  if (!binding.table_index.IsValid()) {
    binding = filter_info.right_binding;
  }
  if (!binding.table_index.IsValid()) {
    // No valid binding (EmptyFilter), nothing to record
    return;
  }
  for (const RelationsSetToStats& r2tdom : state->relation_set_stats) {
    auto& i_set = r2tdom.equivalent_relations;
    if (i_set.find(binding) != i_set.end()) {
      // found an equivalent filter
      return;
    }
  }

  auto key = ColumnBinding(binding.table_index, binding.column_index);
  RelationsSetToStats new_r2tdom(column_binding_set_t({key}));

  state->relation_set_stats.emplace_back(new_r2tdom);
}

bool CardinalityEstimator::SingleColumnFilter(const FilterInfo& filter_info) {
  if (filter_info.left_set && filter_info.right_set &&
      filter_info.set.get().count > 1) {
    // Both set and are from different relations
    return false;
  }
  if (EmptyFilter(filter_info)) {
    return false;
  }
  if (filter_info.join_type == JoinType::SEMI ||
      filter_info.join_type == JoinType::ANTI) {
    return false;
  }
  return true;
}

static bool IsJoinOrFilter(const FilterInfo& filter) {
  return filter.filter &&
         filter.filter->GetExpressionClass() ==
           ExpressionClass::BOUND_CONJUNCTION &&
         filter.filter->GetExpressionType() == ExpressionType::CONJUNCTION_OR &&
         filter.set.get().count >= 2;
}

void CardinalityEstimator::InitEquivalentRelations() {
  state->relation_set_stats.clear();
  state->or_filters.clear();

  for (auto predicate_ref : predicate_model.GetPredicates()) {
    auto& filter = predicate_ref.get().GetFilter();
    if (IsJoinOrFilter(filter)) {
      state->or_filters.emplace_back(filter);
      continue;
    }
    if (SingleColumnFilter(filter)) {
      // Filter on one relation, (i.e. string or range filter on a column).
      // Grab the first relation and add it to  the equivalence_relations
      AddRelationStats(filter);
    }
  }

  for (auto& equality_class : predicate_model.GetEqualityClasses()) {
    if (equality_class.columns.empty()) {
      continue;
    }
    state->relation_set_stats.emplace_back(equality_class.columns);
    for (auto& edge : equality_class.edges) {
      state->relation_set_stats.back().predicates.push_back(edge.predicate);
    }
  }

  for (auto predicate_ref : predicate_model.GetSelectivityPredicates()) {
    auto& predicate = predicate_ref.get();
    D_ASSERT(predicate.HasValidJoinEndpoints());
    D_ASSERT(predicate.HasAnyValidStatsBinding());

    column_binding_set_t domain_group;
    if (predicate.GetStatsBinding(true).table_index.IsValid()) {
      domain_group.insert(predicate.GetStatsBinding(true));
    }
    if (predicate.GetStatsBinding(false).table_index.IsValid()) {
      domain_group.insert(predicate.GetStatsBinding(false));
    }
    D_ASSERT(!domain_group.empty());
    state->relation_set_stats.emplace_back(domain_group);
    state->relation_set_stats.back().predicates.emplace_back(predicate);
  }
  RemoveEmptyTotalDomains();
}

void CardinalityEstimator::RemoveEmptyTotalDomains() {
  std::erase_if(state->relation_set_stats, [](RelationsSetToStats& r_2_tdom) {
    return r_2_tdom.equivalent_relations.empty();
  });
}

double CardinalityEstimator::GetNumerator(const JoinRelationSet& set) const {
  double numerator = 1;
  for (const auto relation : set.AsSpan()) {
    numerator *= state->relation_cardinality[relation.index];
  }
  return numerator;
}

std::vector<FilterInfoWithTotalDomains> GetEdges(
  std::vector<RelationsSetToStats>& relations_to_tdom,
  JoinRelationSet& requested_set) {
  std::vector<FilterInfoWithTotalDomains> res;
  for (auto& relation_2_tdom : relations_to_tdom) {
    for (auto predicate_ref : relation_2_tdom.predicates) {
      auto& predicate = predicate_ref.get();
      auto& filter = predicate.GetFilter();
      if (JoinRelationSet::IsSubset(requested_set, filter.set.get()) &&
          filter.left_set != filter.right_set) {
        FilterInfoWithTotalDomains new_edge(predicate, relation_2_tdom);
        res.push_back(new_edge);
      }
    }
  }
  return res;
}

static optional_ptr<JoinRelationSet> GetEdgeEndpoint(
  FilterInfoWithTotalDomains& edge, JoinRelationSetManager& set_manager,
  bool left) {
  auto& filter = edge.GetFilter();
  if (filter.filter &&
      BoundComparisonExpression::IsComparison(*filter.filter)) {
    auto& binding = edge.GetPredicate().GetStatsBinding(left);
    if (binding.table_index.IsValid()) {
      return &set_manager.GetJoinRelation(
        RelationIndex(binding.table_index.index));
    }
  }
  return left ? edge.GetPredicate().GetLeftSetOptional()
              : edge.GetPredicate().GetRightSetOptional();
}

//! The first subgraphs, at most two, that have an endpoint of the edge
static absl::InlinedVector<idx_t, 2> SubgraphsConnectedByEdge(
  const JoinRelationSet& left_endpoint, const JoinRelationSet& right_endpoint,
  std::span<const Subgraph2Denominator> subgraphs) {
  absl::InlinedVector<idx_t, 2> connected;
  for (idx_t i = 0; i < subgraphs.size() && connected.size() < 2; i++) {
    const auto& relations = *subgraphs[i].relations;
    if (JoinRelationSet::IsSubset(relations, left_endpoint) ||
        JoinRelationSet::IsSubset(relations, right_endpoint)) {
      connected.push_back(i);
    }
  }
  return connected;
}

JoinRelationSet& CardinalityEstimator::UpdateNumeratorRelations(
  Subgraph2Denominator left, Subgraph2Denominator right,
  FilterInfoWithTotalDomains& filter) {
  auto& predicate = filter.GetPredicate();
  switch (predicate.GetJoinType()) {
    case JoinType::LEFT: {
      return CalculateLeftJoinDenomInfo(left, right, filter)
        .numerator_relations;
    }
    case JoinType::SEMI:
    case JoinType::ANTI: {
      if (JoinRelationSet::IsSubset(*left.relations, predicate.GetLeftSet()) &&
          JoinRelationSet::IsSubset(*right.relations,
                                    predicate.GetRightSet())) {
        return *left.numerator_relations;
      }
      return *right.numerator_relations;
    }
    default:
      // cross product or inner join
      return set_manager.Union(*left.numerator_relations,
                               *right.numerator_relations);
  }
}

// Apply the denominator multiplier for a given comparison type and effective
// distinct count.
static double ApplyComparisonRatio(double base_denom,
                                   ExpressionType comparison_type,
                                   double effective_d) {
  switch (comparison_type) {
    case ExpressionType::COMPARE_EQUAL:
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      return base_denom * effective_d;
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_NOTEQUAL:
    case ExpressionType::COMPARE_DISTINCT_FROM:
      // Assume this blows up, but use the tdom to bound it a bit.
      return base_denom * pow(effective_d, 2.0 / 3.0);
    default:
      return base_denom;
  }
}

static double GetEffectiveDenom(double denom) { return denom <= 0 ? 1 : denom; }

double CardinalityEstimator::CalculateInnerJoinDenom(
  double base_denom, FilterInfoWithTotalDomains& filter) {
  auto effective_d = filter.GetDistinctCount();
  auto comparison_type = filter.GetComparisonType();
  if (comparison_type == ExpressionType::INVALID) {
    return base_denom * effective_d;
  }
  return ApplyComparisonRatio(base_denom, comparison_type, effective_d);
}

LeftJoinDenomInfo CardinalityEstimator::CalculateLeftJoinDenomInfo(
  Subgraph2Denominator& left, Subgraph2Denominator& right,
  FilterInfoWithTotalDomains& filter) {
  auto& predicate = filter.GetPredicate();
  D_ASSERT(left.relations && right.relations);
  D_ASSERT(left.numerator_relations && right.numerator_relations);
  auto left_is_preserved =
    JoinRelationSet::IsSubset(*left.relations, predicate.GetLeftSet()) &&
    JoinRelationSet::IsSubset(*right.relations, predicate.GetRightSet());
  auto& preserved_numerator =
    left_is_preserved ? *left.numerator_relations : *right.numerator_relations;
  auto preserved_denom =
    GetEffectiveDenom(left_is_preserved ? left.denom : right.denom);

  auto& inner_numerator =
    set_manager.Union(*left.numerator_relations, *right.numerator_relations);
  auto inner_denom = CalculateInnerJoinDenom(
    GetEffectiveDenom(left.denom) * GetEffectiveDenom(right.denom), filter);
  if (inner_denom <= 0) {
    return LeftJoinDenomInfo(preserved_numerator, preserved_denom);
  }
  auto inner_cardinality = GetNumerator(inner_numerator) / inner_denom;
  auto preserved_cardinality =
    GetNumerator(preserved_numerator) / preserved_denom;
  if (inner_cardinality > preserved_cardinality) {
    return LeftJoinDenomInfo(inner_numerator, inner_denom);
  }
  return LeftJoinDenomInfo(preserved_numerator, preserved_denom);
}

double CardinalityEstimator::CalculateLeftJoinDenom(
  Subgraph2Denominator& left, Subgraph2Denominator& right,
  FilterInfoWithTotalDomains& filter) {
  return CalculateLeftJoinDenomInfo(left, right, filter).denominator;
}

double CardinalityEstimator::CalculateSemiAntiJoinDenom(
  double base_denom, Subgraph2Denominator& left, Subgraph2Denominator& right,
  FilterInfoWithTotalDomains& filter) {
  auto& predicate = filter.GetPredicate();
  if (JoinRelationSet::IsSubset(*left.relations, predicate.GetLeftSet()) &&
      JoinRelationSet::IsSubset(*right.relations, predicate.GetRightSet())) {
    return left.denom * DEFAULT_SEMI_ANTI_SELECTIVITY;
  }
  return right.denom * DEFAULT_SEMI_ANTI_SELECTIVITY;
}

// Given two subgraphs, compute the updated denominator for the join between
// them.
double CardinalityEstimator::CalculateUpdatedDenom(
  Subgraph2Denominator left, Subgraph2Denominator right,
  FilterInfoWithTotalDomains& filter) {
  double base_denom = left.denom * right.denom;
  switch (filter.GetPredicate().GetJoinType()) {
    case JoinType::LEFT:
      return CalculateLeftJoinDenom(left, right, filter);
    case JoinType::INNER:
      return CalculateInnerJoinDenom(base_denom, filter);
    case JoinType::SEMI:
    case JoinType::ANTI:
      return CalculateSemiAntiJoinDenom(base_denom, left, right, filter);
    default:
      // Cross product: no join condition reduces the denominator.
      return base_denom;
  }
}

static bool GetEqualityEdgeRelations(FilterInfoWithTotalDomains& edge,
                                     RelationIndex& left,
                                     RelationIndex& right) {
  if (!edge.IsInnerEquality()) {
    return false;
  }
  auto& left_binding = edge.GetPredicate().GetEqualityBinding(true);
  auto& right_binding = edge.GetPredicate().GetEqualityBinding(false);
  if (!left_binding.table_index.IsValid() ||
      !right_binding.table_index.IsValid()) {
    return false;
  }
  left = RelationIndex(left_binding.table_index.index);
  right = RelationIndex(right_binding.table_index.index);
  return left != right;
}

static optional_ptr<JoinRelationSet> GetEqualityJoinPair(
  FilterInfoWithTotalDomains& edge, JoinRelationSetManager& set_manager) {
  RelationIndex left;
  RelationIndex right;
  if (!GetEqualityEdgeRelations(edge, left, right)) {
    return nullptr;
  }
  const std::array relations = {left, right};
  return set_manager.GetJoinRelation(relations);
}

struct DenominatorState {
  optional_ptr<CompositeJoinPair> FindJoinPair(
    const JoinRelationSet& relations) {
    const auto pair =
      absl::c_find_if(join_pairs, [&](const CompositeJoinPair& pair) {
        return RefersToSameObject(pair.relations.get(), relations);
      });
    return pair == join_pairs.end() ? nullptr : &*pair;
  }

  std::vector<Subgraph2Denominator> subgraphs;
  irs::containers::FlatHashSet<idx_t> applied_equivalence_groups;
  std::vector<CompositeJoinPair> join_pairs;
  irs::containers::FlatHashSet<idx_t> unused_edge_tdoms;
};

bool CardinalityEstimator::ApplyJoinPairCap(double& target_denom,
                                            CompositeJoinPair& pair) const {
  const auto& relations = pair.relations.get();
  D_ASSERT(relations.count == 2);
  const auto cap =
    std::min(state->relation_cardinality[relations.relations[0].index],
             state->relation_cardinality[relations.relations[1].index]);
  // The cap is an FK/PK heuristic. Avoid applying it to broad fact-to-fact
  // joins where the base row count is much larger than any observed
  // single-column join domain; in that case row count is a poor proxy for
  // composite NDV.
  if (!pair.CanApplyCap(cap)) {
    return false;
  }
  auto& first_d = pair.first_distinct_count;
  if (first_d <= 0 || first_d > cap) {
    return false;
  }
  if (first_d < cap) {
    // Raise weak same-pair composite evidence to the FK/PK denominator floor.
    target_denom = target_denom / first_d * cap;
    first_d = cap;
  }
  pair.is_capped = true;
  return true;
}

bool CardinalityEstimator::ApplyJoinIncrement(double& target_denom,
                                              FilterInfoWithTotalDomains& edge,
                                              const JoinRelationSet& scope,
                                              DenominatorState& denominator) {
  if (edge.IsInnerEquality()) {
    const auto relations = GetEqualityJoinPair(edge, set_manager);
    if (!relations || !JoinRelationSet::IsSubset(scope, *relations)) {
      return false;
    }
    auto pair = denominator.FindJoinPair(*relations);
    // The composite-key cap already accounts for same-pair equality predicates.
    return pair && (pair->is_capped || ApplyJoinPairCap(target_denom, *pair));
  }

  // LEFT joins preserve the LHS cardinality in this estimator. Additional LEFT
  // conditions should not reduce the output or add unused-edge penalties.
  return edge.GetPredicate().GetJoinType() == JoinType::LEFT;
}

void CardinalityEstimator::ApplyCompositeJoinPairCaps(
  double& target_denom, const JoinRelationSet& scope,
  DenominatorState& denominator) const {
  for (auto& pair : denominator.join_pairs) {
    if (!pair.is_capped && JoinRelationSet::IsSubset(scope, pair.relations)) {
      ApplyJoinPairCap(target_denom, pair);
    }
  }
}

enum class DenominatorEdgeKind : uint8_t {
  INNER_EQUIVALENCE,
  LEFT_JOIN,
  SEMI_ANTI_JOIN,
  NON_EQUALITY_SELECTIVITY,
  REDUNDANT_TRANSITIVE_EQUALITY,
  OTHER,
};

static bool EquivalenceGroupApplied(
  FilterInfoWithTotalDomains& edge,
  const irs::containers::FlatHashSet<idx_t>& applied_groups) {
  auto equality_class_index = edge.GetPredicate().GetEqualityClassIndex();
  return equality_class_index.IsValid() &&
         applied_groups.count(equality_class_index.GetIndex()) > 0;
}

static DenominatorEdgeKind ClassifyDenominatorEdge(
  FilterInfoWithTotalDomains& edge,
  const irs::containers::FlatHashSet<idx_t>& applied_groups) {
  if (EquivalenceGroupApplied(edge, applied_groups)) {
    return DenominatorEdgeKind::REDUNDANT_TRANSITIVE_EQUALITY;
  }
  switch (edge.GetPredicate().GetPredicateClass()) {
    case JoinPredicateClass::INNER_EQUALITY:
      return DenominatorEdgeKind::INNER_EQUIVALENCE;
    case JoinPredicateClass::INNER_NON_EQUALITY:
      return DenominatorEdgeKind::NON_EQUALITY_SELECTIVITY;
    case JoinPredicateClass::LEFT_JOIN:
      return DenominatorEdgeKind::LEFT_JOIN;
    case JoinPredicateClass::SEMI_ANTI_JOIN:
      return DenominatorEdgeKind::SEMI_ANTI_JOIN;
    default:
      return DenominatorEdgeKind::OTHER;
  }
}

static bool CanIncrementExistingJoin(DenominatorEdgeKind kind) {
  return kind == DenominatorEdgeKind::INNER_EQUIVALENCE ||
         kind == DenominatorEdgeKind::LEFT_JOIN;
}

void CardinalityEstimator::RegisterCompositeJoinPair(
  FilterInfoWithTotalDomains& edge, DenominatorState& denominator) {
  auto relations = GetEqualityJoinPair(edge, set_manager);
  if (!relations || !predicate_model.HasDirectCompositeEquality(*relations)) {
    return;
  }
  const auto distinct_count = edge.GetDistinctCount();
  if (auto pair = denominator.FindJoinPair(*relations)) {
    pair->max_distinct_count =
      std::max(pair->max_distinct_count, distinct_count);
  } else {
    denominator.join_pairs.emplace_back(*relations, distinct_count);
  }
}

static bool DenominatorSubgraphComplete(DenominatorState& state,
                                        JoinRelationSet& set) {
  return state.subgraphs.size() == 1 && state.subgraphs.at(0).relations &&
         RefersToSameObject(*state.subgraphs.at(0).relations, set);
}

void CardinalityEstimator::ProcessDenominatorEdge(
  FilterInfoWithTotalDomains& edge, JoinRelationSet& requested_set,
  DenominatorState& state) {
  auto edge_kind =
    ClassifyDenominatorEdge(edge, state.applied_equivalence_groups);
  if (DenominatorSubgraphComplete(state, requested_set)) {
    auto& complete_subgraph = state.subgraphs.at(0);
    ApplyCompositeJoinPairCaps(complete_subgraph.denom,
                               *complete_subgraph.relations, state);
    if (edge_kind == DenominatorEdgeKind::REDUNDANT_TRANSITIVE_EQUALITY) {
      return;
    }
    if (CanIncrementExistingJoin(edge_kind) &&
        ApplyJoinIncrement(complete_subgraph.denom, edge,
                           *complete_subgraph.relations, state)) {
      return;
    }
    if (edge.HasReliableDistinctCount()) {
      state.unused_edge_tdoms.insert(edge.GetReliableDistinctCount());
    }
    return;
  }

  auto equality_class_index = edge.GetPredicate().GetEqualityClassIndex();
  if (equality_class_index.IsValid()) {
    state.applied_equivalence_groups.insert(equality_class_index.GetIndex());
  }
  RegisterCompositeJoinPair(edge, state);

  auto edge_left_set = GetEdgeEndpoint(edge, set_manager, true);
  auto edge_right_set = GetEdgeEndpoint(edge, set_manager, false);
  if (!edge_left_set || !edge_right_set) {
    return;
  }

  const auto subgraph_connections =
    SubgraphsConnectedByEdge(*edge_left_set, *edge_right_set, state.subgraphs);
  if (subgraph_connections.empty()) {
    CreateDenominatorSubgraph(edge, *edge_left_set, *edge_right_set, state);
  } else if (subgraph_connections.size() == 1) {
    ExtendDenominatorSubgraph(subgraph_connections.at(0), edge, *edge_left_set,
                              *edge_right_set,
                              CanIncrementExistingJoin(edge_kind), state);
  } else if (subgraph_connections.size() == 2) {
    MergeDenominatorSubgraphs(subgraph_connections, edge, state);
  }
}

void CardinalityEstimator::CreateDenominatorSubgraph(
  FilterInfoWithTotalDomains& edge, JoinRelationSet& edge_left_set,
  JoinRelationSet& edge_right_set, DenominatorState& state) {
  auto left_subgraph = Subgraph2Denominator();
  auto right_subgraph = Subgraph2Denominator();
  left_subgraph.relations = &edge_left_set;
  left_subgraph.numerator_relations = &edge_left_set;
  right_subgraph.relations = &edge_right_set;
  right_subgraph.numerator_relations = &edge_right_set;
  auto& numerator_relations =
    UpdateNumeratorRelations(left_subgraph, right_subgraph, edge);
  auto denom = CalculateUpdatedDenom(left_subgraph, right_subgraph, edge);
  left_subgraph.numerator_relations = &numerator_relations;
  left_subgraph.relations = &set_manager.Union(edge_left_set, edge_right_set);
  left_subgraph.denom = denom;
  ApplyCompositeJoinPairCaps(left_subgraph.denom, *left_subgraph.relations,
                             state);
  state.subgraphs.push_back(left_subgraph);
}

void CardinalityEstimator::ExtendDenominatorSubgraph(
  idx_t subgraph_index, FilterInfoWithTotalDomains& edge,
  JoinRelationSet& edge_left_set, JoinRelationSet& edge_right_set,
  bool can_increment_existing_join, DenominatorState& state) {
  auto left_subgraph = &state.subgraphs.at(subgraph_index);
  auto right_subgraph = Subgraph2Denominator();
  right_subgraph.relations = &edge_right_set;
  right_subgraph.numerator_relations = &edge_right_set;
  if (JoinRelationSet::IsSubset(*left_subgraph->relations,
                                *right_subgraph.relations)) {
    right_subgraph.relations = &edge_left_set;
    right_subgraph.numerator_relations = &edge_left_set;
  }

  if (JoinRelationSet::IsSubset(*left_subgraph->relations, edge_left_set) &&
      JoinRelationSet::IsSubset(*left_subgraph->relations, edge_right_set)) {
    if (can_increment_existing_join) {
      ApplyJoinIncrement(left_subgraph->denom, edge, *left_subgraph->relations,
                         state);
    }
    ApplyCompositeJoinPairCaps(left_subgraph->denom, *left_subgraph->relations,
                               state);
    return;
  }

  auto& numerator_relations =
    UpdateNumeratorRelations(*left_subgraph, right_subgraph, edge);
  auto denom = CalculateUpdatedDenom(*left_subgraph, right_subgraph, edge);
  left_subgraph->numerator_relations = &numerator_relations;
  left_subgraph->relations =
    &set_manager.Union(*left_subgraph->relations, *right_subgraph.relations);
  left_subgraph->denom = denom;
  ApplyCompositeJoinPairCaps(left_subgraph->denom, *left_subgraph->relations,
                             state);
}

void CardinalityEstimator::MergeDenominatorSubgraphs(
  std::span<const idx_t> subgraph_connections, FilterInfoWithTotalDomains& edge,
  DenominatorState& state) {
  D_ASSERT(subgraph_connections.size() == 2);
  D_ASSERT(subgraph_connections[0] < subgraph_connections[1]);
  auto subgraph_to_merge_into = &state.subgraphs.at(subgraph_connections[0]);
  auto subgraph_to_delete = &state.subgraphs.at(subgraph_connections[1]);
  auto& numerator_relations = UpdateNumeratorRelations(
    *subgraph_to_merge_into, *subgraph_to_delete, edge);
  auto denom =
    CalculateUpdatedDenom(*subgraph_to_merge_into, *subgraph_to_delete, edge);
  subgraph_to_merge_into->relations = &set_manager.Union(
    *subgraph_to_merge_into->relations, *subgraph_to_delete->relations);
  subgraph_to_merge_into->numerator_relations = &numerator_relations;
  subgraph_to_merge_into->denom = denom;
  ApplyCompositeJoinPairCaps(subgraph_to_merge_into->denom,
                             *subgraph_to_merge_into->relations, state);
  subgraph_to_delete->relations = nullptr;
  std::erase_if(state.subgraphs,
                [](Subgraph2Denominator& s) { return !s.relations; });
}

void CardinalityEstimator::MergeDisconnectedDenominatorSubgraphs(
  DenominatorState& state) {
  if (state.subgraphs.size() <= 1) {
    return;
  }
  auto final_subgraph = state.subgraphs.at(0);
  for (auto merge_with = state.subgraphs.begin() + 1;
       merge_with != state.subgraphs.end(); merge_with++) {
    D_ASSERT(final_subgraph.relations && merge_with->relations);
    final_subgraph.relations =
      &set_manager.Union(*final_subgraph.relations, *merge_with->relations);
    D_ASSERT(final_subgraph.numerator_relations &&
             merge_with->numerator_relations);
    final_subgraph.numerator_relations = &set_manager.Union(
      *final_subgraph.numerator_relations, *merge_with->numerator_relations);
    final_subgraph.denom *= merge_with->denom;
  }
  state.subgraphs.clear();
  state.subgraphs.push_back(final_subgraph);
}

void CardinalityEstimator::AddCrossProductRelations(JoinRelationSet& set,
                                                    DenominatorState& state) {
  if (state.subgraphs.empty()) {
    return;
  }
  auto& returning_subgraph = state.subgraphs.at(0);
  if (returning_subgraph.relations->count == set.count) {
    return;
  }
  auto& unconnected =
    set_manager.Difference(set, *returning_subgraph.relations);
  returning_subgraph.numerator_relations =
    &set_manager.Union(*returning_subgraph.numerator_relations, unconnected);
  returning_subgraph.relations =
    &set_manager.Union(*returning_subgraph.relations, unconnected);
}

DenomInfo CardinalityEstimator::CreateDenominatorResult(
  JoinRelationSet& set, DenominatorState& state) {
  auto denom_multiplier =
    1.0 + static_cast<double>(state.unused_edge_tdoms.size());
  MergeDisconnectedDenominatorSubgraphs(state);
  AddCrossProductRelations(set, state);

  if (state.subgraphs.empty() || state.subgraphs.at(0).denom == 0) {
    return DenomInfo(set, 1);
  }
  return DenomInfo(*state.subgraphs.at(0).numerator_relations,
                   state.subgraphs.at(0).denom * denom_multiplier);
}

DenomInfo CardinalityEstimator::GetDenominator(JoinRelationSet& set) {
  DenominatorState state;
  auto edges = GetEdges(this->state->relation_set_stats, set);
  for (auto& edge : edges) {
    ProcessDenominatorEdge(edge, set, state);
  }
  return CreateDenominatorResult(set, state);
}

// Cardinality is calculated using logic based on
// https://blobs.duckdb.org/papers/tom-ebergen-msc-thesis-join-order-optimization-with-almost-no-statistics.pdf
//
// The estimator starts with base relation cardinalities and divides by a
// denominator assembled from predicate domain groups. INNER equality predicates
// use transitive equality classes, composite same-pair equalities can apply an
// FK/PK cap, disconnected predicate subgraphs are merged by cross product, and
// LEFT/SEMI/ANTI joins adjust the numerator side according to their output
// semantics. Non-equality predicates still use a heuristic total-domain
// penalty.
template<>
double CardinalityEstimator::EstimateCardinalityWithSet(
  JoinRelationSet& new_set) {
  const auto [it, is_new] =
    state->relation_set_2_cardinality.try_emplace(new_set);
  auto& cardinality = it->second;
  if (is_new) {
    // can happen if a table has cardinality 0, or a tdom is set to 0
    auto denom = GetDenominator(new_set);
    // we pass numerator relations, because for semi and anti joins, we don't
    // want to include cardinalities of relations on the RHS of a semi/anti
    // join.
    cardinality = GetNumerator(denom.numerator_relations) / denom.denominator;
  }
  return ApplyOrFilterSelectivities(new_set, cardinality);
}

double CardinalityEstimator::ApplyOrFilterSelectivities(
  JoinRelationSet& new_set, double cardinality) const {
  for (auto& filter : state->or_filters) {
    if (JoinRelationSet::IsSubset(new_set, filter->set.get())) {
      cardinality *= RelationStatisticsHelper::DEFAULT_SELECTIVITY;
    }
  }
  return cardinality;
}

template<>
idx_t CardinalityEstimator::EstimateCardinalityWithSet(
  JoinRelationSet& new_set) {
  auto cardinality_as_double = EstimateCardinalityWithSet<double>(new_set);
  auto max = std::numeric_limits<idx_t>::max();
  if (cardinality_as_double >= (double)max) {
    return max;
  }
  return (idx_t)cardinality_as_double;
}

bool SortTdoms(const RelationsSetToStats& a, const RelationsSetToStats& b) {
  return a.domain_estimate.GetDistinctCount() >
         b.domain_estimate.GetDistinctCount();
}

void CardinalityEstimator::InitCardinalityEstimatorProps(
  optional_ptr<JoinRelationSet> set, RelationStats& stats) {
  D_ASSERT(stats.stats_initialized);
  D_ASSERT(set->count == 1);
  const auto cardinality = static_cast<double>(stats.cardinality);
  state->relation_set_2_cardinality[*set] = cardinality;
  const auto relation = set->relations[0].index;
  auto& of_each = state->relation_cardinality;
  of_each.resize(std::max<idx_t>(of_each.size(), relation + 1), 1);
  of_each[relation] = std::max(cardinality, 1.0);

  UpdateTotalDomains(set, stats);

  // sort relations from greatest tdom to lowest tdom.
  absl::c_sort(state->relation_set_stats, SortTdoms);
}

void CardinalityEstimator::UpdateTotalDomains(optional_ptr<JoinRelationSet> set,
                                              RelationStats& stats) {
  D_ASSERT(set->count == 1);
  auto relation_id = set->relations[0];
  //! Initialize the distinct count for all columns used in joins with the
  //! current relation.
  for (auto& relation_to_tdom : state->relation_set_stats) {
    for (const auto& binding : relation_to_tdom.equivalent_relations) {
      if (binding.table_index.index == relation_id.index &&
          binding.column_index < stats.columns.size()) {
        //! for every column used in a filter in the relation, get the distinct
        //! count via HLL, or assume it to be the cardinality
        relation_to_tdom.domain_estimate.Update(
          stats.columns[binding.column_index].distinct_count);
      }
    }
  }
}

// LCOV_EXCL_START

void CardinalityEstimator::AddRelationNamesToRelationStats(
  std::vector<RelationStats>& stats) {
#ifdef DEBUG
  for (auto& total_domain : state->relation_set_stats) {
    for (auto& binding : total_domain.equivalent_relations) {
      D_ASSERT(binding.table_index.index < stats.size());
      std::string column_name;
      if (binding.column_index <
          stats[binding.table_index.index].columns.size()) {
        column_name = stats[binding.table_index.index]
                        .columns[binding.column_index]
                        .name.GetIdentifierName();
      } else {
        column_name = "[unknown]";
      }
      total_domain.column_names.push_back(column_name);
    }
  }
#endif
}

// LCOV_EXCL_STOP

}  // namespace duckdb
