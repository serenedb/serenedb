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

#include "server/optimizer/join_order/plan_enumerator.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

#include <ranges>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/optimizer/join_order/join_node.hpp"
#include "server/optimizer/join_order/query_graph_manager.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

PlanEnumerator::PlanEnumerator(QueryGraphManager& query_graph_manager,
                               CostModel& cost_model,
                               const QueryGraphEdges& query_graph)
  : query_graph(query_graph),
    query_graph_manager(query_graph_manager),
    cost_model(cost_model) {}

const reference_map_t<JoinRelationSet, std::unique_ptr<DPJoinNode>>&
PlanEnumerator::GetPlans() const {
  return plans;
}

const std::vector<std::reference_wrapper<NeighborInfo>>&
PlanEnumerator::GetConnections(JoinRelationSet& left, JoinRelationSet& right) {
  auto [entry, inserted] = connection_cache[left].try_emplace(right);
  if (inserted) {
    entry->second = query_graph.GetConnections(left, right);
  }
  return entry->second;
}

const std::vector<std::reference_wrapper<JoinRelationSet>>&
PlanEnumerator::GetAllNeighborRelationSets(
  const std::vector<RelationIndex>& neighbors) {
  SDB_ASSERT(absl::c_is_sorted(neighbors));
  auto& set_manager = query_graph_manager.set_manager;
  auto [entry, inserted] =
    neighbor_set_cache.try_emplace(&set_manager.GetJoinRelation(neighbors));
  auto& subsets = entry->second;
  if (!inserted) {
    return subsets;
  }

  const auto count = (idx_t{1} << neighbors.size()) - 1;
  subsets.reserve(count);
  for (const auto neighbor : neighbors) {
    subsets.push_back(set_manager.GetJoinRelation(neighbor));
  }
  for (idx_t i = 0; i < subsets.size(); i++) {
    auto& subset = subsets[i].get();
    const auto greater =
      absl::c_upper_bound(neighbors, subset.relations[subset.count - 1]);
    for (auto next = static_cast<idx_t>(greater - neighbors.begin());
         next < neighbors.size(); next++) {
      subsets.push_back(set_manager.Union(subset, subsets[next]));
    }
  }
  SDB_ASSERT(subsets.size() == count);
  return subsets;
}

//! Create a new JoinTree node by joining together two previous JoinTree nodes
std::unique_ptr<DPJoinNode> PlanEnumerator::CreateJoinTree(
  JoinRelationSet& set,
  const std::vector<std::reference_wrapper<NeighborInfo>>& possible_connections,
  DPJoinNode& left, DPJoinNode& right) {
  // FIXME: should consider different join algorithms, should we pick a join
  // algorithm here as well? (probably)
  std::vector<std::reference_wrapper<NeighborInfo>> applicable_connections;
  struct JoinCandidate {
    optional_ptr<JoinOrderOperator> join_operator;
    std::vector<std::reference_wrapper<JoinPredicate>> predicates;
    bool generated_cross_product = false;
    idx_t priority = 0;
  };
  std::vector<JoinCandidate> candidates;
  for (auto& connection_ref : possible_connections) {
    auto& connection = connection_ref.get();
    if (!query_graph_manager.IsConnectionApplicable(connection, left.set,
                                                    right.set)) {
      continue;
    }
    applicable_connections.push_back(connection);
    optional_ptr<JoinCandidate> candidate;
    for (auto& entry : candidates) {
      if (entry.join_operator == connection.join_operator &&
          entry.generated_cross_product == connection.generated_cross_product) {
        candidate = entry;
        break;
      }
    }
    if (!candidate) {
      candidates.emplace_back();
      candidate = candidates.back();
      candidate->join_operator = connection.join_operator;
      candidate->generated_cross_product = connection.generated_cross_product;
    }
    candidate->predicates.insert(candidate->predicates.end(),
                                 connection.predicates.begin(),
                                 connection.predicates.end());
    idx_t priority = 0;
    if (!connection.predicates.empty()) {
      priority = 3;
    } else if (connection.join_operator) {
      priority = 2;
    } else if (connection.generated_cross_product) {
      priority = 1;
    }
    candidate->priority = std::max(candidate->priority, priority);
  }
  if (applicable_connections.empty()) {
    return nullptr;
  }
  optional_ptr<JoinCandidate> best_candidate;
  for (auto& candidate : candidates) {
    if (!query_graph_manager.IsJoinOrderCandidate(
          candidate.join_operator, candidate.generated_cross_product, left.set,
          right.set)) {
      continue;
    }
    if (!best_candidate || candidate.priority > best_candidate->priority) {
      best_candidate = candidate;
    }
  }
  if (!best_candidate) {
    return nullptr;
  }
  auto cost = cost_model.ComputeCost(left, right, set, applicable_connections);
  auto result = std::make_unique<DPJoinNode>(
    set, best_candidate->join_operator, std::move(best_candidate->predicates),
    best_candidate->generated_cross_product, left.set, right.set, cost);
  result->cardinality =
    cost_model.GetCardinalityEstimator().EstimateCardinalityWithSet<idx_t>(set);
  return result;
}

optional_ptr<DPJoinNode> PlanEnumerator::EmitPair(
  JoinRelationSet& left, JoinRelationSet& right,
  const std::vector<std::reference_wrapper<NeighborInfo>>& info) {
  // get the left and right join plans
  auto left_plan = plans.find(left);
  auto right_plan = plans.find(right);
  if (left_plan == plans.end() || right_plan == plans.end()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("No left or right plan: internal error in join order optimizer"));
  }
  auto& new_set = query_graph_manager.set_manager.Union(left, right);
  // create the join tree based on combining the two plans
  auto new_plan =
    CreateJoinTree(new_set, info, *left_plan->second, *right_plan->second);
  if (!new_plan) {
    return nullptr;
  }
  // check if this plan is the optimal plan we found for this set of relations
  auto entry = plans.find(new_set);
  auto new_cost = new_plan->cost;
  double old_cost = NumericLimits<double>::Maximum();
  if (entry != plans.end()) {
    old_cost = entry->second->cost;
  }
  if (entry == plans.end() || new_cost < old_cost) {
    // the new plan costs less than the old plan. Update our DP table.
    plans[new_set] = std::move(new_plan);
    return plans[new_set].get();
  }
  // Tiebreaker for equal-cost plans: needed for LEFT JOINs,
  // because all orderings preserve the LHS cardinality and always tie.
  // This tiebreaker causes less joins to be flipped from LEFT to RIGHT
  // later by the BuildProbeSideOptimizer, and we strongly prefer LEFT
  if (new_cost == old_cost) {
    auto new_right_cardinality = right_plan->second->cardinality;
    auto existing_right = plans.find(entry->second->right_set);
    if (existing_right != plans.end()) {
      auto old_right_cardinality = existing_right->second->cardinality;
      if (new_right_cardinality > old_right_cardinality) {
        plans[new_set] = std::move(new_plan);
        return plans[new_set].get();
      }
    }
  }
  // Create join node from the plan currently in the DP table.
  return entry->second.get();
}

bool PlanEnumerator::TryEmitPair(
  JoinRelationSet& left, JoinRelationSet& right,
  const std::vector<std::reference_wrapper<NeighborInfo>>& info) {
  pairs++;
  // If a full plan is created, it's possible a node in the plan gets updated.
  // When this happens, make sure you keep emitting pairs until you emit another
  // final plan. Another final plan is guaranteed to be produced because of our
  // symmetry guarantees.
  if (pairs >= 10000) {
    // when the amount of pairs gets too large we exit the dynamic programming
    // and resort to a greedy algorithm
    // FIXME: simple heuristic currently
    // at 10K pairs stop searching exactly and switch to heuristic
    return false;
  }
  EmitPair(left, right, info);
  return true;
}

bool PlanEnumerator::EmitCSG(JoinRelationSet& node) {
  const auto num_relations =
    query_graph_manager.relation_manager.NumRelations();
  if (node.count == num_relations) {
    return true;
  }
  // create the exclusion set as everything inside the subgraph AND anything
  // with members BELOW it
  irs::DynamicBitset exclusion_set{num_relations};
  for (idx_t i = 0; i < node.relations[0].index; i++) {
    exclusion_set.set(i);
  }
  for (idx_t i = 0; i < node.count; i++) {
    exclusion_set.set(node.relations[i].index);
  }
  // find the neighbors given this exclusion set
  const auto neighbors = query_graph.GetNeighbors(node, exclusion_set);

  // Dphyp paper missing this.
  // Because we are traversing in reverse order, we need to add neighbors whose
  // number is smaller than the current node to exclusion_set This avoids
  // duplicated enumeration
  for (const auto neighbor : neighbors) {
    exclusion_set.set(neighbor.index);
  }

  for (const auto neighbor : std::views::reverse(neighbors)) {
    // since the GetNeighbors only returns the smallest element in a list, the
    // entry might not be connected to (only!) this neighbor,  hence we have to
    // do a connectedness check before we can emit it
    auto& neighbor_relation =
      query_graph_manager.set_manager.GetJoinRelation(neighbor);
    auto& connections = GetConnections(node, neighbor_relation);
    if (!connections.empty()) {
      if (!TryEmitPair(node, neighbor_relation, connections)) {
        return false;
      }
    }

    if (!EnumerateCmpRecursive(node, neighbor_relation, exclusion_set)) {
      return false;
    }

    exclusion_set.unset(neighbor.index);
  }
  return true;
}

bool PlanEnumerator::EnumerateCmpRecursive(JoinRelationSet& left,
                                           JoinRelationSet& right,
                                           irs::DynamicBitset& exclusion_set) {
  // get the neighbors of the second relation under the exclusion set
  const auto neighbors = query_graph.GetNeighbors(right, exclusion_set);
  if (neighbors.empty()) {
    return true;
  }

  auto& all_subset = GetAllNeighborRelationSets(neighbors);
  std::vector<std::reference_wrapper<JoinRelationSet>> union_sets;
  union_sets.reserve(all_subset.size());
  for (auto& neighbor : all_subset) {
    // emit the combinations of this node and its neighbors
    auto& combined_set =
      query_graph_manager.set_manager.Union(right, neighbor.get());
    // If combined_set.count == right.count, This means we found a neighbor that
    // has been present before This means we didn't set exclusion_set correctly.
    D_ASSERT(combined_set.count > right.count);
    if (plans.find(combined_set) != plans.end()) {
      auto& connections = GetConnections(left, combined_set);
      if (!connections.empty()) {
        if (!TryEmitPair(left, combined_set, connections)) {
          return false;
        }
      }
    }
    union_sets.push_back(combined_set);
  }

  for (const auto neighbor : neighbors) {
    exclusion_set.set(neighbor.index);
  }
  const absl::Cleanup restore = [&] {
    for (const auto neighbor : neighbors) {
      exclusion_set.unset(neighbor.index);
    }
  };

  // recursively enumerate the sets
  for (idx_t i = 0; i < union_sets.size(); i++) {
    if (!EnumerateCmpRecursive(left, union_sets[i], exclusion_set)) {
      return false;
    }
  }
  return true;
}

bool PlanEnumerator::EnumerateCSGRecursive(JoinRelationSet& node,
                                           irs::DynamicBitset& exclusion_set) {
  // find neighbors of S under the exclusion set
  const auto neighbors = query_graph.GetNeighbors(node, exclusion_set);
  if (neighbors.empty()) {
    return true;
  }

  auto& all_subset = GetAllNeighborRelationSets(neighbors);
  std::vector<std::reference_wrapper<JoinRelationSet>> union_sets;
  union_sets.reserve(all_subset.size());
  for (auto& neighbor : all_subset) {
    // emit the combinations of this node and its neighbors
    auto& new_set = query_graph_manager.set_manager.Union(node, neighbor.get());
    D_ASSERT(new_set.count > node.count);
    if (plans.find(new_set) != plans.end()) {
      if (!EmitCSG(new_set)) {
        return false;
      }
    }
    union_sets.push_back(new_set);
  }

  for (const auto neighbor : neighbors) {
    exclusion_set.set(neighbor.index);
  }
  const absl::Cleanup restore = [&] {
    for (const auto neighbor : neighbors) {
      exclusion_set.unset(neighbor.index);
    }
  };

  // recursively enumerate the sets
  for (idx_t i = 0; i < union_sets.size(); i++) {
    if (!EnumerateCSGRecursive(union_sets[i], exclusion_set)) {
      return false;
    }
  }
  return true;
}

bool PlanEnumerator::SolveJoinOrderExactly() {
  // now we perform the actual dynamic programming to compute the final result
  // we enumerate over all the possible pairs in the neighborhood
  const auto num_relations =
    query_graph_manager.relation_manager.NumRelations();
  irs::DynamicBitset exclusion_set{num_relations};
  for (idx_t i = 0; i < num_relations; i++) {
    exclusion_set.set(i);
  }
  for (idx_t i = num_relations; i > 0; i--) {
    // for every node in the set, we consider it as the start node once
    auto& start_node =
      query_graph_manager.set_manager.GetJoinRelation(RelationIndex(i - 1));
    // emit the start node
    if (!EmitCSG(start_node)) {
      return false;
    }
    // then we recursively search for neighbors that do not belong to the banned
    // entries
    if (!EnumerateCSGRecursive(start_node, exclusion_set)) {
      return false;
    }
    exclusion_set.unset(i - 1);
  }
  return true;
}

bool PlanEnumerator::SolveJoinOrderApproximately() {
  // at this point, we exited the dynamic programming but did not compute the
  // final join order because it took too long instead, we use a greedy
  // heuristic to obtain a join ordering now we use Greedy Operator Ordering to
  // construct the result tree first we start out with all the base relations
  // (the to-be-joined relations)
  std::vector<std::reference_wrapper<JoinRelationSet>>
    join_relations;  // T in the paper
  for (idx_t i = 0; i < query_graph_manager.relation_manager.NumRelations();
       i++) {
    join_relations.push_back(
      query_graph_manager.set_manager.GetJoinRelation(RelationIndex(i)));
  }
  struct PairCost {
    bool connected = false;
    double cost = 0;
  };
  struct PairHash {
    size_t operator()(const std::pair<const JoinRelationSet*,
                                      const JoinRelationSet*>& key) const {
      return CombineHash(Hash(reinterpret_cast<uintptr_t>(key.first)),
                         Hash(reinterpret_cast<uintptr_t>(key.second)));
    }
  };
  irs::containers::FlatHashMap<
    std::pair<const JoinRelationSet*, const JoinRelationSet*>, PairCost,
    PairHash>
    pair_costs;
  while (join_relations.size() > 1) {
    // now in every step of the algorithm, we greedily pick the join between the
    // to-be-joined relations that has the smallest cost. This is O(r^2) per
    // step, and every step will reduce the total amount of relations
    // to-be-joined by 1, so the total cost is O(r^3) in the amount of relations
    // long is needed to prevent clang-tidy complaints. (idx_t) cannot be added
    // to an iterator position because it is unsigned.
    idx_t best_left = 0, best_right = 0;
    bool found_connection = false;
    double best_cost = NumericLimits<double>::Maximum();
    for (idx_t i = 0; i < join_relations.size(); i++) {
      query_graph_manager.context.InterruptCheck();
      auto left = join_relations[i];
      for (idx_t j = i + 1; j < join_relations.size(); j++) {
        auto right = join_relations[j];
        auto key = std::make_pair(&left.get(), &right.get());
        auto entry = pair_costs.find(key);
        if (entry == pair_costs.end()) {
          PairCost pair_cost;
          // check if we can connect these two relations
          auto& connection = GetConnections(left, right);
          if (!connection.empty()) {
            // we can check the cost of this connection
            auto node = EmitPair(left, right, connection);
            if (node) {
              pair_cost.connected = true;
              pair_cost.cost = node->cost;
            }
          }
          entry = pair_costs.emplace(key, pair_cost).first;
        }
        if (!entry->second.connected) {
          continue;
        }
        if (!found_connection || entry->second.cost < best_cost) {
          // best pair found so far
          found_connection = true;
          best_cost = entry->second.cost;
          best_left = i;
          best_right = j;
        }
      }
    }
    if (!found_connection) {
      if (ActivateRequiredCrossProducts()) {
        pair_costs.clear();
        continue;
      }
      // Optimizer-introduced cross products are valid only inside an inner-join
      // companion set (Section 6.2).
      for (idx_t i = 0; i < join_relations.size(); i++) {
        auto& left = join_relations[i].get();
        for (idx_t j = i + 1; j < join_relations.size(); j++) {
          auto& right = join_relations[j].get();
          if (!query_graph_manager.CanCreateCrossProduct(left, right)) {
            continue;
          }
          auto left_plan = plans.find(left);
          auto right_plan = plans.find(right);
          D_ASSERT(left_plan != plans.end() && right_plan != plans.end());
          auto cost = left_plan->second->cost + right_plan->second->cost;
          if (!found_connection || cost < best_cost) {
            found_connection = true;
            best_cost = cost;
            best_left = i;
            best_right = j;
          }
        }
      }
      if (!found_connection) {
        return false;
      }
      auto& left = join_relations[best_left].get();
      auto& right = join_relations[best_right].get();
      // create a cross product edge (i.e. edge with empty filter) between these
      // two sets in the query graph
      query_graph_manager.CreateQueryGraphCrossProduct(left, right);
      connection_cache.clear();
      pair_costs.clear();
      // now emit the pair and continue with the algorithm
      auto& connections = GetConnections(left, right);
      D_ASSERT(!connections.empty());

      auto cross_product = EmitPair(left, right, connections);
      if (!cross_product) {
        return false;
      }
    }
    // now update the to-be-checked pairs
    // remove left and right, and add the combination

    // important to erase the biggest element first
    // if we erase the smallest element first the index of the biggest element
    // changes
    auto& new_set = query_graph_manager.set_manager.Union(
      join_relations.at(best_left).get(), join_relations.at(best_right).get());
    D_ASSERT(best_right > best_left);
    join_relations.erase(join_relations.begin() + (int64_t)best_right);
    join_relations.erase(join_relations.begin() + (int64_t)best_left);
    join_relations.push_back(new_set);
  }
  return true;
}

bool PlanEnumerator::HasCompletePlan() const {
  return plans.contains(query_graph_manager.GetTotalRelation());
}

bool PlanEnumerator::ActivateRequiredCrossProducts() {
  if (!query_graph_manager.ActivateRequiredCrossProducts()) {
    return false;
  }
  pairs = 0;
  connection_cache.clear();
  neighbor_set_cache.clear();
  return true;
}

bool PlanEnumerator::PlanUsesCrossProduct(const DPJoinNode& node) const {
  if (node.is_leaf) {
    return false;
  }
  if (node.generated_cross_product ||
      (node.join_operator &&
       node.join_operator->type == JoinOrderOperatorType::CROSS_PRODUCT)) {
    return true;
  }
  auto left = plans.find(node.left_set);
  auto right = plans.find(node.right_set);
  D_ASSERT(left != plans.end() && right != plans.end());
  return PlanUsesCrossProduct(*left->second) ||
         PlanUsesCrossProduct(*right->second);
}

void PlanEnumerator::InitLeafPlans() {
  // First we initialize each of the single-node plans with themselves and with
  // their cardinalities these are the leaf nodes of the join tree NOTE: we can
  // just use pointers to JoinRelationSet* here because the GetJoinRelation
  // function ensures that a unique combination of relations will have a unique
  // JoinRelationSet object. first initialize equivalent relations based on the
  // filters
  auto relation_stats = query_graph_manager.relation_manager.GetRelationStats();

  cost_model.GetCardinalityEstimator().InitEquivalentRelations();
  cost_model.GetCardinalityEstimator().AddRelationNamesToRelationStats(
    relation_stats);

  // then update the total domains based on the cardinalities of each relation.
  for (idx_t i = 0; i < relation_stats.size(); i++) {
    auto stats = relation_stats.at(i);
    auto& relation_set =
      query_graph_manager.set_manager.GetJoinRelation(RelationIndex(i));
    auto join_node = std::make_unique<DPJoinNode>(relation_set);
    join_node->cost = 0;
    join_node->cardinality = stats.cardinality;
    D_ASSERT(join_node->set.count == 1);
    plans[relation_set] = std::move(join_node);
    cost_model.GetCardinalityEstimator().InitCardinalityEstimatorProps(
      &relation_set, stats);
  }
}

// the plan enumeration is a straight implementation of the paper "Dynamic
// Programming Strikes Back" by Guido Moerkotte and Thomas Neumannn, see that
// paper for additional info/documentation bonus slides:
// https://db.in.tum.de/teaching/ws1415/queryopt/chapter3.pdf?lang=de
bool PlanEnumerator::SolveJoinOrder() {
  const bool force_no_cross_product =
    SDB_FAILURE_ARMED("force_no_cross_product");
  auto swap_to_approximate_threshold =
    Settings::Get<ApproximateJoinOrderThresholdSetting>(
      query_graph_manager.context);

  // first try to solve the join order exactly
  bool solved;
  if (query_graph_manager.relation_manager.NumRelations() >=
      swap_to_approximate_threshold) {
    solved = SolveJoinOrderApproximately();
  } else {
    auto completed_exactly = SolveJoinOrderExactly();
    if (completed_exactly && !HasCompletePlan() &&
        ActivateRequiredCrossProducts()) {
      completed_exactly = SolveJoinOrderExactly();
    }
    if (!completed_exactly || !HasCompletePlan()) {
      // Exact enumeration either reached its pair budget or could not connect
      // the graph.
      solved = SolveJoinOrderApproximately();
    } else {
      solved = true;
    }
  }

  // now the optimal join path should have been found
  // get it from the node
  auto final_plan = plans.find(query_graph_manager.GetTotalRelation());
  if (!solved) {
    if (force_no_cross_product && query_graph_manager.RequiresCrossProduct()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Query requires a cross-product, but "
                              "'force_no_cross_product' is armed"));
    }
    return false;
  }
  if (final_plan == plans.end()) {
    if (force_no_cross_product) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Query requires a cross-product, but "
                              "'force_no_cross_product' is armed"));
    }
    return false;
  }
  if (force_no_cross_product && PlanUsesCrossProduct(*final_plan->second)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Query requires a cross-product, but "
                            "'force_no_cross_product' is armed"));
  }
  return true;
}

}  // namespace duckdb
