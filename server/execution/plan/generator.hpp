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

#include <ranges>
#include <span>
#include <vector>

#include "iresearch/io/buffer/session_memory.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/catalog/oid.hpp"
#include "server/execution/cte/cte.hpp"
#include "server/execution/operator.hpp"
#include "server/parser/group_by_node.hpp"
#include "server/planner/operator/join_side.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/tokens.hpp"

namespace duckdb {

struct BoundLimitNode;
class ClientContext;
class ColumnDataCollection;
class PipelineBroadcastExchange;
class PhysicalRecursiveCTEStateScan;
class RandomEngine;
class SampleOptions;

struct RecursiveCTEPlanningInfo {
  bool using_key = false;
  std::vector<idx_t> distinct_indices;
  std::vector<idx_t> payload_indices;
  std::vector<LogicalType> hash_key_types;
  std::vector<LogicalType> aggregate_types;
  std::vector<bool> key_requires_normalization;
  std::vector<std::reference_wrapper<PhysicalRecursiveCTEStateScan>>
    state_scans;
};

class PhysicalPlan {
 public:
  explicit PhysicalPlan(std::shared_ptr<SessionMemory> memory_p)
    : memory(std::move(memory_p)), arena(memory->allocator) {}

  ~PhysicalPlan() {
    // Call the destructor of each physical operator.
    for (auto& op : ops) {
      auto& op_ref = op.get();
      op_ref.~PhysicalOperator();
    }
  }

 public:
  template<typename T, typename... ARGS>
  PhysicalOperator& Make(ARGS&&... args) {
    static_assert(std::is_base_of_v<PhysicalOperator, T>,
                  "T must be a physical operator");
    auto ptr = arena.Make<T>(*this, std::forward<ARGS>(args)...);
    ops.push_back(*ptr);
    return *ptr;
  }

  PhysicalOperator& Root() {
    D_ASSERT(root);
    return *root;
  }
  void SetRoot(PhysicalOperator& op) { root = op; }
  void ClearStates() {
    for (auto& op : std::views::reverse(ops)) {
      op.get().ClearStates();
    }
  }
  //! Get a reference to the arena.
  ArenaAllocator& ArenaRef() { return arena; }

  void AddSample(SampleOptions& sample);
  void SeedSamples(RandomEngine& random);
  bool IsParallelUnsafe() const noexcept { return parallel_unsafe; }
  void SetParallelUnsafe() noexcept { parallel_unsafe = true; }
  //! The tables whose indexes the plan fills, also those that a transaction is
  //! adding when it runs
  std::span<const sdb::catalog::Oid> FilledTables() const noexcept {
    return filled_tables;
  }
  void Fills(sdb::catalog::Oid table) { filled_tables.push_back(table); }
  void Include(const PhysicalPlan& other);

 private:
  const std::shared_ptr<SessionMemory> memory;
  //! The arena allocator storing the physical operator memory.
  ArenaAllocator arena;
  //! References to the physical operators.
  std::vector<std::reference_wrapper<PhysicalOperator>> ops;
  std::vector<std::reference_wrapper<SampleOptions>> samples;
  std::vector<sdb::catalog::Oid> filled_tables;
  bool parallel_unsafe = false;
  //! The root of the physical plan.
  optional_ptr<PhysicalOperator> root;
};

//! The physical plan generator generates a physical execution plan from a
//! logical query plan.
class PhysicalPlanGenerator {
 public:
  explicit PhysicalPlanGenerator(ClientContext& context) : context(context) {}

  //! Recursive CTEs require at least one ChunkScan, referencing the
  //! working_table. This data structure is used to establish it.
  irs::containers::FlatHashMap<TableIndex,
                               std::shared_ptr<ColumnDataCollection>>
    recursive_cte_tables;
  //! Materialized CTEs that are executed through a streaming exchange
  irs::containers::FlatHashMap<TableIndex,
                               std::shared_ptr<PipelineBroadcastExchange>>
    materialized_cte_exchanges;
  //! Used to reference the recurring tables
  irs::containers::FlatHashMap<TableIndex,
                               std::shared_ptr<ColumnDataCollection>>
    recurring_cte_tables;
  //! Physical planning information for recursive CTE state references.
  irs::containers::NodeHashMap<TableIndex, RecursiveCTEPlanningInfo>
    recursive_cte_planning;
  //! Materialized CTE ids must be collected.
  irs::containers::FlatHashMap<
    TableIndex, std::vector<std::reference_wrapper<const PhysicalOperator>>>
    materialized_ctes;
  irs::containers::FlatHashMap<TableIndex, OrderPreservationType>
    materialized_cte_orders;
  std::vector<std::reference_wrapper<PhysicalCTE>> insertion_ordered_ctes;
  struct MaterializedCTEShape {
    bool definition_has_side_effects;
    bool definition_shares_rows;
    bool contains_recursive_cte;
  };
  irs::containers::FlatHashMap<TableIndex, MaterializedCTEShape>
    materialized_cte_shapes;
  //! Tracks whether we are planning the recursive member of a recursive CTE.
  idx_t planning_recursive_cte_depth = 0;

 public:
  //! Creates and returns the physical plan from the logical operator.
  //! Performs a verification pass.
  std::unique_ptr<PhysicalPlan> Plan(std::unique_ptr<LogicalOperator> logical);
  PhysicalOperator& CreatePlan(LogicalOperator& op);

  //! Whether or not we can (or should) use a batch-index based operator for
  //! executing the given sink
  static bool UseBatchIndex(ClientContext& context, PhysicalOperator& plan);
  //! Whether or not we should preserve insertion order for executing the given
  //! sink
  static bool PreserveInsertionOrder(ClientContext& context,
                                     PhysicalOperator& plan);
  //! The order preservation type of the given operator decided by recursively
  //! looking at its children
  static OrderPreservationType OrderPreservationRecursive(PhysicalOperator& op);
  //! Determine whether a child has a single value partitioning for the given
  //! expressions.
  static bool HasSingleValuePartitions(
    ClientContext& context,
    std::span<const std::unique_ptr<Expression>> partitions,
    PhysicalOperator& child, std::vector<column_t>& partition_columns);
  //! Make a physical operator in the physical plan.
  template<typename T, typename... ARGS>
  PhysicalOperator& Make(ARGS&&... args) {
    return physical_plan->Make<T>(std::forward<ARGS>(args)...);
  }

 public:
  //! Plans the copy without expanding op.file_path
  PhysicalOperator& CreatePlan(LogicalCopyToFile& op, PhysicalOperator& plan);

 protected:
  PhysicalOperator& CreatePlan(LogicalAggregate& op);
  PhysicalOperator& CreatePlan(LogicalAnyJoin& op);
  PhysicalOperator& CreatePlan(LogicalSpatialJoin& op);
  PhysicalOperator& CreatePlan(LogicalBuildIndex& op);
  PhysicalOperator& CreatePlan(LogicalColumnDataGet& op);
  PhysicalOperator& CreatePlan(LogicalCommand& op);
  PhysicalOperator& CreatePlan(LogicalComparisonJoin& op);
  PhysicalOperator& CreatePlan(LogicalCrossProduct& op);
  PhysicalOperator& CreatePlan(LogicalDelete& op);
  PhysicalOperator& CreatePlan(LogicalDummyScan& expr);
  PhysicalOperator& CreatePlan(LogicalEmptyResult& op);
  PhysicalOperator& CreatePlan(LogicalExpressionGet& op);
  PhysicalOperator& CreatePlan(LogicalFillTable& op);
  PhysicalOperator& CreatePlan(LogicalFilter& op);
  PhysicalOperator& CreatePlan(LogicalGet& op);
  PhysicalOperator& CreatePlan(LogicalIcebergFiles& op);
  PhysicalOperator& CreatePlan(LogicalLimit& op);
  PhysicalOperator& CreatePlan(LogicalLookupJoin& op);
  PhysicalOperator& CreatePlan(LogicalMergeInto& op);
  PhysicalOperator& CreatePlan(LogicalMergeWork& op);
  PhysicalOperator& CreatePlan(LogicalOrder& op);
  PhysicalOperator& CreatePlan(LogicalTopN& op);
  PhysicalOperator& CreatePlan(LogicalPositionalJoin& op);
  PhysicalOperator& CreatePlan(LogicalProjection& op);
  PhysicalOperator& CreatePlan(LogicalInsert& op);
  PhysicalOperator& CreatePlan(LogicalCopyToFile& op);
  PhysicalOperator& CreatePlan(LogicalExplain& op);
  PhysicalOperator& CreatePlan(LogicalSetOperation& op);
  PhysicalOperator& CreatePlan(LogicalUpdate& op);
  PhysicalOperator& CreatePlan(LogicalPrepare& expr);
  PhysicalOperator& CreatePlan(LogicalWindow& expr);
  PhysicalOperator& CreatePlan(LogicalExecute& op);
  PhysicalOperator& CreatePlan(LogicalPragma& op);
  PhysicalOperator& CreatePlan(LogicalSample& op);
  PhysicalOperator& CreatePlan(LogicalSecureView& op);
  PhysicalOperator& CreatePlan(LogicalSet& op);
  PhysicalOperator& CreatePlan(LogicalReset& op);
  PhysicalOperator& CreatePlan(LogicalUnnest& op);
  PhysicalOperator& CreatePlan(LogicalRecursiveCTE& op);
  PhysicalOperator& CreatePlan(LogicalMaterializedCTE& op);
  PhysicalOperator& CreatePlan(LogicalCTERef& op);
  PhysicalOperator& CreatePlan(LogicalPivot& op);

  PhysicalOperator& PlanAsOfJoin(LogicalComparisonJoin& op);
  PhysicalOperator& PlanComparisonJoin(LogicalComparisonJoin& op);
  //! Pruning projection maps lifted off a join whose physical operator emits
  //! full input widths
  struct PrunedJoinProjection {
    bool active = false;
    bool expanded_left = false;
    bool expanded_right = false;
    std::vector<ProjectionIndex> left_map;
    std::vector<ProjectionIndex> right_map;
    std::vector<LogicalType> original_types;
  };
  PrunedJoinProjection ExtractPrunedJoinProjection(
    LogicalJoin& op, const PhysicalOperator& left,
    const PhysicalOperator& right, bool expand_left, bool expand_right);
  PhysicalOperator& RestorePrunedJoinProjection(LogicalJoin& op,
                                                PhysicalOperator& join,
                                                PrunedJoinProjection info);
  PhysicalOperator& ExtractAggregateExpressions(
    PhysicalOperator& child, std::span<std::unique_ptr<Expression>> expressions,
    std::span<std::unique_ptr<Expression>> groups);

 private:
  ClientContext& context;
  std::unique_ptr<PhysicalPlan> physical_plan;
  reference_set_t<const PhysicalOperator> non_repeatable_operators;
  bool subtree_has_side_effects = false;

 private:
  PhysicalOperator& CreatePlanInternal(LogicalOperator& op);
  PhysicalOperator& ResolveAndPlan(std::unique_ptr<LogicalOperator> logical);
  std::unique_ptr<PhysicalPlan> PlanInternal(LogicalOperator& logical);
  void DropUnusedCTEOrders();
  bool PreserveInsertionOrder(PhysicalOperator& plan) {
    return PreserveInsertionOrder(context, plan);
  }
  bool UseBatchIndex(PhysicalOperator& plan) {
    return UseBatchIndex(context, plan);
  }
  optional_ptr<PhysicalOperator> TryConsumeTopN(
    LogicalOperator& child, idx_t order_count,
    std::span<const ProjectionIndex> projection_map,
    const BoundLimitNode& limit, const BoundLimitNode& offset);
  optional_ptr<PhysicalOperator> PlanAsOfLoopJoin(LogicalComparisonJoin& op,
                                                  PhysicalOperator& probe,
                                                  PhysicalOperator& build,
                                                  idx_t asof_idx,
                                                  idx_t join_cardinality);
  optional_ptr<PhysicalOperator> PlanAsOfInequalityJoin(
    LogicalComparisonJoin& op, PhysicalOperator& probe, PhysicalOperator& build,
    const idx_t lhs_cardinality, const idx_t rhs_cardinality);
};

}  // namespace duckdb
