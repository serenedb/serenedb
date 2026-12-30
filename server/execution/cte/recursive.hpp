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

#include "iresearch/utils/containers/reference_map.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/operator.hpp"
#include "server/execution/scan/column_data_scan.hpp"
#include "server/planner/expression/aggregate.hpp"

namespace duckdb {

class PhysicalRecursiveCTE;
class RecursiveCTEState;
class RecursiveCTEUnionState;
class RecursiveCTEKeyedState;
class RecursiveCTEMetrics;
struct RecursiveExecutorPool;
struct RecursiveCTEPipelineSchedulePlan;
struct RecursiveSchedulingContext;
class PhysicalColumnDataScan;
class Pipeline;
class InterruptState;

//! Result of driving one recursive epoch
enum class RecursiveEpochResult : uint8_t {
  COMPLETE,
  BLOCKED,
};

class RecursiveCTEPartialKeySpec {
 public:
  RecursiveCTEPartialKeySpec(std::vector<idx_t> indices, idx_t full_key_count);

  const std::vector<idx_t>& Indices() const { return indices; }
  bool operator==(const RecursiveCTEPartialKeySpec& other) const = default;

 private:
  std::vector<idx_t> indices;
};

//! How the recursion combines member rows with what it has already produced
enum class RecursiveCTEMode : uint8_t {
  //! Member rows are deduplicated against everything produced so far; new rows
  //! form the next frontier
  UNION,
  //! Every member row is a result row and part of the next frontier
  UNION_ALL,
  //! Member rows update per-key aggregate states; keys whose finalized payload
  //! changed form the next frontier
  KEY_UNION,
  //! Member rows update per-key aggregate states; every candidate is part of
  //! the next frontier
  KEY_UNION_ALL,
};

//! Properties of a USING KEY payload that follow from the plan; derived once
//! when the operator is built
struct RecursiveCTEKeyedProperties {
  //! Every payload aggregate combines and is order-independent, so workers may
  //! pre-aggregate fan-in locally
  bool can_preaggregate = false;
  //! A candidate row of a new key equals its finalized state row, so candidates
  //! can serve as the next frontier
  bool can_reuse_new_group_candidates = false;
  //! The same holds for keys whose payload changed, which needs plain keys and
  //! payloads without SQL comparisons
  bool can_reuse_changed_group_candidates = false;
  //! Some payload column compares through a SQL-level expression rather than by
  //! value
  bool has_payload_comparisons = false;
  //! Every aggregate result fits a fixed-width or string slot, so the commit
  //! can materialize the finalized values per group and reads consume them
  //! without invoking aggregate callbacks
  bool materialize_finalized_values = false;
  //! Per payload aggregate, the plain read of its finalized value from the
  //! state; an invalid read keeps a region slot
  std::vector<AggregateStateValueRead> state_projections;

  static RecursiveCTEKeyedProperties Derive(const PhysicalRecursiveCTE& op);
};

struct RecursiveCTEReferenceInfo {
  idx_t frontier_scans = 0;
  idx_t recurring_scans = 0;
  idx_t exact_key_probes = 0;
  idx_t partial_key_probes = 0;
  idx_t direct_probe_work_units = 0;

  bool HasReferences() const {
    return frontier_scans > 0 || recurring_scans > 0 || exact_key_probes > 0 ||
           partial_key_probes > 0;
  }
};

class PhysicalRecursiveCTE : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::RECURSIVE_CTE;
  friend class RecursiveCTEState;
  friend class RecursiveCTEUnionState;
  friend class RecursiveCTEKeyedState;
  friend class RecursiveCTEMetrics;

 public:
  PhysicalRecursiveCTE(PhysicalPlan& physical_plan, Identifier ctename,
                       TableIndex table_index, std::vector<LogicalType> types,
                       RecursiveCTEMode mode, PhysicalOperator& top,
                       PhysicalOperator& bottom, idx_t estimated_cardinality);
  ~PhysicalRecursiveCTE() override;

  Identifier ctename;
  TableIndex table_index;
  // Flag if recurring table is referenced, if not we do not copy ht into
  // ColumnDataCollection
  bool ref_recurring;
  RecursiveCTEMode mode;
  std::shared_ptr<ColumnDataCollection> working_table;
  std::shared_ptr<MetaPipeline> recursive_meta_pipeline;

  bool UsingKey() const {
    return mode == RecursiveCTEMode::KEY_UNION ||
           mode == RecursiveCTEMode::KEY_UNION_ALL;
  }
  bool UnionAll() const {
    return mode == RecursiveCTEMode::UNION_ALL ||
           mode == RecursiveCTEMode::KEY_UNION_ALL;
  }

  //===--------------------------------------------------------------------===//
  // Additionally required for using-key recursive CTE to normal CTE.
  //===--------------------------------------------------------------------===//
  //! Plan-time properties of the payload aggregates
  RecursiveCTEKeyedProperties keyed;
  // Contains the result of the key variant
  std::shared_ptr<ColumnDataCollection> recurring_table;
  // Contains the types of the payload and key columns.
  std::vector<LogicalType> payload_types, distinct_types, hash_key_types,
    aggregate_types, internal_types;
  // Contains the payload and key indices
  std::vector<idx_t> payload_idx, distinct_idx;
  // Contains the aggregates for the payload
  std::vector<std::unique_ptr<Expression>> payload_aggregates;
  // Contains physical collation normalizers and representative aggregate
  // indices for key columns
  std::vector<std::unique_ptr<Expression>> key_normalizers;
  std::vector<idx_t> key_representative_indices;
  // Contains SQL-level distinct comparisons for the finalized payload columns
  std::vector<std::unique_ptr<Expression>> payload_comparisons;
  //! Physical-only partial-key indexes required by direct recursive state
  //! probes.
  std::vector<RecursiveCTEPartialKeySpec> partial_key_index_specs;
  //! Physical recursive inputs inside the recursive member
  RecursiveCTEReferenceInfo recursive_references;
  //! Recursive table scans rebound to the current iteration input buffer
  std::vector<std::reference_wrapper<PhysicalColumnDataScan>> recursive_scans;
  //! Recursive meta-pipelines that are independent of the active recursive scan
  //! graph and can be materialized once
  reference_set_t<const MetaPipeline> invariant_meta_pipelines;
  //! Physical operators whose results cannot be retained across recursive
  //! iterations
  reference_set_t<const PhysicalOperator> non_repeatable_operators;

 public:
  // Source interface
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;
  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override;

  bool IsSource() const override { return true; }

  bool ParallelSource() const override { return parallel_source; }

 public:
  // Sink interface
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;

  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const override;
  void PrepareFinalize(ClientContext& context,
                       GlobalSinkState& sink_state) const override;

  bool IsSink() const override { return true; }

  bool ParallelSink() const override { return true; }

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

 public:
  void BuildPipelines(Pipeline& current, MetaPipeline& meta_pipeline) override;
  void ClearExecutorPool();
  void ClearStates() override;

  std::vector<std::reference_wrapper<const PhysicalOperator>> GetSources()
    const override;

 private:
  RecursiveEpochResult ExecuteRecursivePipelines(
    ExecutionContext& context, const InterruptState& interrupt_state) const;
  void StartRecursiveEpoch(
    ExecutionContext& context,
    const RecursiveCTEPipelineSchedulePlan& schedule_plan,
    const RecursiveSchedulingContext& scheduling_context,
    const InterruptState& interrupt_state) const;
  void FinishRecursiveEpoch() const;
  idx_t NextMetricsInvocation() const {
    return metrics_invocations.fetch_add(1) + 1;
  }

 private:
  mutable std::shared_ptr<RecursiveExecutorPool> shared_executor_pool;
  //! Immutable recursive projections of the generic pipeline schedule.
  std::unique_ptr<RecursiveCTEPipelineSchedulePlan> recursive_schedule_plan;
  std::unique_ptr<RecursiveCTEPipelineSchedulePlan>
    invariant_recursive_schedule_plan;
  mutable std::atomic<idx_t> metrics_invocations{0};
  bool parallel_source = false;
};

//! Scans the frozen USING KEY state during a recursive epoch.
class PhysicalRecursiveCTEStateScan : public PhysicalColumnDataScan {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::RECURSIVE_RECURRING_CTE_SCAN;

  PhysicalRecursiveCTEStateScan(PhysicalPlan& physical_plan,
                                std::vector<LogicalType> types,
                                idx_t estimated_cardinality,
                                TableIndex cte_index)
    : PhysicalColumnDataScan(physical_plan, std::move(types),
                             PhysicalOperatorType::RECURSIVE_RECURRING_CTE_SCAN,
                             estimated_cardinality, cte_index) {}

  optional_ptr<PhysicalRecursiveCTE> recursive_cte;
  std::vector<idx_t> distinct_idx;
  std::vector<idx_t> payload_idx;
  std::vector<LogicalType> hash_key_types;
  std::vector<LogicalType> aggregate_types;
  std::vector<bool> key_requires_normalization;
  std::vector<RecursiveCTEPartialKeySpec> partial_key_index_specs;

  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context,
    const OperatorPartitionInfo& partition_info) const override;
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;
  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override;

  bool IsSource() const override { return true; }

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

 private:
  SourceResultType GetDataFromState(
    DataChunk& chunk, OperatorSourceInput& input,
    RecursiveCTEKeyedState& recursive_state) const;
};

}  // namespace duckdb
