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

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/reference_map.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/execution/operator/scan/physical_column_data_scan.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"

namespace duckdb {

class RecursiveCTEState;
class RecursiveCTEMetrics;
struct RecursiveExecutorPool;
struct RecursiveCTEPipelineSchedulePlan;
class PhysicalColumnDataScan;
class Pipeline;
class PipelineExecutor;

class RecursiveCTEPartialKeySpec {
 public:
  RecursiveCTEPartialKeySpec(std::vector<idx_t> indices, idx_t full_key_count);

  const std::vector<idx_t>& Indices() const { return indices; }
  bool operator==(const RecursiveCTEPartialKeySpec& other) const = default;

 private:
  std::vector<idx_t> indices;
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
  using executor_cache_t =
    reference_map_t<Pipeline, std::vector<std::unique_ptr<PipelineExecutor>>>;
  friend class RecursiveCTEState;
  friend class RecursiveCTEMetrics;

 public:
  PhysicalRecursiveCTE(PhysicalPlan& physical_plan, Identifier ctename,
                       TableIndex table_index, std::vector<LogicalType> types,
                       bool union_all, PhysicalOperator& top,
                       PhysicalOperator& bottom, idx_t estimated_cardinality);
  ~PhysicalRecursiveCTE() override;

  Identifier ctename;
  TableIndex table_index;
  // Flag if recurring table is referenced, if not we do not copy ht into
  // ColumnDataCollection
  bool ref_recurring;
  bool union_all;
  bool using_key = false;
  std::shared_ptr<ColumnDataCollection> working_table;
  std::shared_ptr<MetaPipeline> recursive_meta_pipeline;

  //===--------------------------------------------------------------------===//
  // Additionally required for using-key recursive CTE to normal CTE.
  //===--------------------------------------------------------------------===//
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
  void ClearStates() override;

  std::vector<std::reference_wrapper<const PhysicalOperator>> GetSources()
    const override;

 private:
  void ExecuteRecursivePipelines(ExecutionContext& context) const;
  idx_t NextMetricsInvocation() const;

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
                                TableIndex cte_index);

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
  SourceResultType GetDataFromState(DataChunk& chunk,
                                    OperatorSourceInput& input,
                                    RecursiveCTEState& recursive_state) const;
};

}  // namespace duckdb
