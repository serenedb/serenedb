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

#include <array>
#include <span>

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/types/hyperloglog.hpp"
#include "iresearch/execution/aggregate_hashtable.hpp"
#include "iresearch/execution/executor.hpp"
#include "iresearch/execution/operator/set/physical_recursive_cte.hpp"
#include "iresearch/parallel/pipeline_schedule.hpp"

namespace duckdb {

class Logger;
class RecursiveCTELocalState;
struct RecursiveCTEDistinctPartition;
struct RecursiveCTEKeyDeltaState;

struct RecursiveExecutorPool {
  absl::Mutex lock;
  PhysicalRecursiveCTE::executor_cache_t executors;
};

enum class RecursiveCTESourcePhase : uint8_t {
  INITIAL,
  SCANNING_UNION,
  ADVANCING_UNION,
  RECURSING_KEY,
  DRAINING_FINAL_KEY_STATE,
  FINISHED,
};

enum class RecursiveCTEPipelineMetricType : uint8_t {
  RECURSIVE,
  INVARIANT_BUILD,
  INVARIANT_CTE_MATERIALIZATION,
};

//! Epoch-stable secondary index over a proper subset of USING KEY columns.
class RecursiveCTEPartialKeyIndex {
 public:
  struct Entry {
    hash_t hash;
    data_ptr_t address;
    idx_t next;
  };

  RecursiveCTEPartialKeyIndex(Allocator& allocator,
                              std::span<const LogicalType> full_key_types,
                              std::vector<idx_t> key_indices);

  //! Key and address selections can differ when addresses have already been
  //! compacted.
  void AddGroups(DataChunk& full_keys, const SelectionVector& key_selection,
                 Vector& group_addresses,
                 const SelectionVector& address_selection, idx_t group_count);
  idx_t GetHead(hash_t hash) const;
  const Entry& GetEntry(idx_t entry_idx) const;
  idx_t Count() const;
  idx_t SizeInBytes() const;

  std::vector<idx_t> key_indices;

 private:
  void Resize(idx_t capacity);

  DataChunk partial_keys;
  DataChunk selected_keys;
  Vector hashes;
  std::vector<idx_t> heads;
  std::vector<Entry> entries;
};

struct RecursiveCTEScheduleStage {
  RecursiveCTEScheduleStage(PipelineScheduleStageType type_p,
                            Pipeline& pipeline_p, bool has_source_tasks_p,
                            RecursiveCTEPipelineMetricType metric_type_p,
                            bool is_invariant_build_p,
                            bool scans_invariant_source_p)
    : pipeline(pipeline_p),
      type(type_p),
      has_source_tasks(has_source_tasks_p),
      is_invariant_build(is_invariant_build_p),
      scans_invariant_source(scans_invariant_source_p),
      metric_type(metric_type_p),
      dependency_count(0) {}

  bool HasIndependentWork() const {
    return is_invariant_build || scans_invariant_source;
  }

  std::reference_wrapper<Pipeline> pipeline;
  PipelineScheduleStageType type;
  bool has_source_tasks;
  bool is_invariant_build;
  bool scans_invariant_source;
  bool sole_sink_producer = false;
  RecursiveCTEPipelineMetricType metric_type;
  std::vector<idx_t> dependents;
  idx_t dependency_count;
};

struct RecursiveCTESinkStages {
  explicit RecursiveCTESinkStages(Pipeline& pipeline_p)
    : pipeline(pipeline_p) {}

  std::reference_wrapper<Pipeline> pipeline;
  std::vector<idx_t> execute_stages;
  std::vector<std::vector<idx_t>> concurrent_stages;
};

struct RecursiveCTEPipelineSchedulePlan {
  std::vector<RecursiveCTEScheduleStage> stages;
  std::vector<RecursiveCTESinkStages> sinks;
  std::vector<std::reference_wrapper<Pipeline>>
    initialize_on_schedule_pipelines;
  idx_t execute_pipeline_count = 0;
  idx_t cte_scan_pipeline_count = 0;
  bool has_source_tasks = false;
  bool source_tasks_write_recursive_output = false;
};

struct RecursiveCTEMetricDistribution {
  static constexpr idx_t BIT_COUNT = sizeof(idx_t) * 8;
  static constexpr idx_t BUCKET_COUNT = BIT_COUNT + 1;

  void Add(idx_t value);
  idx_t MedianUpperBound() const;

  std::array<idx_t, BUCKET_COUNT> buckets{};
  idx_t count = 0;
  idx_t maximum = 0;
};

struct RecursiveCTEEpochMetrics {
  void RecordPipelineWorkers(idx_t workers);

  void Record(idx_t frontier_rows, idx_t workers, idx_t tasks, idx_t elapsed_us,
              idx_t frontier_storage_bytes, idx_t frontier_allocation_bytes);
  void RecordDirectProbeLookup(idx_t elapsed_ns);
  void RecordDirectProbeKeyGather(idx_t elapsed_ns);
  void RecordDirectProbePayloadFinalize(idx_t elapsed_ns);
  void RecordKeyedHashCommit(idx_t elapsed_ns);
  void RecordKeyPreaggregationClassification(idx_t elapsed_ns);
  void RecordKeyPreaggregation(idx_t candidate_rows, idx_t groups,
                               idx_t elapsed_ns);
  void RecordKeyPreaggregationCombine(idx_t elapsed_ns);
  void RecordLocalKeyPreaggregationClassification(idx_t elapsed_ns);
  void RecordLocalKeyPreaggregation(idx_t candidate_rows, idx_t groups,
                                    idx_t elapsed_ns);
  void RecordLocalKeyPreaggregationResidual(idx_t candidate_rows);
  void RecordPartialIndexMaintenance(idx_t elapsed_ns);
  void RecordKeyDelta(idx_t candidate_rows, idx_t touched_keys, idx_t new_keys,
                      idx_t changed_keys, idx_t elapsed_ns);
  void RecordRecurringScan(idx_t elapsed_ns);
  void RecordFinalStateDrain(idx_t elapsed_ns);
  void RecordDistinctGrouping(idx_t candidate_rows, idx_t inserted_rows,
                              idx_t elapsed_ns);
  void RecordPipelineExecution(RecursiveCTEPipelineMetricType metric_type,
                               idx_t elapsed_ns);

  //! Maximum scheduled worker count of one EXECUTE stage across this
  //! invocation.
  std::atomic<idx_t> max_pipeline_workers{1};
  RecursiveCTEMetricDistribution frontier_rows;
  RecursiveCTEMetricDistribution workers;
  RecursiveCTEMetricDistribution tasks;
  RecursiveCTEMetricDistribution elapsed_us;
  idx_t frontier_storage_byte_epochs = 0;
  idx_t peak_frontier_storage_bytes = 0;
  idx_t frontier_allocation_byte_epochs = 0;
  idx_t peak_frontier_allocation_bytes = 0;
  std::atomic<idx_t> direct_probe_lookup_work_ns{0};
  std::atomic<idx_t> direct_probe_key_gather_work_ns{0};
  std::atomic<idx_t> direct_probe_payload_finalize_work_ns{0};
  std::atomic<idx_t> keyed_hash_commit_work_ns{0};
  std::atomic<idx_t> key_preaggregation_classification_work_ns{0};
  std::atomic<idx_t> key_preaggregation_work_ns{0};
  std::atomic<idx_t> key_preaggregation_combine_work_ns{0};
  std::atomic<idx_t> key_preaggregation_candidate_rows{0};
  std::atomic<idx_t> key_preaggregation_groups{0};
  std::atomic<idx_t> local_key_preaggregation_classification_work_ns{0};
  std::atomic<idx_t> local_key_preaggregation_work_ns{0};
  std::atomic<idx_t> local_key_preaggregation_candidate_rows{0};
  std::atomic<idx_t> local_key_preaggregation_groups{0};
  std::atomic<idx_t> local_key_preaggregation_states{0};
  std::atomic<idx_t> local_key_preaggregation_residual_rows{0};
  std::atomic<idx_t> partial_index_maintenance_work_ns{0};
  std::atomic<idx_t> key_delta_work_ns{0};
  std::atomic<idx_t> key_delta_candidate_rows{0};
  std::atomic<idx_t> key_delta_touched_keys{0};
  std::atomic<idx_t> key_delta_new_keys{0};
  std::atomic<idx_t> key_delta_changed_keys{0};
  std::atomic<idx_t> key_delta_unchanged_keys{0};
  std::atomic<idx_t> recurring_scan_work_ns{0};
  std::atomic<idx_t> final_state_drain_work_ns{0};
  std::atomic<idx_t> distinct_grouping_work_ns{0};
  std::atomic<idx_t> distinct_candidate_rows{0};
  std::atomic<idx_t> distinct_inserted_rows{0};
  std::atomic<idx_t> recursive_pipeline_execute_work_ns{0};
  std::atomic<idx_t> invariant_build_execute_work_ns{0};
  std::atomic<idx_t> invariant_cte_materialization_execute_work_ns{0};
};

struct RecursiveCTELogIdentity {
  RecursiveCTELogIdentity(PhysicalOperatorType operator_type_p,
                          idx_t invocation_id_p)
    : operator_type(operator_type_p), invocation_id(invocation_id_p) {}

  PhysicalOperatorType operator_type;
  std::vector<std::pair<std::string, std::string>> operator_parameters;
  idx_t invocation_id;
};

class RecursiveCTEMetrics {
 public:
  RecursiveCTEMetrics(ClientContext& context, const PhysicalRecursiveCTE& op);

  bool Enabled() const { return enabled; }
  void RecordTasks(idx_t count);
  idx_t TaskCount() const;
  void RecordEpoch(idx_t workers, idx_t elapsed_us, idx_t frontier_rows,
                   idx_t frontier_chunks, idx_t scheduler_input_rows);
  void RecordSink(idx_t wait_ns, idx_t work_ns, idx_t rows);
  void RecordHashRows(idx_t rows);
  void RecordRecurringScanRows(idx_t rows);
  void RecordDirectProbeRows(idx_t rows);
  void RecordDirectProbeMatches(idx_t rows);
  void RecordPartialProbeChainVisits(idx_t count);
  void RecordPartialIndexBuild(idx_t elapsed_us);
  void RecordFinalStateRows(idx_t rows);
  void RecordRetainedBuild();
  void RecordRetainedCTEMaterialization();
  void RecordRetainedCTEReuse();
  void LogDistinctPromotion(idx_t partitions, idx_t migrated_rows,
                            idx_t elapsed_us) const;
  void Log(std::span<const std::unique_ptr<RecursiveCTEPartialKeyIndex>>
             partial_key_indexes) const;
  void LogEpochSummary(const RecursiveCTEEpochMetrics& epoch_metrics) const;

 private:
  std::unique_ptr<RecursiveCTELogIdentity> identity;
  std::shared_ptr<Logger> logger;
  bool enabled;
  idx_t epochs = 0;
  idx_t scheduled_workers = 0;
  std::atomic<idx_t> scheduled_tasks{0};
  idx_t elapsed_us = 0;
  idx_t frontier_rows = 0;
  idx_t frontier_chunks = 0;
  idx_t scheduler_input_rows = 0;
  std::atomic<idx_t> sink_wait_ns{0};
  std::atomic<idx_t> sink_work_ns{0};
  std::atomic<idx_t> sink_rows{0};
  std::atomic<idx_t> sink_calls{0};
  std::atomic<idx_t> hash_rows{0};
  std::atomic<idx_t> recurring_scan_rows{0};
  std::atomic<idx_t> direct_probe_rows{0};
  std::atomic<idx_t> direct_probe_matches{0};
  std::atomic<idx_t> partial_probe_chain_visits{0};
  idx_t partial_index_build_us = 0;
  idx_t final_state_rows = 0;
  idx_t retained_build_executions = 0;
  idx_t retained_cte_materializations = 0;
  idx_t retained_cte_reuses = 0;
};

class RecursiveCTESchedulerState {
 public:
  RecursiveCTESchedulerState(
    std::shared_ptr<RecursiveExecutorPool> executor_pool,
    bool allow_executor_reuse);
  ~RecursiveCTESchedulerState();

  void PrepareExecutorEntry(Pipeline& pipeline);
  void PrepareExecutors(Pipeline& pipeline, idx_t max_threads);
  std::vector<std::unique_ptr<PipelineExecutor>>& GetExecutors(
    Pipeline& pipeline);
  bool HasExecutorEntries() const;
  void ClearExecutors();
  void InitializeInlinePlan(const RecursiveCTEPipelineSchedulePlan& plan);
  idx_t ReadyStageCount() const;
  idx_t ReadyStage(idx_t index) const;
  void CompleteInlineStage(const RecursiveCTEPipelineSchedulePlan& plan,
                           idx_t stage_idx);
  void ClearOperatorResets();
  void ResetOperators(Pipeline& pipeline);

 private:
  std::shared_ptr<RecursiveExecutorPool> executor_pool;
  bool allow_executor_reuse;
  PhysicalRecursiveCTE::executor_cache_t cached_executors;
  std::vector<idx_t> remaining_schedule_dependencies;
  std::vector<idx_t> ready_schedule_stages;
  absl::Mutex operator_reset_lock;
  reference_set_t<PhysicalOperator> reset_operators;
};

//! The source state of a recursive CTE - tracks the rows emitted to estimate
//! the progress, as the number of recursive iterations is not known up front
class RecursiveCTEGlobalSourceState : public GlobalSourceState {
  friend class RecursiveCTEState;

 public:
  explicit RecursiveCTEGlobalSourceState(idx_t max_threads_p)
    : max_threads(max_threads_p) {}

  idx_t MaxThreads() override { return max_threads; }
  void StartIteration(idx_t row_count);
  void StartFinalDrain(idx_t row_count);
  void AddEmittedRows(idx_t row_count) {
    emitted_rows.fetch_add(row_count, std::memory_order_relaxed);
  }
  void Finish() { finished.store(true, std::memory_order_relaxed); }
  ProgressData GetProgress();

 private:
  std::atomic<idx_t> emitted_rows{0};
  //! Protects the iteration statistics, which are updated once per iteration
  absl::Mutex iteration_lock;
  std::atomic<bool> finished{false};
  //! Whether the final state of a USING KEY recursion is being emitted (its
  //! size is then known)
  bool draining = false;
  idx_t iterations = 0;
  //! Rows of the first, the current and the previous iteration
  idx_t anchor_rows = 0;
  idx_t iteration_rows = 0;
  idx_t previous_iteration_rows = 0;
  //! Rows emitted before the current iteration started
  idx_t iteration_start_rows = 0;
  MonotonicProgress progress;

  struct UnionChunk {
    idx_t chunk_index;
    idx_t segment_index;
    idx_t row_index;
  };

  const idx_t max_threads;
  ColumnDataParallelScanState union_scan;
  std::vector<UnionChunk> union_chunks;
  std::atomic<idx_t> next_union_chunk{0};
  RecursiveCTESourcePhase union_phase ABSL_GUARDED_BY(lock) =
    RecursiveCTESourcePhase::INITIAL;
  idx_t active_union_scans ABSL_GUARDED_BY(lock) = 0;
};

class RecursiveCTELocalSourceState : public LocalSourceState {
 public:
  ColumnDataLocalScanState scan_state;
  bool scanning = false;
};

class RecursiveCTEState : public GlobalSinkState {
 public:
  explicit RecursiveCTEState(ClientContext& context,
                             const PhysicalRecursiveCTE& op);
  ~RecursiveCTEState() override;

  SourceResultType GetData(ExecutionContext& context, DataChunk& chunk,
                           OperatorSourceInput& input);
  const ColumnDataCollection& CurrentInputTable() const;
  idx_t CurrentInputCount() const { return CurrentInputTable().Count(); }
  void InitializeSharedOutputAppend();
  void CommitUsingKeyUpdates();
  void PromoteDistinctState(ClientContext& context, idx_t partition_count);
  void RecordSinkMetrics(idx_t wait_ns, idx_t work_ns, idx_t rows);
  const RecursiveCTEPartialKeyIndex& GetPartialKeyIndex(
    std::span<const idx_t> key_indices) const;
  void AppendOutput(DataChunk& chunk);
  void CombineOutput(ColumnDataCollection& output);
  void RegisterLocalPreaggregation(
    std::unique_ptr<GroupedAggregateHashTable> local_ht, idx_t candidate_rows,
    idx_t classification_work_ns, idx_t preaggregation_work_ns);
  void SinkSerialDistinct(DataChunk& chunk,
                          RecursiveCTELocalState& local_state);
  void SinkDistinct(DataChunk& chunk, RecursiveCTELocalState& local_state,
                    bool emit_rows = true, bool record_sink_metrics = true);
  void FinalizeStateRows(RowOperationsState& row_state, Vector& addresses,
                         DataChunk& keys, DataChunk& aggregates,
                         DataChunk& result);
  void FinalizeAggregateRows(RowOperationsState& row_state, Vector& addresses,
                             DataChunk& aggregates, idx_t count);
  void AssembleStateRows(DataChunk& keys, DataChunk& aggregates,
                         DataChunk& result) const;

  const PhysicalRecursiveCTE& GetOperator() const { return op; }
  GroupedAggregateHashTable& GetHashTable() {
    D_ASSERT(ht);
    return *ht;
  }
  const GroupedAggregateHashTable& GetHashTable() const {
    D_ASSERT(ht);
    return *ht;
  }
  RecursiveCTEMetrics& GetMetrics() { return metrics; }
  const RecursiveCTEMetrics& GetMetrics() const { return metrics; }
  RecursiveCTEEpochMetrics& GetEpochMetrics() {
    D_ASSERT(epoch_metrics);
    return *epoch_metrics;
  }
  RecursiveCTESchedulerState& GetScheduler() { return scheduler; }
  const RecursiveCTESchedulerState& GetScheduler() const { return scheduler; }
  bool AllowsExecutorReuse() const { return allow_executor_reuse; }
  bool UsesLocalUnionAllOutput() const { return use_local_union_all_output; }
  void SetUseLocalUnionAllOutput(bool value) {
    use_local_union_all_output = value;
  }
  bool HasDistinctPartitions() const { return !distinct_partitions.empty(); }
  bool HasMaterializedInvariantPipelines() const {
    return invariant_meta_pipelines_materialized;
  }
  bool CanPreaggregateUsingKey() const { return can_preaggregate_using_key; }
  void MarkInvariantPipelinesMaterialized() {
    invariant_meta_pipelines_materialized = true;
  }

 private:
  template<bool COLLECT_METRICS>
  void CommitUsingKeyUpdatesInternal();
  template<bool COLLECT_METRICS>
  void CommitPreaggregatedUsingKeyUpdatesInternal();
  template<bool COLLECT_METRICS>
  void CommitMixedUsingKeyUpdatesInternal(
    std::unique_ptr<GroupedAggregateHashTable> epoch_ht,
    idx_t preaggregated_candidate_count);
  template<bool COLLECT_METRICS>
  void ApplyPreaggregatedUsingKeyUpdates(GroupedAggregateHashTable& epoch_ht,
                                         idx_t& delta_work_ns);
  template<bool COLLECT_METRICS>
  idx_t PreaggregateUsingKeyUpdates(GroupedAggregateHashTable& epoch_ht);
  std::unique_ptr<GroupedAggregateHashTable> CreateUsingKeyHashTable() const;
  void ExtractUsingKeyKeys(DataChunk& input);
  bool ShouldPreaggregateUsingKeyUpdates(idx_t candidate_count);
  void SnapshotUsingKeyDelta(const Vector& group_addresses,
                             const SelectionVector& new_groups,
                             idx_t new_group_count, idx_t row_count,
                             bool allow_candidate_reuse = true);
  void SnapshotPreaggregatedUsingKeyDeltaGroups(DataChunk& keys);
  void SnapshotExistingUsingKeyDeltaAddresses(Vector& addresses, idx_t count,
                                              bool defer_append = false);
  void AppendPreviousUsingKeyDeltaRows(Vector& addresses, idx_t count);
  void ValidateDeferredUsingKeyCandidateReuse(DataChunk& candidates);
  bool TryReuseChangedGroupCandidates(idx_t candidate_count);
  idx_t FinalizeUsingKeyDelta(bool update_partial_indexes,
                              bool collect_metrics);
  const bool allow_executor_reuse;
  RecursiveCTESourcePhase source_phase = RecursiveCTESourcePhase::INITIAL;
  bool output_is_working = false;
  bool use_local_union_all_output = true;
  //! Whether invariant recursive meta-pipelines have already been materialized
  //! for this state
  bool invariant_meta_pipelines_materialized = false;
  std::unique_ptr<GroupedAggregateHashTable> ht;
  std::vector<std::unique_ptr<RecursiveCTEPartialKeyIndex>> partial_key_indexes;
  std::vector<std::unique_ptr<RecursiveCTEDistinctPartition>>
    distinct_partitions;
  const PhysicalRecursiveCTE& op;
  ExpressionExecutor executor;
  DataChunk payload_rows;
  Vector new_group_addresses;
  SelectionVector new_groups;
  RecursiveCTEMetrics metrics;
  RecursiveCTESchedulerState scheduler;

  absl::Mutex intermediate_table_lock;
  absl::Mutex ht_finalize_lock;
  ColumnDataCollection intermediate_table;
  ColumnDataAppendState intermediate_append_state;
  ColumnDataAppendState working_append_state;
  std::vector<std::unique_ptr<GroupedAggregateHashTable>> local_preaggregates;
  idx_t local_preaggregate_candidate_count = 0;
  //! Cached chunk for distinct key extraction in the using_key Sink path
  DataChunk distinct_rows;
  //! Cached chunks for source-side hash table scans
  DataChunk update_rows;
  DataChunk source_aggregate_rows;
  DataChunk source_distinct_rows;
  AggregateHTScanState ht_scan_state;

  //! Optional epoch distributions and capacity metrics, allocated only when
  //! structured logging is active
  std::unique_ptr<RecursiveCTEEpochMetrics> epoch_metrics;

  //! State used only by USING KEY recursive CTEs. Keep this after the
  //! regular-recursion hot state.
  std::unique_ptr<RecursiveCTEKeyDeltaState> key_delta;
  ClientContext& context;
  std::vector<AggregateObject> payload_aggregate_objects;
  std::unique_ptr<ExpressionExecutor> key_executor;
  Vector preaggregation_hashes;
  std::vector<std::unique_ptr<ExpressionExecutor>> payload_comparison_executors;
  DataChunk raw_distinct_rows;
  bool has_payload_comparison_executors = false;
  bool can_preaggregate_using_key = false;
  bool can_reuse_new_group_candidates = false;
  bool can_reuse_changed_group_candidates = false;

  SourceResultType GetUsingKeyData(ExecutionContext& context, DataChunk& chunk,
                                   RecursiveCTEGlobalSourceState& source);
  template<bool COLLECT_METRICS>
  SourceResultType GetUsingKeyDataInternal(
    ExecutionContext& context, DataChunk& chunk,
    RecursiveCTEGlobalSourceState& source);
  SourceResultType GetUnionData(ExecutionContext& context, DataChunk& chunk,
                                OperatorSourceInput& input);
  void InitializeUnionScan(RecursiveCTEGlobalSourceState& source);
  bool AdvanceUnionIteration(ExecutionContext& context);
  void InitializeIntermediateAppend();
  ColumnDataCollection& CurrentOutputTable();
  ColumnDataCollection& CurrentInputTable();
  ColumnDataAppendState& CurrentOutputAppendState();
  void AdvanceIterationBuffers();
  void ResetCurrentOutputTableForReuse();
  void RebindRecursiveScans();
};

}  // namespace duckdb
