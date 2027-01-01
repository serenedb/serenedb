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

#include <absl/synchronization/mutex.h>

#include <array>
#include <span>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/types/table_index.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/utils/system/time_point.hpp"
#include "server/execution/operator_type.hpp"
#include "server/execution/pipeline/event.hpp"
#include "server/execution/pipeline/executor.hpp"
#include "server/execution/pipeline/schedule.hpp"

namespace duckdb {

class Logger;
class MetaPipeline;
class PhysicalColumnDataScan;
class PhysicalRecursiveCTE;
class PipelineExecutor;
class RecursiveCTEPartialKeyIndex;
struct RecursiveCTEReferenceInfo;

//! Pipeline executors cached across epochs so re-executions reuse their
//! operator state
using recursive_executor_cache_t =
  reference_map_t<Pipeline, std::vector<std::unique_ptr<PipelineExecutor>>>;

struct RecursiveExecutorPool {
  absl::Mutex lock;
  recursive_executor_cache_t executors;
};

enum class RecursiveCTEPipelineMetricType : uint8_t {
  RECURSIVE,
  INVARIANT_BUILD,
  INVARIANT_CTE_MATERIALIZATION,
};

struct RecursiveCTEScheduleStage {
  RecursiveCTEScheduleStage(PipelineScheduleStageType type_p,
                            Pipeline& pipeline_p, bool has_source_tasks_p,
                            RecursiveCTEPipelineMetricType metric_type_p,
                            bool has_independent_work_p)
    : pipeline(pipeline_p),
      type(type_p),
      has_source_tasks(has_source_tasks_p),
      has_independent_work(has_independent_work_p),
      metric_type(metric_type_p) {}

  std::reference_wrapper<Pipeline> pipeline;
  PipelineScheduleStageType type;
  bool has_source_tasks;
  bool has_independent_work;
  bool sole_sink_producer = false;
  RecursiveCTEPipelineMetricType metric_type;
  std::vector<idx_t> dependents;
  idx_t dependency_count = 0;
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
  std::vector<std::reference_wrapper<Pipeline>> pipelines;
  std::vector<std::reference_wrapper<Pipeline>>
    initialize_on_schedule_pipelines;
  //! Deduplicated intermediate operators of this plan's execute stages. Their
  //! global operator state is invalidated exactly once per iteration, before
  //! any stage prepares or executes.
  std::vector<std::reference_wrapper<PhysicalOperator>> invalidate_operators;
  idx_t execute_pipeline_count = 0;
  idx_t cte_scan_pipeline_count = 0;
  bool has_source_tasks = false;
  bool source_tasks_write_recursive_output = false;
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
  bool HasExecutorEntries() const { return !cached_executors.empty(); }
  void ClearExecutors();
  void InitializeInlinePlan(const RecursiveCTEPipelineSchedulePlan& plan);
  idx_t ReadyStageCount() const { return ready_schedule_stages.size(); }
  idx_t ReadyStage(idx_t index) const { return ready_schedule_stages[index]; }
  void CompleteInlineStage(const RecursiveCTEPipelineSchedulePlan& plan,
                           idx_t stage_idx);

 private:
  std::shared_ptr<RecursiveExecutorPool> executor_pool;
  bool allow_executor_reuse;
  recursive_executor_cache_t cached_executors;
  std::vector<idx_t> remaining_schedule_dependencies;
  std::vector<idx_t> ready_schedule_stages;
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
  void RecordPipelineWorkers(idx_t workers) {
    max_pipeline_workers.fetch_max(workers);
  }

  void Record(idx_t frontier_rows, idx_t workers, idx_t tasks, idx_t elapsed_us,
              idx_t frontier_storage_bytes, idx_t frontier_allocation_bytes);
  void RecordDirectProbeLookup(idx_t elapsed_ns) {
    direct_probe_lookup_work_ns.fetch_add(elapsed_ns);
  }
  void RecordDirectProbeKeyGather(idx_t elapsed_ns) {
    direct_probe_key_gather_work_ns.fetch_add(elapsed_ns);
  }
  void RecordDirectProbePayloadFinalize(idx_t elapsed_ns) {
    direct_probe_payload_finalize_work_ns.fetch_add(elapsed_ns);
  }
  void RecordKeyedHashCommit(idx_t elapsed_ns) {
    keyed_hash_commit_work_ns.fetch_add(elapsed_ns);
  }
  void RecordKeyPreaggregationClassification(idx_t elapsed_ns) {
    key_preaggregation_classification_work_ns.fetch_add(elapsed_ns);
  }
  void RecordKeyPreaggregation(idx_t candidate_rows, idx_t groups,
                               idx_t elapsed_ns);
  void RecordKeyPreaggregationCombine(idx_t elapsed_ns) {
    key_preaggregation_combine_work_ns.fetch_add(elapsed_ns);
  }
  void RecordLocalKeyPreaggregationClassification(idx_t elapsed_ns) {
    local_key_preaggregation_classification_work_ns.fetch_add(elapsed_ns);
  }
  void RecordLocalKeyPreaggregation(idx_t candidate_rows, idx_t groups,
                                    idx_t elapsed_ns);
  void RecordLocalKeyPreaggregationResidual(idx_t candidate_rows) {
    local_key_preaggregation_residual_rows.fetch_add(candidate_rows);
  }
  void RecordPartialIndexMaintenance(idx_t elapsed_ns) {
    partial_index_maintenance_work_ns.fetch_add(elapsed_ns);
  }
  void RecordKeyDelta(idx_t candidate_rows, idx_t touched_keys, idx_t new_keys,
                      idx_t changed_keys, idx_t elapsed_ns);
  void RecordRecurringScan(idx_t elapsed_ns) {
    recurring_scan_work_ns.fetch_add(elapsed_ns);
  }
  void RecordFinalStateDrain(idx_t elapsed_ns) {
    final_state_drain_work_ns.fetch_add(elapsed_ns);
  }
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
  void RecordTasks(idx_t count) { scheduled_tasks.fetch_add(count); }
  idx_t TaskCount() const { return scheduled_tasks.load(); }
  void RecordEpoch(idx_t workers, idx_t elapsed_us, idx_t frontier_rows,
                   idx_t frontier_chunks, idx_t scheduler_input_rows);
  void RecordSink(idx_t wait_ns, idx_t work_ns, idx_t rows);
  void RecordHashRows(idx_t rows) { hash_rows.fetch_add(rows); }
  void RecordRecurringScanRows(idx_t rows) {
    recurring_scan_rows.fetch_add(rows);
  }
  void RecordDirectProbeRows(idx_t rows) { direct_probe_rows.fetch_add(rows); }
  void RecordDirectProbeMatches(idx_t rows) {
    direct_probe_matches.fetch_add(rows);
  }
  void RecordPartialProbeChainVisits(idx_t count) {
    partial_probe_chain_visits.fetch_add(count);
  }
  void RecordPartialIndexBuild(idx_t elapsed_us_p) {
    partial_index_build_us += elapsed_us_p;
  }
  void RecordFinalStateRows(idx_t rows) { final_state_rows += rows; }
  void RecordRetainedBuild() { retained_build_executions++; }
  void RecordRetainedCTEMaterialization() { retained_cte_materializations++; }
  void RecordRetainedCTEReuse() { retained_cte_reuses++; }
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
  //! Payload aggregates whose finalized values are read from the frozen state
  idx_t state_projected_payloads = 0;
};

struct RecursiveCTEParallelism {
  explicit RecursiveCTEParallelism(idx_t worker_count)
    : frontier_worker_count(worker_count),
      source_task_worker_count(worker_count) {}

  RecursiveCTEParallelism(idx_t frontier_worker_count_p,
                          idx_t source_task_worker_count_p)
    : frontier_worker_count(frontier_worker_count_p),
      source_task_worker_count(source_task_worker_count_p) {}

  idx_t WorkerCount(bool has_source_tasks) const {
    return has_source_tasks ? source_task_worker_count : frontier_worker_count;
  }

  idx_t MaxWorkerCount() const {
    return std::max(frontier_worker_count, source_task_worker_count);
  }

  bool IsInline() const { return MaxWorkerCount() == 1; }

  idx_t frontier_worker_count;
  idx_t source_task_worker_count;
};

struct RecursiveSchedulingContext {
  Executor& executor;
  RecursiveCTESchedulerState& scheduler;
  RecursiveCTEMetrics* metrics;
  RecursiveCTEEpochMetrics* epoch_metrics;
};

class RecursiveCTEWakeEvent : public Event {
 public:
  RecursiveCTEWakeEvent(Executor& executor_p, InterruptState interrupt_state_p)
    : Event(executor_p), interrupt_state(std::move(interrupt_state_p)) {}

  void Schedule() final {}

  void FinalizeFinish() final {
    if (wake_state.exchange(WakeState::FINISHED) == WakeState::ARMED) {
      interrupt_state.Callback();
    }
  }

  bool Arm() {
    return wake_state.exchange(WakeState::ARMED) != WakeState::FINISHED;
  }

 private:
  enum class WakeState : uint8_t {
    PENDING,
    ARMED,
    FINISHED,
  };

  InterruptState interrupt_state;
  std::atomic<WakeState> wake_state{WakeState::PENDING};
};

//! Progress of an inline stage within a suspended recursive epoch
enum class RecursiveCTEStageStep : uint8_t {
  START,
  PIPELINE_RUNNING,
  EVENT_WAIT,
  FINISH_FINALIZE,
  FINISH_EVENT_WAIT,
};

struct RecursiveCTEEpochProgress {
  //! Whether an epoch is in progress (the prologue has run)
  bool active = false;
  //! Whether this epoch runs the cached inline dependency plan or the event
  //! schedule
  bool inline_execution = false;
  //! Position in the inline ready-stage list and progress within the current
  //! stage
  idx_t ready_idx = 0;
  RecursiveCTEStageStep step = RecursiveCTEStageStep::START;
  //! Operator-finalize resume point of a suspended inline finish stage
  idx_t finish_operator_idx = 0;
  //! Stage event of a suspended inline wait and the wake event that re-enters
  //! the source
  std::shared_ptr<Event> stage_event;
  std::shared_ptr<RecursiveCTEWakeEvent> wake_event;
  //! Live events of an event-schedule epoch
  std::vector<std::shared_ptr<Event>> events;
  idx_t configured_threads = 1;
  idx_t max_worker_count = 1;
  idx_t scheduler_input_rows = 0;
  idx_t frontier_rows = 0;
  idx_t frontier_chunks = 0;
  idx_t frontier_storage_bytes = 0;
  idx_t frontier_allocation_bytes = 0;
  idx_t epoch_task_start = 0;
  TimePoint epoch_start;

  void Reset();
};

std::unique_ptr<RecursiveCTEPipelineSchedulePlan>
BuildRecursivePipelineSchedulePlan(
  std::span<const std::shared_ptr<MetaPipeline>> meta_pipelines,
  const reference_set_t<const MetaPipeline>& invariant_meta_pipelines,
  const PhysicalOperator& recursive_sink);
//! Drives the cached inline dependency plan, resuming from the suspended
//! position in the epoch progress. Returns false when a stage suspended on
//! blocked work: the operator's source then returns BLOCKED up the stack and
//! the registered interrupt state re-enters it.
bool DriveRecursiveInlinePlan(const RecursiveSchedulingContext& context,
                              RecursiveCTEEpochProgress& progress,
                              const RecursiveCTEPipelineSchedulePlan& plan,
                              const InterruptState& interrupt_state);
void ResetRecursiveSinks(const RecursiveCTEPipelineSchedulePlan& plan,
                         const RecursiveCTEParallelism& parallelism,
                         idx_t configured_threads);
void RecordInvariantRetentionTransition(
  RecursiveCTEMetrics& metrics,
  const reference_set_t<const MetaPipeline>& invariant_meta_pipelines);
void RecordInvariantRetentionReuse(
  RecursiveCTEMetrics& metrics,
  const reference_set_t<const MetaPipeline>& invariant_meta_pipelines);
void GatherRecursiveScans(
  PhysicalOperator& op, TableIndex cte_index,
  std::vector<std::reference_wrapper<PhysicalColumnDataScan>>& recursive_scans);
reference_set_t<const MetaPipeline> FindInvariantRecursiveMetaPipelines(
  std::span<const std::shared_ptr<MetaPipeline>> meta_pipelines,
  TableIndex cte_index,
  const reference_set_t<const PhysicalOperator>& non_repeatable_operators);
void ConfigureInvariantRecursiveBuildReuse(
  const reference_set_t<const MetaPipeline>& invariant_meta_pipelines,
  bool preserve_build);
bool InvariantRecursiveBuildsRemainReusable(
  const reference_set_t<const MetaPipeline>& invariant_meta_pipelines);
//! Schedules the per-epoch event graph. The wake event is wired as a parent of
//! every scheduled event before any of them can run, so its FinalizeFinish
//! observes the whole schedule's completion and re-enters the suspended source
//! through the interrupt callback.
void ScheduleRecursivePlan(const RecursiveCTEPipelineSchedulePlan& plan,
                           const RecursiveSchedulingContext& context,
                           RecursiveCTEEpochProgress& progress,
                           const RecursiveCTEParallelism& parallelism);
void GatherCTEScans(
  const PhysicalOperator& op,
  std::vector<std::reference_wrapper<const PhysicalOperator>>& cte_scans);
void CountDirectRecursiveReferences(const PhysicalOperator& op,
                                    TableIndex cte_index,
                                    RecursiveCTEReferenceInfo& references);

}  // namespace duckdb
