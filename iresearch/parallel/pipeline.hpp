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

#include <absl/synchronization/mutex.h>

#include <set>
#include <span>

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/reference_map.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/parallel/executor_task.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"

namespace duckdb {

class Executor;
class Event;
class MetaPipeline;
class PipelineExecutor;
class Pipeline;
class PipelineBuildStateData;
class PhysicalCTE;

enum class PipelineInputMode : uint8_t {
  SCHEDULED_SOURCE,
  EXTERNAL_INPUT,
};
enum class PipelineDependencyType : uint8_t {
  REQUIRED,
  OPTIONAL_DEPENDENCY,
};

//! A dependency of a Pipeline on another Pipeline within the same MetaPipeline
struct PipelineDependency {
  PipelineDependency(Pipeline& pipeline_p, PipelineDependencyType type_p);

  std::weak_ptr<Pipeline> pipeline;
  PipelineDependencyType type;
};

enum class ExternalInputEventState : uint8_t {
  EXTERNAL_INPUT_UNSET,
  EXTERNAL_INPUT_REGISTERED,
  EXTERNAL_INPUT_EVENT_SCHEDULED,
  EXTERNAL_INPUT_COMPLETED_BEFORE_SCHEDULE,
  EXTERNAL_INPUT_COMPLETED,
};

class PipelineTask : public ExecutorTask {
 public:
  explicit PipelineTask(Pipeline& pipeline_p, std::shared_ptr<Event> event_p);

  Pipeline& pipeline;
  std::unique_ptr<PipelineExecutor> pipeline_executor;
  optional_idx reserved_batch_index;

  std::string TaskType() const override { return "PipelineTask"; }

 public:
  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override;
};

class PipelineBuildState {
 public:
  //! How much to increment batch indexes when multiple pipelines share the same
  //! source
  constexpr static idx_t BATCH_INCREMENT = 10000000000000;

 public:
  PipelineBuildState();
  ~PipelineBuildState();  // NOLINT: PipelineBuildStateData is incomplete here

 public:
  //! Duplicate eliminated join scan dependencies
  reference_map_t<const PhysicalOperator, std::reference_wrapper<Pipeline>>
    delim_join_dependencies;
  //! Materialized CTE scan dependencies
  reference_map_t<const PhysicalOperator, std::reference_wrapper<Pipeline>>
    cte_dependencies;

 public:
  void SetPipelineSource(Pipeline& pipeline, PhysicalOperator& op);
  void SetPipelineSink(Pipeline& pipeline, optional_ptr<PhysicalOperator> op,
                       idx_t sink_pipeline_count);
  void SetPipelineOperators(
    Pipeline& pipeline,
    std::vector<std::reference_wrapper<PhysicalOperator>> operators);
  void AddPipelineOperator(Pipeline& pipeline, PhysicalOperator& op);
  std::shared_ptr<Pipeline> CreateChildPipeline(Executor& executor,
                                                Pipeline& pipeline,
                                                PhysicalOperator& op);

  optional_ptr<PhysicalOperator> GetPipelineSink(Pipeline& pipeline);
  std::vector<std::reference_wrapper<PhysicalOperator>> GetPipelineOperators(
    Pipeline& pipeline);
  void AddExternalInputCandidate(Pipeline& pipeline,
                                 PhysicalOperator& materialized_source,
                                 PhysicalOperator& external_source,
                                 std::shared_ptr<Pipeline> cte_dependency,
                                 PhysicalCTE& cte, idx_t consumer_idx);
  void AddBufferedConsumer(Pipeline& pipeline,
                           PhysicalOperator& materialized_source,
                           std::shared_ptr<Pipeline> cte_dependency,
                           PhysicalCTE& cte, idx_t consumer_idx);
  void AddCTEPipelineSelection(PhysicalCTE& cte, Pipeline& pipeline,
                               std::shared_ptr<Pipeline> cte_dependency,
                               bool dependency_added);
  void ResolveExternalInputs(
    std::span<const std::shared_ptr<MetaPipeline>> meta_pipelines,
    bool schedule_runtime_filters);

 private:
  std::unique_ptr<PipelineBuildStateData> data;
};

//! Progress of a pipeline, split into the source and the (sink-adjusted)
//! pipeline progress
struct PipelineProgress {
  //! Progress as reported by the source, before normalization
  ProgressData source;
  //! Progress of the pipeline: the normalized source progress, adjusted by the
  //! sink
  ProgressData pipeline;
};

//! The Pipeline class represents an execution pipeline starting at a
class Pipeline : public std::enable_shared_from_this<Pipeline> {
  friend class Executor;
  friend class PipelineExecutor;
  friend class PipelineEvent;
  friend class PipelineFinishEvent;
  friend class PipelineBuildState;
  friend class MetaPipeline;

 public:
  explicit Pipeline(Executor& execution_context);

  Executor& executor;

 public:
  ClientContext& GetClientContext();

  void AddDependency(std::shared_ptr<Pipeline>& pipeline);
  void AddDataflowDependency(std::shared_ptr<Pipeline>& pipeline);
  void RemoveDataflowDependency(const std::shared_ptr<Pipeline>& pipeline);
  //! The dependencies of this pipeline on pipelines of other MetaPipelines
  std::vector<std::weak_ptr<Pipeline>> GetDependencies() const;
  //! The dependencies of this pipeline on pipelines of the same MetaPipeline
  const std::vector<PipelineDependency>& GetIntraDependencies() const {
    return intra_dependencies;
  }
  //! All pipelines this pipeline waits on before it can start:
  //! 'intra_dependencies' and 'dependencies'
  std::vector<std::shared_ptr<Pipeline>> GetAllDependencies() const;
  const std::vector<std::weak_ptr<Pipeline>>& GetDataflowDependencies() const {
    return dataflow_dependencies;
  }
  bool HasDataflowDependencies() const {
    return !dataflow_dependencies.empty();
  }

  void Ready();
  void Reset();
  void ResetSink();
  void ResetSinkForReschedule(idx_t thread_count);
  void ResetOperatorsForReschedule(
    reference_set_t<PhysicalOperator>& reset_operators);
  void ResetSourceForReschedule();
  void ResetSource(bool force);
  void PrepareExternalInput();
  void ClearSource();
  void Schedule(std::shared_ptr<Event>& event);
  void PrepareFinalize();

  //! Compute the maximum number of threads for parallel execution of this
  //! pipeline Returns 1 if the pipeline cannot be parallelized
  idx_t GetMaxThreads();
  //! The number of tasks the pipeline was last scheduled with, empty before it
  //! was scheduled
  optional_idx GetScheduledThreads() const;

  std::string ToString() const;
  void Print() const;

  //! Returns query progress
  bool GetProgress(ProgressData& progress_data);
  //! Returns the progress of the source and of the pipeline separately
  void GetDetailedProgress(PipelineProgress& progress);

  //! Returns a list of all operators (including source and sink) involved in
  //! this pipeline
  std::vector<std::reference_wrapper<PhysicalOperator>> GetOperators();
  std::vector<std::reference_wrapper<const PhysicalOperator>> GetOperators()
    const;
  const std::vector<std::reference_wrapper<PhysicalOperator>>&
  GetIntermediateOperators() const;

  optional_ptr<PhysicalOperator> GetSink() { return sink; }

  optional_ptr<PhysicalOperator> GetSource() { return source; }

  bool HasSourceState() {
    const absl::ReaderMutexLock guard(&source_state_lock);
    return static_cast<bool>(source_state);
  }

  //! Returns whether any of the operators in the pipeline care about preserving
  //! order
  bool IsOrderDependent() const;
  //! Marks this pipeline as fed externally instead of by scheduled source tasks
  void SetExternalInput(
    std::span<const std::reference_wrapper<Pipeline>> producer_pipelines);
  bool IsExternalInput() const {
    return input_mode == PipelineInputMode::EXTERNAL_INPUT;
  }
  const std::vector<std::weak_ptr<Pipeline>>& GetExternalInputProducers()
    const {
    return external_input_producers;
  }
  bool HasExternalInputProducer(const Pipeline& pipeline) const;
  void SetExternalInputEvent(const std::shared_ptr<Event>& event);
  void CompleteExternalInput();
  bool CanUseExternalInput(
    const OperatorPartitionInfo& source_partition_info) const;
  PipelineExternalInputCost GetExternalInputCost() const;
  bool CanStopSourceEarly() const;

  idx_t GetBaseBatchIndex() const { return base_batch_index; }

  //! Registers a new batch index for a pipeline executor - returns the current
  //! minimum batch index
  idx_t RegisterNewBatchIndex();

  //! Updates the batch index of a pipeline (and returns the new minimum batch
  //! index)
  idx_t UpdateBatchIndex(idx_t old_index, idx_t new_index);

  void StopClaiming(idx_t last_batch = 0);
  void NoteThreadMemory(idx_t bytes);
  bool HasThreadMemory() const { return noted_threads != 0; }
  void ReleaseThreadMemory();

 private:
  //! Tells the progress verifier (if any) that a new run of this pipeline
  //! starts
  void NotifyProgressReset();
  OperatorPartitionInfo SourcePartitionInfo() const;

 private:
  //! Whether or not the pipeline has been readied
  bool ready;
  //! Whether or not the pipeline has been initialized
  std::atomic<bool> initialized;
  //! How this pipeline receives input chunks
  PipelineInputMode input_mode = PipelineInputMode::SCHEDULED_SOURCE;
  //! The number of tasks the pipeline was last scheduled with, 0 before it was
  //! scheduled
  std::atomic<idx_t> scheduled_threads;
  //! The source of this pipeline
  optional_ptr<PhysicalOperator> source;
  //! The chain of intermediate operators
  std::vector<std::reference_wrapper<PhysicalOperator>> operators;
  //! The sink (i.e. destination) for data; this is e.g. a hash table
  //! to-be-built
  optional_ptr<PhysicalOperator> sink;

  //! The global source state
  std::shared_ptr<GlobalSourceState> source_state
    ABSL_GUARDED_BY(source_state_lock);
  //! Lock for resetting or inspecting the global source state pointer
  absl::Mutex source_state_lock;

  //! The parent pipelines (i.e. pipelines that are dependent on this pipeline
  //! to finish)
  std::vector<std::weak_ptr<Pipeline>> parents;
  //! The dependencies of this pipeline in other MetaPipelines
  std::vector<std::weak_ptr<Pipeline>> dependencies;
  //! The dependencies of this pipeline in the same MetaPipeline (or sibling
  //! MetaPipelines in case of recursive dependencies)
  std::vector<PipelineDependency> intra_dependencies;
  //! Pipelines that must be initialized before this pipeline can consume their
  //! dataflow output
  std::vector<std::weak_ptr<Pipeline>> dataflow_dependencies;
  //! Pipelines that push input into this pipeline instead of scanning its
  //! source
  std::vector<std::weak_ptr<Pipeline>> external_input_producers;

  //! The base batch index of this pipeline
  idx_t base_batch_index = 0;
  //! Event that represents execution of an externally fed pipeline
  std::weak_ptr<Event> external_input_event
    ABSL_GUARDED_BY(external_input_lock);
  ExternalInputEventState external_input_event_state ABSL_GUARDED_BY(
    external_input_lock) = ExternalInputEventState::EXTERNAL_INPUT_UNSET;
  //! Lock for one-time external input initialization
  absl::Mutex external_input_lock;
  //! Lock for accessing the set of batch indexes
  absl::Mutex batch_lock;
  //! The set of batch indexes that are currently being processed
  //! Despite batch indexes being unique - this is a multiset
  //! The reason is that when we start a new pipeline we insert the current
  //! minimum batch index as a placeholder Which leads to duplicate entries in
  //! the set of active batch indexes
  std::multiset<idx_t> batch_indexes;
  std::atomic<idx_t> most_noted_memory{0};
  std::atomic<idx_t> noted_threads{0};
  UnreservedMemory thread_memory;

 private:
  void RemoveDependency(const std::shared_ptr<Pipeline>& pipeline);
  //! Add a dependency on a pipeline within the same MetaPipeline (or sibling
  //! MetaPipelines in case of recursive dependencies)
  void AddIntraDependency(Pipeline& dependency, PipelineDependencyType type);
  //! Remove an optional dependency on the given pipeline, returns whether one
  //! was removed
  bool RemoveOptionalIntraDependency(const Pipeline& dependency);
  //! Copy all dependencies (within and across MetaPipelines) of 'other'
  void InheritDependencies(const Pipeline& other);
  void ClearExternalInput();
  void ScheduleSequentialTask(std::shared_ptr<Event>& event);
  bool LaunchScanTasks(std::shared_ptr<Event>& event, idx_t max_threads);
  void ResetSinkAndOperators();
  void ResetBatchIndexes();
  std::shared_ptr<GlobalSourceState> GetSourceState();
  void SetSourceState(std::shared_ptr<GlobalSourceState> state);
  void FinishSourceAndPreventBlocking(ClientContext& context);
  void PreventSourceBlocking();
  void PreventSinkBlocking();
  void PreventBlocking();

  bool ReadsInOrder() const;
  bool SupportsParallelism() const;
  bool TryGetMaxThreads(idx_t& max_threads);
  bool ScheduleParallel(std::shared_ptr<Event>& event);
  void ScheduleExternalInputEvent(std::shared_ptr<Event> event);
};

}  // namespace duckdb
