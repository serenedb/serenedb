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

#include <absl/cleanup/cleanup.h>

#include <functional>
#include <stack>

#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/execution/execution_context.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parallel/thread_context.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"

namespace duckdb {

class Executor;

//! The result of executing a PipelineExecutor
enum class PipelineExecuteResult {
  //! PipelineExecutor is fully executed: the source is completely exhausted
  FINISHED,
  //! PipelineExecutor is not yet fully executed and can be called again
  //! immediately
  NOT_FINISHED,
  //! The PipelineExecutor was interrupted and should not be called again until
  //! the interrupt is handled as specified
  //! in the InterruptMode
  INTERRUPTED,
};

class ExecutionBudget {
 public:
  explicit ExecutionBudget(
    idx_t maximum, TaskExecutionMode mode_p = TaskExecutionMode::PROCESS_ALL)
    : processed(0), maximum_to_process(maximum), mode(mode_p) {}

 public:
  bool Next() {
    if (IsDepleted()) {
      return false;
    }
    if (TaskScheduler::ShouldYield(mode)) {
      maximum_to_process = processed;
      return false;
    }
    processed++;
    return true;
  }
  bool IsDepleted() const { return processed >= maximum_to_process; }

 private:
  idx_t processed;
  idx_t maximum_to_process;
  TaskExecutionMode mode;
};

//! The Pipeline class represents an execution pipeline
class PipelineExecutor {
 public:
  PipelineExecutor(ClientContext& context, Pipeline& pipeline,
                   optional_idx reserved_batch_index = optional_idx());

  //! Execute a pipeline with a source and a sink until finished, or in
  //! PROCESS_PARTIAL mode until it should yield Returns true if execution is
  //! finished, false if Execute should be called again
  PipelineExecuteResult Execute(TaskExecutionMode mode);
  //! Pushes a chunk from an external producer through this pipeline into the
  //! sink
  PipelineExecuteResult PushExternal(
    DataChunk& input, const OperatorPartitionData& partition_data,
    optional_idx source_min_batch_index);
  //! Advances an externally-fed pipeline to the producer's next batch
  PipelineExecuteResult NextBatchExternal(
    const OperatorPartitionData& partition_data,
    optional_idx source_min_batch_index);
  //! Completes the current batch of an externally-fed pipeline
  PipelineExecuteResult FinishBatchExternal(
    optional_idx source_min_batch_index);
  //! Propagates a minimum batch index change through an externally-fed pipeline
  PipelineExecuteResult UpdateMinBatchIndexExternal(
    optional_idx source_min_batch_index);
  //! Finalizes an externally-fed pipeline executor after the producer is
  //! exhausted
  PipelineExecuteResult FinishExternal(optional_idx source_min_batch_index);

  //! Called after depleting the source: finalizes the execution of this
  //! pipeline executor This should only be called once per PipelineExecutor.
  PipelineExecuteResult PushFinalize();

  //! Initializes a chunk with the types that will flow out of the chunk
  void InitializeChunk(DataChunk& chunk);
  //! Execute a pipeline without a sink, and retrieve a single DataChunk
  //! Returns an empty chunk when finished.

  //! Registers the task in the interrupt_state to allow Source/Sink operators
  //! to block the task
  void SetTaskForInterrupts(std::weak_ptr<Task> current_task);
  //! Replaces the interrupt state used by source/sink/finalize calls
  void SetInterruptState(InterruptState interrupt_state_p);

  //! Resets the executor for re-execution while reusing allocated intermediate
  //! buffers. Reuses local source/sink/operator states where operators provide
  //! explicit reset hooks, and falls back to recreation otherwise.
  void Reset();
  //! Prepare the executor for another execution, skipping Reset() on the very
  //! first run.
  void PrepareForExecution();
  //! Whether this executor stopped consuming input early
  bool IsFinishedProcessing() const;

 private:
  enum class PipelineInputChunkMode : uint8_t {
    PUSH_INPUT,
    RESUME_INPUT,
  };
  enum class SourceFinishNotificationState : uint8_t {
    PENDING,
    SENT,
  };
  enum class PendingBatchAdvanceState : uint8_t {
    NONE,
    NEXT_BATCH,
    MINIMUM_UPDATE,
  };
  struct SourceFetchResult {
    SourceResultType result = SourceResultType::BLOCKED;
    SourceBatchIndexState batch_index_state = SourceBatchIndexState::UNCHANGED;
  };

  //! The pipeline to process
  Pipeline& pipeline;
  //! The thread context of this executor
  ThreadContext thread;
  //! The total execution context of this executor
  ExecutionContext context;

  //! Intermediate chunks for the operators
  std::vector<std::unique_ptr<DataChunk>> intermediate_chunks;
  //! Intermediate states for the operators
  std::vector<std::unique_ptr<OperatorState>> intermediate_states;

  //! The global source state used by this executor
  std::shared_ptr<GlobalSourceState> global_source_state;
  //! The local source state
  std::unique_ptr<LocalSourceState> local_source_state;
  //! The local sink state (if any)
  std::unique_ptr<LocalSinkState> local_sink_state;
  //! The interrupt state, holding required information for sink/source
  //! operators to block
  InterruptState interrupt_state;

  //! The final chunk used for moving data into the sink
  DataChunk final_chunk;

  //! The operators that are not yet finished executing and have data remaining
  //! If the stack of in_process_operators is empty, we fetch from the source
  //! instead
  std::stack<idx_t> in_process_operators;
  //! Whether or not the pipeline has been finalized (used for verification
  //! only)
  bool finalized = false;
  //! Whether or not the pipeline has finished processing
  int32_t finished_processing_idx = -1;
  //! Partition info that is used by this executor
  OperatorPartitionInfo required_partition_info;

  //! Source operator indicated that there is no more output possible
  bool exhausted_source = false;
  //! Source or intermediate operator indicated that there is no more output
  //! possible
  bool exhausted_pipeline = false;
  //! Flushing of intermediate operators has started
  bool started_flushing = false;
  //! Flushing of caching operators is done
  bool done_flushing = false;

  //! Whether FinishSource has already been called (so FinalizeSource is skipped
  //! in PushFinalize)
  bool source_profiling_finalized = false;
  //! Whether the source has been told this executor will not fetch more input
  SourceFinishNotificationState source_finish_notification_state =
    SourceFinishNotificationState::PENDING;

  //! This flag is set when the pipeline gets interrupted by the Sink -> the
  //! final_chunk should be re-sink-ed.
  bool remaining_sink_chunk = false;

  //! This flag is set when the pipeline gets interrupted by NextBatch ->
  //! NextBatch should be called again and the source_chunk should be sent
  //! through the pipeline
  bool next_batch_blocked = false;
  PendingBatchAdvanceState pending_batch_advance_state =
    PendingBatchAdvanceState::NONE;
  //! Whether the current flushing_idx should be flushed: this needs to be
  //! stored to make flushing code re-entrant
  bool should_flush_current_idx = true;
  //! Whether this executor has already run at least once
  bool has_executed = false;
  //! Whether an externally-fed sink has observed its initial batch
  bool external_batch_initialized = false;
  //! Current operator being flushed
  idx_t flushing_idx;
  //! Rows of the last source chunk that have not been reported to the progress
  //! verifier yet
  idx_t unsampled_progress_rows = 0;
  idx_t chunk_memory = 0;
  idx_t counted_from = 0;
  bool knows_chunk_memory = false;
  bool has_noted_memory = false;

 private:
  auto CountChunkMemory() {
    counted_from = BufferPool::AllocatedByThread();
    return absl::Cleanup{[this] { AddChunkMemory(); }};
  }
  void AddChunkMemory();
  void InitializeOperators();
  void StartOperator(PhysicalOperator& op);
  void EndOperator(PhysicalOperator& op, optional_ptr<DataChunk> chunk);

  //! Reset the operator index to the first operator
  void GoToSource(idx_t& current_idx, idx_t initial_idx);
  SourceFetchResult FetchFromSource(DataChunk& result);
  //! Reports the last source chunk to the progress verifier (if any), once it
  //! has been fully processed
  void SampleProgress();

  void FinishProcessing(int32_t operator_idx);
  void NotifySourceFinished();
  bool IsFinished() const;

  //! Wrappers for sink/source calls to respective operators
  SourceResultType GetData(DataChunk& chunk, OperatorSourceInput& input);
  SinkResultType Sink(DataChunk& chunk, OperatorSinkInput& input);
  SinkNextBatchType UpdateMinBatchIndex();

  OperatorResultType ExecutePushInternal(DataChunk& input,
                                         ExecutionBudget& chunk_budget,
                                         idx_t initial_idx = 0);
  PipelineExecuteResult PushInputChunk(DataChunk& input,
                                       ExecutionBudget& chunk_budget,
                                       PipelineInputChunkMode mode);
  PipelineExecuteResult FlushAndFinalize(ExecutionBudget& chunk_budget);
  //! Pushes a chunk through the pipeline and returns a single result chunk
  //! Returns whether or not a new input chunk is needed, or whether or not we
  //! are finished
  OperatorResultType Execute(DataChunk& input, DataChunk& result,
                             idx_t initial_index = 0);

  //! Notifies the sink that a new batch has started
  SinkNextBatchType NextBatch(DataChunk& source_chunk,
                              const SourceFetchResult& source_result);
  SinkNextBatchType NextBatch(
    OperatorPartitionData next_data, bool force = false,
    optional_idx external_min_batch_index = optional_idx());
  OperatorPartitionData ToPipelinePartitionData(
    const OperatorPartitionData& source_data) const;
  idx_t MapExternalMinBatchIndex(optional_idx source_min_batch_index) const;

  //! Tries to flush all state from intermediate operators. Will return true if
  //! all state is flushed, false in the case of a blocked sink.
  bool TryFlushCachingOperators(ExecutionBudget& chunk_budget);

#ifdef DUCKDB_DEBUG_ASYNC_SINK_SOURCE
  //! Blocks until the target count is reached, spawning a thread that fires the
  //! interrupt callback shortly after
  bool TryDebugBlock(int& debug_counter,
                     const InterruptState& interrupt_state_p);

  //! Debugging state: number of times blocked
  int debug_blocked_sink_count = 0;
  int debug_blocked_source_count = 0;
  int debug_blocked_combine_count = 0;
  int debug_blocked_next_batch_count = 0;
  int debug_blocked_min_batch_count = 0;
  //! Number of times the Sink/Source will block before actually returning data
  int debug_blocked_target_count = 1;
#endif
};

}  // namespace duckdb
