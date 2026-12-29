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

#include "server/execution/copy/batch_copy_to_file.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <queue>

#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/type.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/copy/batch_memory_manager.hpp"
#include "server/execution/copy/batch_slicer.hpp"
#include "server/execution/copy/batch_task_manager.hpp"
#include "server/execution/copy/copy_to_file.hpp"
#include "server/execution/copy/output_gate.hpp"
#include "server/execution/copy/output_lifecycle.hpp"
#include "server/execution/pipeline/base_event.hpp"
#include "server/execution/pipeline/executor_task.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/log_types.hpp"
#include "server/session/result/batched_data_collection.hpp"

namespace duckdb {

PhysicalBatchCopyToFile::PhysicalBatchCopyToFile(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  CopyFunction function_p, std::unique_ptr<FunctionData> bind_data_p,
  idx_t estimated_cardinality)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::BATCH_COPY_TO_FILE,
                     std::move(types), estimated_cardinality),
    function(std::move(function_p)),
    bind_data(std::move(bind_data_p)) {
  if (!function.flush_batch || !function.prepare_batch) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("PhysicalFixedBatchCopy created for copy function that does not "
              "have prepare_batch/flush_batch defined"));
  }
}

InsertionOrderPreservingMap<std::string>
PhysicalBatchCopyToFile::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["FORMAT"] = absl::AsciiStrToUpper(function.name.GetIdentifierName());
  return result;
}

OperatorPartitionInfo PhysicalBatchCopyToFile::RequiredPartitionInfo() const {
  return OperatorPartitionInfo::BatchIndex(
    batch_size.IsValid() ? batch_size : optional_idx(DEFAULT_ROW_GROUP_SIZE));
}

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
class BatchCopyTask {
 public:
  virtual ~BatchCopyTask() = default;

  virtual void Execute(const PhysicalBatchCopyToFile& op,
                       ClientContext& context, GlobalSinkState& gstate_p) = 0;
};

struct FixedRawBatchData {
  FixedRawBatchData(idx_t memory_usage_p,
                    std::unique_ptr<ColumnDataCollection> collection_p)
    : memory_usage(memory_usage_p), collection(std::move(collection_p)) {}

  idx_t memory_usage;
  std::unique_ptr<ColumnDataCollection> collection;
};

struct FixedPreparedBatchData {
  idx_t memory_usage;
  std::unique_ptr<PreparedBatchData> prepared_data;
  CopyFunctionBatchAnalyzer batch_analyzer;
};

class FixedBatchCopyGlobalState : public GlobalSinkState {
 public:
  explicit FixedBatchCopyGlobalState(ClientContext& context_p,
                                     idx_t minimum_memory_per_thread)
    : initialized(false),
      output_lifecycle(context_p),
      memory_manager(context_p, minimum_memory_per_thread),
      rows_copied(0),
      scheduled_batch_index(0),
      flushed_batch_index(0),
      any_flushing(false),
      any_finished(false),
      minimum_memory_per_thread(minimum_memory_per_thread) {}

  //! Whether or not the copy has been initialized
  std::atomic<bool> initialized;
  //! Destroy after global_state so its handle closes before cleanup.
  CopyOutputLifecycle output_lifecycle;
  BatchMemoryManager memory_manager;
  BatchTaskManager<BatchCopyTask> task_manager;
  absl::Mutex lock;
  absl::Mutex flush_lock;
  //! The total number of rows copied to the file
  std::atomic<idx_t> rows_copied;
  //! Global copy state
  std::unique_ptr<GlobalFunctionData> global_state;
  //! Unpartitioned batches
  std::map<idx_t, std::unique_ptr<FixedRawBatchData>> raw_batches;
  //! The prepared batch data by batch index - ready to flush
  std::map<idx_t, std::unique_ptr<FixedPreparedBatchData>> batch_data;
  //! The index of the latest batch index that has been scheduled
  std::atomic<idx_t> scheduled_batch_index;
  //! The index of the latest batch index that has been flushed
  std::atomic<idx_t> flushed_batch_index;
  //! Whether or not any thread is flushing
  std::atomic<bool> any_flushing;
  //! Whether or not any threads are finished
  std::atomic<bool> any_finished;
  optional_ptr<CopyOutputGate> output_gate;
  //! Minimum memory per thread
  idx_t minimum_memory_per_thread;
  //! Written file info (for RETURN_STATS)
  std::unique_ptr<CopyToFileInfo> written_file_info;

  void Initialize(ClientContext& context, const PhysicalBatchCopyToFile& op) {
    if (initialized) {
      return;
    }
    absl::MutexLock guard(lock);
    if (initialized) {
      return;
    }
    // initialize writing to the file
    output_lifecycle.RegisterFile(op.file_path);
    global_state = op.function.copy_to_initialize_global(context, *op.bind_data,
                                                         op.file_path);
    if (op.function.initialize_operator) {
      op.function.initialize_operator(*global_state, op);
    }
    if (op.return_type == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS) {
      written_file_info = std::make_unique<CopyToFileInfo>(op.file_path);
      written_file_info->file_stats =
        std::make_unique<CopyFunctionFileStatistics>();
      op.function.copy_to_get_written_statistics(
        context, *op.bind_data, *global_state, *written_file_info->file_stats);
    }
    initialized = true;
  }

  void AddBatchData(idx_t batch_index,
                    std::unique_ptr<PreparedBatchData> new_batch,
                    idx_t memory_usage,
                    const CopyFunctionBatchAnalyzer& batch_analyzer) {
    // move the batch data to the set of prepared batch data
    absl::MutexLock l(lock);
    auto prepared_data =
      std::unique_ptr<FixedPreparedBatchData>(new FixedPreparedBatchData{
        memory_usage, std::move(new_batch), batch_analyzer});
    auto entry =
      batch_data.insert(std::make_pair(batch_index, std::move(prepared_data)));
    if (!entry.second) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Duplicate batch index ", batch_index,
                              " encountered in PhysicalFixedBatchCopy"));
    }
  }

  idx_t MaxThreads(idx_t source_max_threads) override {
    return memory_manager.MaxThreads(source_max_threads,
                                     minimum_memory_per_thread);
  }
};

enum class FixedBatchCopyState : uint8_t {
  SINKING_DATA = 1,
  PROCESSING_TASKS = 2,
};

class FixedBatchCopyLocalState : public LocalSinkState {
 public:
  explicit FixedBatchCopyLocalState(
    std::unique_ptr<LocalFunctionData> local_state_p)
    : local_state(std::move(local_state_p)),
      rows_copied(0),
      local_memory_usage(0) {}

  //! Local copy state
  std::unique_ptr<LocalFunctionData> local_state;
  //! The current collection we are appending to
  std::unique_ptr<ColumnDataCollection> collection;
  //! The append state of the collection
  ColumnDataAppendState append_state;
  //! How many rows have been copied in total
  idx_t rows_copied;
  //! Memory usage of the thread-local collection
  idx_t local_memory_usage;
  //! The current batch index
  optional_idx batch_index;
  //! Current task
  FixedBatchCopyState current_task = FixedBatchCopyState::SINKING_DATA;

  void InitializeCollection(ClientContext& context,
                            const PhysicalOperator& op) {
    collection = std::make_unique<ColumnDataCollection>(
      context, op.children[0].get().GetTypes());
    collection->SetPartitionIndex(
      0);  // Makes the buffer manager less likely to spill this data
    collection->InitializeAppend(append_state);
    local_memory_usage = 0;
  }
};

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType PhysicalBatchCopyToFile::Sink(ExecutionContext& context,
                                             DataChunk& chunk,
                                             OperatorSinkInput& input) const {
  auto& state = downCast<FixedBatchCopyLocalState>(input.local_state);
  auto& gstate = downCast<FixedBatchCopyGlobalState>(input.global_state);
  auto& memory_manager = gstate.memory_manager;
  auto batch_index = state.partition_info.batch_index.GetIndex();
  if (gstate.output_gate && input.interrupt_state.CanCallback() &&
      gstate.output_gate->BlockSink(input.interrupt_state)) {
    return SinkResultType::BLOCKED;
  }
  if (state.current_task == FixedBatchCopyState::PROCESSING_TASKS) {
    ExecuteTasks(context.client, gstate);
    FlushBatchData(context.client, gstate, gstate.output_gate);

    if (!memory_manager.IsMinimumBatchIndex(batch_index) &&
        memory_manager.OutOfMemory(batch_index)) {
      absl::MutexLock guard(memory_manager.lock);
      if (!memory_manager.IsMinimumBatchIndex(batch_index)) {
        // no tasks to process, we are not the minimum batch index and we have
        // no memory available to buffer block the task for now
        return memory_manager.BlockSink(input.interrupt_state);
      }
    }
    state.current_task = FixedBatchCopyState::SINKING_DATA;
  }
  if (!memory_manager.IsMinimumBatchIndex(batch_index)) {
    memory_manager.UpdateMinBatchIndex(
      state.partition_info.min_batch_index.GetIndex());

    // we are not processing the current min batch index
    // check if we have exceeded the maximum number of unflushed rows
    if (memory_manager.OutOfMemory(batch_index)) {
      // out-of-memory - stop sinking chunks and instead assist in processing
      // tasks for the minimum batch index
      state.current_task = FixedBatchCopyState::PROCESSING_TASKS;
      return Sink(context, chunk, input);
    }
  }
  if (!write_empty_file) {
    // if we are not writing empty files - initialize after we have received
    // rows
    gstate.Initialize(context.client, *this);
  }
  if (!state.collection) {
    state.InitializeCollection(context.client, *this);
    state.batch_index = batch_index;
  }
  state.rows_copied += chunk.size();
  auto& progress_callback =
    sdb::ConnectionContext::Get(context.client).sink_progress_callback;
  if (progress_callback) {
    progress_callback(chunk.size(), chunk.GetAllocationSize());
  }
  state.collection->Append(state.append_state, chunk);
  auto new_memory_usage = state.collection->AllocationSize();
  if (new_memory_usage > state.local_memory_usage) {
    // memory usage increased - add to global state
    memory_manager.IncreaseUnflushedMemory(new_memory_usage -
                                           state.local_memory_usage);
    state.local_memory_usage = new_memory_usage;
  } else if (new_memory_usage < state.local_memory_usage) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("PhysicalFixedBatchCopy - memory usage decreased somehow?"));
  }
  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType PhysicalBatchCopyToFile::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  auto& state = downCast<FixedBatchCopyLocalState>(input.local_state);
  auto& gstate = downCast<FixedBatchCopyGlobalState>(input.global_state);
  auto& memory_manager = gstate.memory_manager;
  gstate.rows_copied += state.rows_copied;

  // add any final remaining local batches
  AddLocalBatch(context.client, gstate, state);

  if (!gstate.any_finished) {
    // signal that this thread is finished processing batches and that we should
    // move on to Finalize
    absl::MutexLock l(gstate.lock);
    gstate.any_finished = true;
  }
  memory_manager.UpdateMinBatchIndex(
    state.partition_info.min_batch_index.GetIndex());
  ExecuteTasks(context.client, gstate);

  return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// ProcessRemainingBatchesEvent
//===--------------------------------------------------------------------===//
class ProcessRemainingBatchesTask : public ExecutorTask {
 public:
  ProcessRemainingBatchesTask(Executor& executor,
                              std::shared_ptr<Event> event_p,
                              FixedBatchCopyGlobalState& state_p,
                              ClientContext& context,
                              const PhysicalBatchCopyToFile& op)
    : ExecutorTask(executor, std::move(event_p)),
      op(op),
      gstate(state_p),
      context(context) {}

  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
    InterruptState interrupt_state(shared_from_this());
    while (true) {
      const bool executed = op.ExecuteTask(context, gstate);
      if (op.FlushBatchData(context, gstate, gstate.output_gate,
                            interrupt_state)) {
        return TaskExecutionResult::TASK_BLOCKED;
      }
      if (!executed) {
        break;
      }
      if (mode == TaskExecutionMode::PROCESS_PARTIAL) {
        return TaskExecutionResult::TASK_NOT_FINISHED;
      }
    }
    event->FinishTask();
    return TaskExecutionResult::TASK_FINISHED;
  }

  std::string TaskType() const override {
    return "ProcessRemainingBatchesTask";
  }

 private:
  const PhysicalBatchCopyToFile& op;
  FixedBatchCopyGlobalState& gstate;
  ClientContext& context;
};

class ProcessRemainingBatchesEvent : public BasePipelineEvent {
 public:
  ProcessRemainingBatchesEvent(const PhysicalBatchCopyToFile& op_p,
                               FixedBatchCopyGlobalState& gstate_p,
                               Pipeline& pipeline_p, ClientContext& context)
    : BasePipelineEvent(pipeline_p),
      op(op_p),
      gstate(gstate_p),
      context(context) {}
  const PhysicalBatchCopyToFile& op;
  FixedBatchCopyGlobalState& gstate;
  ClientContext& context;

 public:
  void Schedule() override {
    std::vector<std::shared_ptr<Task>> tasks;
    for (idx_t i = 0; i < TaskScheduler::QueryThreads(context); i++) {
      auto process_task = std::make_unique<ProcessRemainingBatchesTask>(
        pipeline->executor, shared_from_this(), gstate, context, op);
      tasks.push_back(std::move(process_task));
    }
    D_ASSERT(!tasks.empty());
    SetTasks(std::move(tasks));
  }

  void FinishEvent() override {
    //! Now that all batches are processed we finish flushing the file to disk
    op.FinalFlush(context, gstate);
  }
};
//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType PhysicalBatchCopyToFile::FinalFlush(
  ClientContext& context, GlobalSinkState& gstate_p) const {
  auto& gstate = downCast<FixedBatchCopyGlobalState>(gstate_p);
  if (gstate.task_manager.TaskCount() != 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unexecuted tasks are remaining in "
                            "PhysicalFixedBatchCopy::FinalFlush!?"));
  }

  FlushBatchData(context, gstate_p, nullptr);
  if (gstate.scheduled_batch_index != gstate.flushed_batch_index) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Not all batches were flushed to disk - incomplete file?"));
  }
  gstate.memory_manager.FinalCheck();
  if (function.copy_to_finalize && gstate.global_state) {
    function.copy_to_finalize(context, *bind_data, *gstate.global_state);
    if (use_tmp_file) {
      PhysicalCopyToFile::MoveTmpFile(context, file_path);
    }
  }
  gstate.output_lifecycle.MarkSuccessful();
  return SinkFinalizeType::READY;
}

SinkFinalizeType PhysicalBatchCopyToFile::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& gstate = downCast<FixedBatchCopyGlobalState>(input.global_state);
  auto min_batch_index = idx_t(std::numeric_limits<int64_t>::max());
  // repartition any remaining batches
  RepartitionBatches(context, input.global_state, min_batch_index, true);
  // check if we have multiple tasks to execute
  if (gstate.task_manager.TaskCount() <= 1 && !gstate.output_gate) {
    // we don't - just execute the remaining task and finish flushing to disk
    ExecuteTasks(context, input.global_state);
    FinalFlush(context, input.global_state);
  } else {
    // we have multiple tasks remaining - launch an event to execute the tasks
    // in parallel
    auto new_event = std::make_shared<ProcessRemainingBatchesEvent>(
      *this, gstate, pipeline, context);
    event.InsertEvent(std::move(new_event));
  }
  return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Tasks
//===--------------------------------------------------------------------===//
class RepartitionedFlushTask : public BatchCopyTask {
 public:
  RepartitionedFlushTask() {}

  void Execute(const PhysicalBatchCopyToFile& op, ClientContext& context,
               GlobalSinkState& gstate_p) override {
    op.FlushBatchData(
      context, gstate_p,
      downCast<FixedBatchCopyGlobalState>(gstate_p).output_gate);
  }
};

class PrepareBatchTask : public BatchCopyTask {
 public:
  PrepareBatchTask(idx_t batch_index,
                   std::unique_ptr<FixedRawBatchData> batch_data_p)
    : batch_index(batch_index), batch_data(std::move(batch_data_p)) {}

  idx_t batch_index;
  std::unique_ptr<FixedRawBatchData> batch_data;

  void Execute(const PhysicalBatchCopyToFile& op, ClientContext& context,
               GlobalSinkState& gstate_p) override {
    auto& gstate = downCast<FixedBatchCopyGlobalState>(gstate_p);
    auto memory_usage = batch_data->memory_usage;
    const CopyFunctionBatchAnalyzer batch_analyzer(
      *batch_data->collection, op.batch_size, op.batch_size_bytes);
    auto prepared_batch =
      op.function.prepare_batch(context, *op.bind_data, *gstate.global_state,
                                std::move(batch_data->collection));
    gstate.AddBatchData(batch_index, std::move(prepared_batch), memory_usage,
                        batch_analyzer);
    if (batch_index == gstate.flushed_batch_index) {
      gstate.task_manager.AddTask(std::make_unique<RepartitionedFlushTask>());
    }
  }
};

//===--------------------------------------------------------------------===//
// Batch Data Handling
//===--------------------------------------------------------------------===//
void PhysicalBatchCopyToFile::AddRawBatchData(
  ClientContext& context, GlobalSinkState& gstate_p, idx_t batch_index,
  std::unique_ptr<FixedRawBatchData> raw_batch) const {
  auto& gstate = downCast<FixedBatchCopyGlobalState>(gstate_p);

  // add the batch index to the set of raw batches
  absl::MutexLock l(gstate.lock);
  auto entry = gstate.raw_batches.insert(
    std::make_pair(batch_index, std::move(raw_batch)));
  if (!entry.second) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Duplicate batch index ", batch_index,
                            " encountered in PhysicalFixedBatchCopy"));
  }
}

static bool CorrectSizeForBatch(const ColumnDataCollection& batch,
                                const optional_idx& batch_size,
                                const optional_idx& batch_size_bytes) {
  if (batch_size.GetIndex() == 0) {
    // a batch size of 0 indicates we are happy with any batch size
    return true;
  }

  const auto size_vector_diff =
    NumericCast<int64_t>(batch.Count()) -
    NumericCast<int64_t>(batch_size.GetIndex()) / STANDARD_VECTOR_SIZE;

  int64_t size_bytes_vector_diff = 0;
  if (batch_size_bytes.IsValid()) {
    const auto size_bytes_overshoot =
      NumericCast<int64_t>(batch.SizeInBytes()) -
      NumericCast<int64_t>(batch_size_bytes.GetIndex());
    const auto bytes_per_tuple =
      NumericCast<int64_t>(batch.SizeInBytes() / batch.Count()) + 1;
    size_bytes_vector_diff =
      size_bytes_overshoot / bytes_per_tuple / STANDARD_VECTOR_SIZE;
  }

  if (size_vector_diff == 0) {
    // The row count diff is within one vector, OK if byte size overshot 2
    // vectors or less
    return size_bytes_vector_diff <= 2;
  }

  if (size_bytes_vector_diff == 0) {
    // The byte size diff is within two vectors, OK if row count is low
    return size_vector_diff <= 0;
  }

  return false;
}

void PhysicalBatchCopyToFile::RepartitionBatches(ClientContext& context,
                                                 GlobalSinkState& gstate_p,
                                                 idx_t min_index,
                                                 bool final) const {
  auto& gstate = downCast<FixedBatchCopyGlobalState>(gstate_p);
  auto& task_manager = gstate.task_manager;

  // repartition batches until the min index is reached
  absl::MutexLock l(gstate.lock);
  if (gstate.raw_batches.empty()) {
    return;
  }
  if (!final) {
    if (gstate.any_finished) {
      // we only repartition in ::NextBatch if all threads are still busy
      // processing batches otherwise we might end up repartitioning a lot of
      // data with only a few threads remaining which causes erratic performance
      return;
    }
    // if this is not the final flush we first check if we have enough data to
    // merge past the batch threshold
    idx_t candidate_rows = 0;
    idx_t candidate_size_bytes = 0;
    for (auto entry = gstate.raw_batches.begin();
         entry != gstate.raw_batches.end(); entry++) {
      if (entry->first >= min_index) {
        // we have exceeded the minimum batch
        break;
      }
      candidate_rows += entry->second->collection->Count();
      candidate_size_bytes += entry->second->collection->SizeInBytes();
    }
    const CopyFunctionBatchAnalyzer batch_analyzer(
      candidate_rows, candidate_size_bytes, batch_size, batch_size_bytes);
    if (!batch_analyzer.MeetsFlushCriteria()) {
      // not enough rows/bytes - cancel!
      return;
    }
  }
  // gather all collections we can repartition
  idx_t max_batch_index = 0;
  std::vector<std::unique_ptr<FixedRawBatchData>> raw_batches;
  for (auto entry = gstate.raw_batches.begin();
       entry != gstate.raw_batches.end();) {
    if (entry->first >= min_index) {
      break;
    }
    max_batch_index = entry->first;
    raw_batches.push_back(std::move(entry->second));
    entry = gstate.raw_batches.erase(entry);
  }
  std::unique_ptr<FixedRawBatchData> append_batch;
  ColumnDataAppendState append_state;
  CopyBatchSlicer batch_slicer(children[0].get().GetTypes(), batch_size_bytes);
  // now perform the actual repartitioning
  for (auto& current_batch : raw_batches) {
    if (!append_batch) {
      const CopyFunctionBatchAnalyzer batch_analyzer(
        *current_batch->collection, batch_size, batch_size_bytes);
      if (batch_analyzer.IsAcceptable()) {
        // the collection is ~approximately equal to the batch size (off by at
        // most one vector) use it directly
        task_manager.AddTask(std::make_unique<PrepareBatchTask>(
          gstate.scheduled_batch_index++, std::move(current_batch)));
        current_batch.reset();
      } else if (!batch_analyzer.MeetsFlushCriteria()) {
        // the collection is smaller than the batch size - use it as a starting
        // point
        append_batch = std::move(current_batch);
        current_batch.reset();
      } else {
        // the collection is too large for a batch - we need to repartition
        // create an empty collection
        auto new_collection = std::make_unique<ColumnDataCollection>(
          context, children[0].get().GetTypes());
        new_collection->SetPartitionIndex(
          0);  // Makes the buffer manager less likely to spill this data
        append_batch =
          std::make_unique<FixedRawBatchData>(0U, std::move(new_collection));
      }
      if (append_batch) {
        append_batch->collection->InitializeAppend(append_state);
      }
    }
    if (!current_batch) {
      // we have consumed the collection already - no need to append
      continue;
    }
    auto& current_collection = *current_batch->collection;
    append_batch->memory_usage += current_batch->memory_usage;
    // iterate the collection while appending
    for (auto& chunk : current_collection.Chunks()) {
      idx_t offset = 0;
      while (offset < chunk.size()) {
        auto& slice =
          batch_slicer.Slice(chunk, offset, *append_batch->collection);
        append_batch->collection->Append(append_state, slice);
        const CopyFunctionBatchAnalyzer batch_analyzer(
          *append_batch->collection, batch_size, batch_size_bytes);
        if (!batch_analyzer.MeetsFlushCriteria()) {
          continue;  // the collection is still under the desired batch size
        }
        // the collection is full - move it to the result and create a new one
        task_manager.AddTask(std::make_unique<PrepareBatchTask>(
          gstate.scheduled_batch_index++, std::move(append_batch)));

        auto new_collection = std::make_unique<ColumnDataCollection>(
          context, children[0].get().GetTypes());
        new_collection->SetPartitionIndex(
          0);  // Makes the buffer manager less likely to spill this data
        append_batch =
          std::make_unique<FixedRawBatchData>(0U, std::move(new_collection));
        append_batch->collection->InitializeAppend(append_state);
      }
    }
  }
  if (append_batch && append_batch->collection->Count() > 0) {
    // if there are any remaining batches that are not filled up to the batch
    // size AND this is not the final collection re-add it to the set of raw
    // (to-be-merged) batches
    if (final || CorrectSizeForBatch(*append_batch->collection, batch_size,
                                     batch_size_bytes)) {
      task_manager.AddTask(std::make_unique<PrepareBatchTask>(
        gstate.scheduled_batch_index++, std::move(append_batch)));
    } else {
      gstate.raw_batches[max_batch_index] = std::move(append_batch);
    }
  }
}

bool PhysicalBatchCopyToFile::FlushBatchData(
  ClientContext& context, GlobalSinkState& gstate_p,
  optional_ptr<CopyOutputGate> gate,
  optional_ptr<const InterruptState> interrupt_state) const {
  auto& gstate = downCast<FixedBatchCopyGlobalState>(gstate_p);
  auto& memory_manager = gstate.memory_manager;

  // flush batch data to disk (if there are any to flush)
  // grab the flush lock - we can only call flush_batch with this lock
  // otherwise the data might end up in the wrong order
  {
    absl::MutexLock l(gstate.flush_lock);
    if (gstate.any_flushing) {
      return false;
    }
    gstate.any_flushing = true;
  }
  absl::Cleanup stop_flushing = [&] { gstate.any_flushing = false; };
  while (true) {
    std::unique_ptr<FixedPreparedBatchData> batch_data;
    {
      absl::MutexLock l(gstate.lock);
      if (gstate.batch_data.empty()) {
        // no batch data left to flush
        break;
      }
      auto entry = gstate.batch_data.begin();
      if (entry->first != gstate.flushed_batch_index) {
        // this entry is not yet ready to be flushed
        break;
      }
      if (entry->first < gstate.flushed_batch_index) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Batch index was out of order!?"));
      }
      if (gate) {
        if (interrupt_state && interrupt_state->CanCallback()) {
          if (gate->BlockSink(*interrupt_state)) {
            return true;
          }
        } else if (gate->Backlogged()) {
          break;
        }
      }
      batch_data = std::move(entry->second);
      gstate.batch_data.erase(entry);
    }
    DUCKDB_LOG(
      context, PhysicalOperatorLogType, *this, "PhysicalBatchCopyToFile",
      "FlushBatch",
      {{"file", file_path},
       {"rows", absl::StrCat(batch_data->batch_analyzer.current_batch_size)},
       {"size",
        absl::StrCat(batch_data->batch_analyzer.current_batch_size_bytes)},
       {"reason",
        magic_enum::enum_name(batch_data->batch_analyzer.ToReason())}});
    function.flush_batch(context, *bind_data, *gstate.global_state,
                         *batch_data->prepared_data);
    batch_data->prepared_data.reset();
    memory_manager.ReduceUnflushedMemory(batch_data->memory_usage);
    gstate.flushed_batch_index++;
  }
  return false;
}

//===--------------------------------------------------------------------===//
// Tasks
//===--------------------------------------------------------------------===//
bool PhysicalBatchCopyToFile::ExecuteTask(ClientContext& context,
                                          GlobalSinkState& gstate_p) const {
  auto& gstate = downCast<FixedBatchCopyGlobalState>(gstate_p);
  auto task = gstate.task_manager.GetTask();
  if (!task) {
    return false;
  }
  task->Execute(*this, context, gstate_p);
  return true;
}

void PhysicalBatchCopyToFile::ExecuteTasks(ClientContext& context,
                                           GlobalSinkState& gstate_p) const {
  while (ExecuteTask(context, gstate_p)) {
  }
}

//===--------------------------------------------------------------------===//
// Next Batch
//===--------------------------------------------------------------------===//
void PhysicalBatchCopyToFile::AddLocalBatch(ClientContext& context,
                                            GlobalSinkState& gstate_p,
                                            LocalSinkState& lstate) const {
  auto& state = downCast<FixedBatchCopyLocalState>(lstate);
  auto& gstate = downCast<FixedBatchCopyGlobalState>(gstate_p);
  auto& memory_manager = gstate.memory_manager;
  if (!state.collection || state.collection->Count() == 0) {
    return;
  }
  // we finished processing this batch
  // start flushing data
  auto min_batch_index = state.partition_info.min_batch_index.GetIndex();
  // push the raw batch data into the set of unprocessed batches
  auto raw_batch = std::make_unique<FixedRawBatchData>(
    state.local_memory_usage, std::move(state.collection));
  AddRawBatchData(context, gstate, state.batch_index.GetIndex(),
                  std::move(raw_batch));
  // attempt to repartition to our desired batch size
  RepartitionBatches(context, gstate, min_batch_index);
  // unblock tasks so they can help process batches (if any are blocked)
  bool any_unblocked;
  {
    absl::MutexLock guard(memory_manager.lock);
    any_unblocked = memory_manager.UnblockTasks();
  }
  // if any threads were unblocked they can pick up execution of the tasks
  // otherwise we will execute a task and flush here
  if (!any_unblocked) {
    //! Execute a single repartition task
    ExecuteTask(context, gstate);
    //! Flush batch data to disk (if any is ready)
    FlushBatchData(context, gstate, gstate.output_gate);
  }
}

SinkNextBatchType PhysicalBatchCopyToFile::NextBatch(
  ExecutionContext& context, OperatorSinkNextBatchInput& input) const {
  auto& lstate = input.local_state;
  auto& state = downCast<FixedBatchCopyLocalState>(lstate);
  auto& gstate = downCast<FixedBatchCopyGlobalState>(input.global_state);
  auto& memory_manager = gstate.memory_manager;

  // add the previously finished batch (if any) to the state
  AddLocalBatch(context.client, gstate, state);

  // update the minimum batch index
  memory_manager.UpdateMinBatchIndex(
    state.partition_info.min_batch_index.GetIndex());
  state.batch_index = lstate.partition_info.batch_index.GetIndex();

  state.InitializeCollection(context.client, *this);
  return SinkNextBatchType::READY;
}

SinkNextBatchType PhysicalBatchCopyToFile::UpdateMinBatchIndex(
  ExecutionContext&, OperatorSinkNextBatchInput& input) const {
  auto& gstate = downCast<FixedBatchCopyGlobalState>(input.global_state);
  gstate.memory_manager.UpdateMinBatchIndex(
    input.local_state.partition_info.min_batch_index.GetIndex());
  return SinkNextBatchType::READY;
}

std::unique_ptr<LocalSinkState> PhysicalBatchCopyToFile::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<FixedBatchCopyLocalState>(
    function.copy_to_initialize_local(context, *bind_data));
}

std::unique_ptr<GlobalSinkState> PhysicalBatchCopyToFile::GetGlobalSinkState(
  ClientContext& context) const {
  // request memory based on the minimum amount of memory per column
  auto minimum_memory_per_thread =
    BatchMemoryManager::MINIMUM_MEMORY_PER_COLUMN_PER_THREAD *
    children[0].get().GetTypes().size();
  auto result = std::make_unique<FixedBatchCopyGlobalState>(
    context, minimum_memory_per_thread);
  result->output_gate =
    sdb::ConnectionContext::Get(context).GetCopyOutputGate(file_path);
  if (write_empty_file) {
    // if we are writing the file also if it is empty - initialize now
    result->Initialize(context, *this);
  }
  return std::move(result);
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
SourceResultType PhysicalBatchCopyToFile::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& g = downCast<FixedBatchCopyGlobalState>(*sink_state);
  auto fp = use_tmp_file
              ? PhysicalCopyToFile::GetNonTmpFile(context.client, file_path)
              : file_path;
  switch (return_type) {
    case CopyFunctionReturnType::CHANGED_ROWS:
      chunk.data[0].Append(
        Value::BIGINT(NumericCast<int64_t>(g.rows_copied.load())));
      break;
    case CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST: {
      std::vector<Value> file_list;
      if (g.global_state) {
        file_list.emplace_back(std::move(fp));
      }
      chunk.data[0].Append(
        Value::BIGINT(NumericCast<int64_t>(g.rows_copied.load())));
      chunk.data[1].Append(
        Value::LIST(LogicalType::VARCHAR, std::move(file_list)));
      break;
    }
    case CopyFunctionReturnType::WRITTEN_FILE_STATISTICS: {
      if (g.written_file_info) {
        g.written_file_info->file_path = std::move(fp);
        PhysicalCopyToFile::ReturnStatistics(chunk, *g.written_file_info);
      }
      break;
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unknown CopyFunctionReturnType"));
  }

  return SourceResultType::FINISHED;
}

}  // namespace duckdb
