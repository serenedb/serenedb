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

#include "server/formats/multi_file/scan_read_ahead.hpp"

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/type.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/function/table_function.hpp"
#include "server/session/log_types.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

void ReadAheadJobCompletion::AddIOTask() { ++pending_io_tasks; }

void ReadAheadJobCompletion::FinishIOTask() {
  const auto previous = pending_io_tasks.fetch_sub(1);
  D_ASSERT(previous > 0);
  if (previous > 1) {
    // I/O tasks still outstanding, nothing to wake yet
    return;
  }
  // wake the parked scan task, if any
  const absl::MutexLock guard{parked_scan.lock};
  parked_scan.UnblockTasks();
}

bool ReadAheadJobCompletion::TryPark(const InterruptState& interrupt_state) {
  // checking the pending count under the same lock FinishIOTask takes before
  // waking prevents lost wake-ups
  const absl::MutexLock guard{parked_scan.lock};
  if (pending_io_tasks.load() == 0) {
    return false;
  }
  return parked_scan.BlockTask(interrupt_state);
}

bool ReadAheadJobCompletion::TryPark(TableFunctionInput& data_p) {
  if (data_p.results_execution_mode !=
        AsyncResultsExecutionMode::TASK_EXECUTOR ||
      !data_p.interrupt_state) {
    return false;
  }
  if (!TryPark(*data_p.interrupt_state)) {
    return false;
  }
  data_p.async_result = AsyncResultType::BLOCKED;
  return true;
}

//! Throw when the query was interrupted, otherwise yield the thread
static void ScanReadAheadYield(ClientContext& context) {
  context.InterruptCheck();
  TaskScheduler::YieldThread();
}

void ReadAheadJobCompletion::WaitForIO() {
  std::shared_ptr<Task> task;
  while (pending_io_tasks.load() > 0) {
    // run scheduled I/O inline, the tasks may belong to any job but always make
    // progress
    if (executor->GetTask(task)) {
      task->Execute(TaskExecutionMode::PROCESS_ALL);
      task.reset();
      continue;
    }
    // the remaining I/O is running on other threads, wait for it to finish
    executor->WaitForProgress();
  }
}

//! Async task that runs one scan job's I/O and releases the job's pending count
//! when done.
class ReadAheadIOTask : public BaseExecutorTask {
 public:
  ReadAheadIOTask(TaskExecutor& executor, std::unique_ptr<AsyncTask> task_p,
                  std::shared_ptr<ReadAheadJobCompletion> completion_p)
    : BaseExecutorTask(executor),
      task(std::move(task_p)),
      completion(std::move(completion_p)) {
    completion->AddIOTask();
  }
  ~ReadAheadIOTask() override {
    // If we are done we decrement the pending
    completion->FinishIOTask();
  }

  void ExecuteTask() override {
    // Does the actual IO
    task->Execute();
  }

 private:
  std::unique_ptr<AsyncTask> task;
  std::shared_ptr<ReadAheadJobCompletion> completion;
};

//! Async task that opens one file ahead of decoding
class FileOpenTask : public BaseExecutorTask {
 public:
  FileOpenTask(TaskExecutor& executor, std::function<void()> open_fn_p,
               std::function<void()> cancel_fn_p)
    : BaseExecutorTask(executor),
      open_fn(std::move(open_fn_p)),
      cancel_fn(std::move(cancel_fn_p)) {}

  void ExecuteTask() override { open_fn(); }

  //! The open never runs, so settle the state the scan waits on - it only ever
  //! leaves OPENING in one of these two
  void Cancel() override { cancel_fn(); }

 private:
  std::function<void()> open_fn;
  std::function<void()> cancel_fn;
};

ScanReadAheadJob::~ScanReadAheadJob() = default;

ScanReadAhead::ScanReadAhead(
  ClientContext& context, idx_t read_ahead_depth_p, idx_t min_job_bytes_p,
  std::unique_ptr<ManagedAsyncMemoryGovernor> memory_governor_p)
  : context(context),
    read_ahead_depth(read_ahead_depth_p),
    min_job_bytes(min_job_bytes_p),
    memory_governor(std::move(memory_governor_p)),
    open_window(std::max<idx_t>(TaskScheduler::QueryAsyncThreads(context) * 2,
                                memory_governor ? 0 : read_ahead_depth)) {
  D_ASSERT(read_ahead_depth_p > 0);
  if (memory_governor) {
    memory_governor->UpdateReservation(std::max<idx_t>(min_job_bytes, 1));
  }
  backlog_budget = memory_governor ? memory_governor->BackpressureBudget()
                                   : std::numeric_limits<idx_t>::max();
  executor = std::make_shared<TaskExecutor>(context, TaskSchedulerType::ASYNC);
}

ScanReadAhead::~ScanReadAhead() { CancelAndDrain(); }

void ScanReadAhead::CancelAndDrain() { executor->CancelAndDrain(); }

std::unique_ptr<ScanReadAhead> ScanReadAhead::Create(ClientContext& context,
                                                     idx_t min_job_bytes) {
  if (!irs::Runtime::Get().Scheduler().HasWorkers() ||
      TaskScheduler::QueryAsyncThreads(context) == 0) {
    // read-ahead schedules its I/O on the async pool, without async threads
    // there is nothing to gain
    return nullptr;
  }
  const auto configured_depth = Settings::Get<ReadAheadDepthSetting>(context);
  if (configured_depth == 0) {
    return nullptr;
  }
  if (configured_depth < 0) {
    // automatic mode, unlimited depth, the backlog is bounded by a temp-memory
    // reservation instead
    return std::make_unique<ScanReadAhead>(
      context, std::numeric_limits<idx_t>::max(), min_job_bytes,
      std::make_unique<ManagedAsyncMemoryGovernor>(context));
  }
  return std::make_unique<ScanReadAhead>(
    context, NumericCast<idx_t>(configured_depth), min_job_bytes, nullptr);
}

bool ScanReadAhead::TryProduceJob(const ProduceJobCallback& claim_and_schedule,
                                  bool& produced_ready) {
  ThrowIfError();
  if (IsDone() || !TryReserveSlot()) {
    return false;
  }
  ProducerReservation reservation(*this);
  try {
    std::vector<std::unique_ptr<AsyncTask>> io_tasks;
    auto outcome = ScanReadAheadProduce::DONE;
    const auto resumes_before_claim = resumes.load(std::memory_order_relaxed);
    auto job = claim_and_schedule(io_tasks, outcome);
    if (!job) {
      if (outcome == ScanReadAheadProduce::SKIPPED) {
        return true;
      }
      // an async open that failed while we were claiming must fail the scan,
      // not quiet-finish it
      ThrowIfError();
      SDB_PARK_ONCE_ON_FAILURE("pause_read_ahead_exhausted");
      done_at_resumes.store(resumes_before_claim, std::memory_order_release);
      return false;
    }
    produced_ready = io_tasks.empty();
    PushJob(std::move(job), std::move(io_tasks));
    reservation.committed = true;
  } catch (...) {
    PushError(irs::pg::ToSqlError(std::current_exception()));
    throw;
  }
  return true;
}

bool ScanReadAhead::IsDone() const {
  return done_at_resumes.load(std::memory_order_acquire) ==
         resumes.load(std::memory_order_relaxed);
}

bool ScanReadAhead::HasActiveProducers() const {
  return active_producers.load() > 0;
}

std::unique_ptr<ScanReadAheadJob> ScanReadAhead::ClaimJob(
  bool& waits_for_memory) {
  absl::MutexLock guard(lock);
  if (ready_queue.empty()) {
    return nullptr;
  }
  if (!ready_queue.front()->TryAdmit()) {
    waits_for_memory = true;
    return nullptr;
  }
  auto job = std::move(ready_queue.front());
  ready_queue.pop_front();
  ReleaseSlot();
  return job;
}

void ScanReadAhead::WaitForJob(ScanReadAheadJob& job) {
  job.SettleIO();
  // the job's I/O has completed, release its budget charge
  pending_io_bytes -= job.io_bytes;
  job.io_bytes = 0;
  ThrowIfError();
}

ScanReadAheadAcquire ScanReadAhead::AcquireJob(
  ClientContext& context, TableFunctionInput& data_p,
  const ProduceJobCallback& claim_and_schedule,
  std::unique_ptr<ScanReadAheadJob>& job) {
  D_ASSERT(!job);
  while (true) {
    bool produced_ready = false;
    while (!produced_ready &&
           TryProduceJob(claim_and_schedule, produced_ready)) {
    }
    bool waits_for_memory = false;
    job = ClaimJob(waits_for_memory);
    if (!job && !waits_for_memory && IsDone() && !HasActiveProducers()) {
      // re-check the queue, a job may have been pushed between the claim and
      // the done check
      job = ClaimJob(waits_for_memory);
      if (!job && !waits_for_memory) {
        if (HasPendingJobs()) {
          // with no producers left the held-back jobs can never be admitted,
          // their rows would be lost
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG("Read-ahead exhausted with jobs still held back, batch "
                    "indexes must be gapless from 0"));
        }
        return ScanReadAheadAcquire::EXHAUSTED;
      }
    }
    if (waits_for_memory) {
      return ScanReadAheadAcquire::EXHAUSTED;
    }
    if (!job) {
      // another thread is between claiming an assignment and pushing its job,
      // wait for it
      ScanReadAheadYield(context);
      continue;
    }
    // park until the job's scheduled I/O completes, the last I/O task to finish
    // wakes the scan task
    if (job->io_completion->TryPark(data_p)) {
      return ScanReadAheadAcquire::PARKED;
    }
    // parking is not available to this caller or the I/O has already completed
    WaitForJob(*job);
    return ScanReadAheadAcquire::ACQUIRED;
  }
}

bool ScanReadAhead::TryReserveSlot() {
  const bool over_budget = pending_io_bytes.load() >= backlog_budget.load();
  const idx_t depth = over_budget ? 1 : read_ahead_depth;
  if (active_jobs.fetch_add(1) >= depth) {
    --active_jobs;
    return false;
  }
  ++active_producers;
  return true;
}

void ScanReadAhead::PushJob(std::unique_ptr<ScanReadAheadJob> job,
                            std::vector<std::unique_ptr<AsyncTask>> io_tasks) {
  // beyond its scheduled I/O a job carries scan-state overhead (row-group sized
  // decode buffers)
  auto completion = std::make_shared<ReadAheadJobCompletion>(executor);
  job->io_completion = completion;
  // wrap all reads before scheduling any, a wrapped task settles the completion
  // even when scheduling throws
  std::vector<std::unique_ptr<BaseExecutorTask>> read_tasks;
  read_tasks.reserve(io_tasks.size());
  for (auto& task : io_tasks) {
    job->io_bytes += task->GetIOSize();
    read_tasks.push_back(std::make_unique<ReadAheadIOTask>(
      *executor, std::move(task), completion));
  }
  job->io_bytes = std::max<idx_t>(job->io_bytes, min_job_bytes);
  pending_io_bytes += job->io_bytes;
  // schedule the reads detached on the async pool right away, logged under
  // their own label
  if (!read_tasks.empty()) {
    DUCKDB_LOG(context, AsyncTaskScheduleLogType, "READ_AHEAD",
               read_tasks.size());
  }
  for (auto& task : read_tasks) {
    executor->ScheduleTask(std::move(task));
  }
  absl::MutexLock guard(lock);
  if (memory_governor) {
    memory_governor->UpdateReservation(pending_io_bytes.load());
    backlog_budget = memory_governor->BackpressureBudget();
  }
  // producers push concurrently, so admit jobs to the queue in batch-index
  // order
  if (job->batch_index < next_batch_index ||
      !pending_jobs.emplace(job->batch_index, std::move(job)).second) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Read-ahead jobs must have unique batch indexes, "
                            "assigned densely from 0"));
  }
  AdmitPendingJobs();
}

void ScanReadAhead::SkipBatch(idx_t batch_index) {
  absl::MutexLock guard(lock);
  if (batch_index < next_batch_index ||
      !pending_jobs.emplace(batch_index, nullptr).second) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Read-ahead jobs must have unique batch indexes, "
                            "assigned densely from 0"));
  }
  AdmitPendingJobs();
}

void ScanReadAhead::AdmitPendingJobs() {
  while (!pending_jobs.empty() &&
         pending_jobs.begin()->first == next_batch_index) {
    if (pending_jobs.begin()->second) {
      ready_queue.push_back(std::move(pending_jobs.begin()->second));
    }
    pending_jobs.erase(pending_jobs.begin());
    next_batch_index++;
  }
}

void ScanReadAhead::PushError(irs::pg::SqlErrorData error) {
  executor->PushError(std::move(error));
}

void ScanReadAhead::ScheduleFileOpen(std::function<void()> open_fn,
                                     std::function<void()> cancel_fn) {
  executor->ScheduleTask(std::make_unique<FileOpenTask>(
    *executor, std::move(open_fn), std::move(cancel_fn)));
}

bool ScanReadAhead::CanScheduleOpen(idx_t files_open_ahead) const {
  return files_open_ahead < open_window;
}

bool ScanReadAhead::TryRunPendingTask() {
  std::shared_ptr<Task> task;
  if (!executor->GetTask(task)) {
    return false;
  }
  task->Execute(TaskExecutionMode::PROCESS_ALL);
  return true;
}

void ScanReadAhead::ThrowIfError() {
  if (executor->HasError()) {
    executor->ThrowError();
  }
}

void ScanReadAhead::ReleaseSlot() {
  D_ASSERT(active_jobs.load() > 0);
  active_jobs--;
}

}  // namespace duckdb
