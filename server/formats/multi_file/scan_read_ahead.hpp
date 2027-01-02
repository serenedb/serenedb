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

#include <functional>
#include <map>
#include <vector>

#include "iresearch/io/files/async_memory_governor.hpp"
#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/execution/async_result.hpp"

namespace duckdb {

class ClientContext;
struct TableFunctionInput;

class ReadAheadJobCompletion {
 public:
  explicit ReadAheadJobCompletion(std::shared_ptr<TaskExecutor> executor_p)
    : executor(std::move(executor_p)), pending_io_tasks(0) {}

 public:
  //! Arm the completion for one I/O task, only called before the job becomes
  //! visible to other threads
  void AddIOTask() { ++pending_io_tasks; }
  //! Mark one I/O task as completed, waking the scan task when it was the last
  //! one
  void FinishIOTask();
  //! Try to park the calling scan task until the job's I/O completes, the last
  //! I/O task to finish wakes it.
  bool TryPark(const InterruptState& interrupt_state);
  //! Try to park the scan task through the table function's interrupt state,
  //! setting BLOCKED on success
  bool TryPark(TableFunctionInput& data_p);
  //! Block until the job's I/O completed, running scheduled I/O inline so
  //! progress does not depend on pool threads
  void WaitForIO();

 private:
  //! Executor holding the scheduled I/O, waiters drain it inline
  std::shared_ptr<TaskExecutor> executor;
  std::atomic<idx_t> pending_io_tasks;
  //! Holds the scan task parked on this job's I/O
  StateWithBlockableTasks parked_scan;
};

class HeldMemory {
 public:
  explicit HeldMemory(idx_t budget_p) : budget(budget_p) {}

  bool TryHold(idx_t bytes) {
    auto current = held.load(std::memory_order_relaxed);
    while (current == 0 || current + bytes <= budget) {
      if (held.compare_exchange_weak(current, current + bytes,
                                     std::memory_order_relaxed)) {
        return true;
      }
    }
    return false;
  }
  void Release(idx_t bytes) {
    held.fetch_sub(bytes, std::memory_order_relaxed);
  }

  std::atomic<idx_t> waiting_jobs{0};

 private:
  const idx_t budget;
  std::atomic<idx_t> held{0};
};

class MemoryHold {
 public:
  MemoryHold() = default;
  MemoryHold(const MemoryHold&) = delete;
  MemoryHold& operator=(const MemoryHold&) = delete;
  ~MemoryHold() { Release(); }

  bool TryGrow(HeldMemory& memory_p, idx_t more) {
    if (!memory_p.TryHold(more)) {
      return false;
    }
    memory = memory_p;
    bytes += more;
    return true;
  }
  void Release() {
    if (memory) {
      memory->Release(bytes);
      memory = nullptr;
      bytes = 0;
    }
  }

 private:
  optional_ptr<HeldMemory> memory;
  idx_t bytes = 0;
};

//! Base of the job types driven by ScanReadAhead
struct ScanReadAheadJob {
  virtual ~ScanReadAheadJob() = default;

  bool TryAdmit() {
    if (!waits_for) {
      return true;
    }
    if (!hold.TryGrow(*waits_for, waits_for_bytes)) {
      return false;
    }
    waits_for->waiting_jobs.fetch_sub(1, std::memory_order_relaxed);
    return true;
  }

  //! Settle in-flight I/O
  void SettleIO() {
    if (io_completion) {
      io_completion->WaitForIO();
      io_completion.reset();
    }
  }

  //! Batch index of this job, drives ordered queue admission.
  //! Producers must assign batch indexes densely from 0 in claim order
  idx_t batch_index = 0;
  //! Completion of the job's scheduled I/O
  std::shared_ptr<ReadAheadJobCompletion> io_completion;
  //! Total bytes of scheduled I/O for this job
  idx_t io_bytes = 0;
  MemoryHold hold;
  optional_ptr<HeldMemory> waits_for;
  idx_t waits_for_bytes = 0;

 private:
  ScanReadAheadJob() = default;
  ScanReadAheadJob(const ScanReadAheadJob&) = delete;
  ScanReadAheadJob& operator=(const ScanReadAheadJob&) = delete;
  template<typename JOB_STATE>
  friend struct ScanReadAheadJobWrapper;
};

//! Wraps job-specific state so in-flight I/O is settled before that state is
//! destroyed
template<typename JOB_STATE>
struct ScanReadAheadJobWrapper final : public ScanReadAheadJob,
                                       public JOB_STATE {
  ~ScanReadAheadJobWrapper() override { SettleIO(); }
};

//! Pool of scan states handed back by finished jobs, recycled so learned scan
//! state carries over to later jobs
template<typename STATE>
class ScanStatePool {
 public:
  void Push(std::unique_ptr<STATE> state) {
    absl::MutexLock guard(lock);
    states.push_back(std::move(state));
  }
  //! Pop a recycled state, returns null when none is available
  std::unique_ptr<STATE> TryPop() {
    absl::MutexLock guard(lock);
    if (states.empty()) {
      return nullptr;
    }
    auto state = std::move(states.back());
    states.pop_back();
    return state;
  }

 private:
  absl::Mutex lock;
  std::vector<std::unique_ptr<STATE>> states ABSL_GUARDED_BY(lock);
};

enum class ScanReadAheadProduce : uint8_t {
  DONE,
  SKIPPED,
};

//! Outcome of ScanReadAhead::AcquireJob
enum class ScanReadAheadAcquire : uint8_t {
  ACQUIRED,   //! a job with settled I/O is now held
  EXHAUSTED,  //! every job has been produced and claimed, the scan is done
  PARKED,  //! the scan task parked until the claimed job's I/O completes, the
           //! caller must yield
};

//! Drives read-ahead for a scan, its purpose is to keep several scan jobs
//! scheduled ahead of decoding. Job state is held in a ScanReadAheadJobWrapper,
//! callers claim jobs back with unique_ptr_cast.
class ScanReadAhead {
 public:
  static constexpr idx_t ROW_GROUP_JOB_BYTES = 16ULL * 1024 * 1024;

  ScanReadAhead(ClientContext& context, idx_t read_ahead_depth_p,
                idx_t min_job_bytes_p,
                std::unique_ptr<ManagedAsyncMemoryGovernor> memory_governor_p);
  ~ScanReadAhead();

  //! Create the read-ahead driver from the read_ahead_depth setting, returns
  //! null when read-ahead is disabled. -1 means automatic mode, unlimited depth
  //! with the backlog bounded by a temp-memory reservation.
  static std::unique_ptr<ScanReadAhead> Create(ClientContext& context,
                                               idx_t min_job_bytes);

 public:
  //! Claims the next job and schedules its I/O, filling io_tasks when the I/O
  //! was detached to the pool. The callback must assign the job's batch index,
  //! densely from 0 in claim order.
  using ProduceJobCallback = std::function<std::unique_ptr<ScanReadAheadJob>(
    std::vector<std::unique_ptr<AsyncTask>>& io_tasks,
    ScanReadAheadProduce& outcome)>;

  //! Settle the claimed job's scheduled I/O, blocking until it completed, and
  //! release its budget charge
  void WaitForJob(ScanReadAheadJob& job);
  //! Acquire the next job, producing and claiming as needed; on ACQUIRED the
  //! job's I/O has been settled. On PARKED the caller must yield holding the
  //! claimed job and settle it with WaitForJob when it resumes.
  ScanReadAheadAcquire AcquireJob(ClientContext& context,
                                  TableFunctionInput& data_p,
                                  const ProduceJobCallback& claim_and_schedule,
                                  std::unique_ptr<ScanReadAheadJob>& job);

  //! Push an error onto the async executor
  void PushError(irs::pg::SqlErrorData error) {
    executor->PushError(std::move(error));
  }

  //! Schedule a file-open closure on the async pool, opening files ahead of
  //! decoding cancel_fn runs instead when the open is retired without running,
  //! and must settle whatever a scan waits on
  void ScheduleFileOpen(std::function<void()> open_fn,
                        std::function<void()> cancel_fn);
  //! Whether another file-open may be scheduled without exceeding the
  //! open-ahead window
  bool CanScheduleOpen(idx_t files_open_ahead) const {
    return files_open_ahead < open_window;
  }
  //! Run one queued async task inline, returns false when none is queued
  bool TryRunPendingTask();
  //! Throw the first error recorded on the async executor, if there is one
  void ThrowIfError();
  void Resume() { resumes.fetch_add(1, std::memory_order_relaxed); }
  //! Cancel the tasks that have not started yet and wait for the ones that are
  //! running. The scheduled closures reference the scan they were scheduled
  //! for, so they must not outlive it
  void CancelAndDrain() { executor->CancelAndDrain(); }
  void SkipBatch(idx_t batch_index);

 private:
  //! Settles the reservation taken by TryReserveSlot
  struct ProducerReservation {
    explicit ProducerReservation(ScanReadAhead& read_ahead)
      : read_ahead(read_ahead) {}
    ~ProducerReservation() {
      if (!committed) {
        read_ahead.ReleaseSlot();
      }
      --read_ahead.active_producers;
    }

    ScanReadAhead& read_ahead;
    bool committed = false;
  };

  //! Try to produce one job into the queue.
  bool TryProduceJob(const ProduceJobCallback& claim_and_schedule,
                     bool& produced_ready);
  void AdmitPendingJobs() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  //! Check if scan is done, i.e., no more jobs to do
  bool IsDone() const;
  //! Whether any thread holds a reserved slot it has not pushed a job for yet
  bool HasActiveProducers() const { return active_producers.load() > 0; }
  //! Pop the oldest queued job, unless it has to wait for memory that other
  //! threads hold
  std::unique_ptr<ScanReadAheadJob> ClaimJob(bool& waits_for_memory);
  //! Whether jobs are held back from admission, used to detect gaps in the
  //! batch indexes on exhaustion
  bool HasPendingJobs() const {
    absl::MutexLock guard(lock);
    return !pending_jobs.empty();
  }
  //! Reserve an in-flight job slot for producing a job
  bool TryReserveSlot();
  //! Schedule the job's I/O and admit the job to the queue
  void PushJob(std::unique_ptr<ScanReadAheadJob> job,
               std::vector<std::unique_ptr<AsyncTask>> io_tasks);
  //! Release a read-ahead slot
  void ReleaseSlot();

 private:
  ClientContext& context;
  //! Maximum number of jobs scheduled ahead of decoding, unlimited in the -1
  //! auto mode
  const idx_t read_ahead_depth;
  const idx_t min_job_bytes;
  //! Async memory governor
  std::unique_ptr<ManagedAsyncMemoryGovernor> memory_governor;
  //! Maximum file-opens scheduled ahead of decoding on the async pool
  const idx_t open_window;
  //! Backlog budget granted by the reservation, refreshed whenever a job is
  //! pushed
  std::atomic<idx_t> backlog_budget{0};

  mutable absl::Mutex lock;
  irs::TrackedDeque<std::unique_ptr<ScanReadAheadJob>> ready_queue;
  //! Jobs pushed out of order, held back until all earlier batch indexes are
  //! admitted to the queue
  std::map<idx_t, std::unique_ptr<ScanReadAheadJob>, std::less<>,
           irs::TrackedAllocator<
             std::pair<const idx_t, std::unique_ptr<ScanReadAheadJob>>>>
    pending_jobs;
  //! The batch index the queue admits next
  idx_t next_batch_index = 0;
  //! Jobs scheduled ahead of decoding
  std::atomic<idx_t> active_jobs{0};
  //! Bytes of scheduled I/O that has not completed yet, released once the
  //! claimed job's I/O finished
  std::atomic<idx_t> pending_io_bytes{0};
  std::atomic<idx_t> resumes{0};
  std::atomic<idx_t> done_at_resumes{DConstants::INVALID_INDEX};
  //! Threads that reserved a slot but have not pushed their job yet
  std::atomic<idx_t> active_producers{0};
  //! Async I/O executor (async pool)
  std::shared_ptr<TaskExecutor> executor;
};

}  // namespace duckdb
