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
#include <memory>
#include <optional>
#include <span>
#include <thread>
#include <vector>

#include "iresearch/parallel/task.hpp"
#include "iresearch/parallel/task_scheduler_queue.hpp"
#include "iresearch/parallel/task_scheduler_token.hpp"
#include "iresearch/parallel/task_scheduler_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/sync/atomic.hpp"

namespace duckdb {

class ClientContext;
class TaskScheduler;
class TaskSchedulerPool;
struct SchedulerWorker;

//! The TaskScheduler is responsible for managing tasks and threads
class TaskScheduler {
 public:
  static constexpr idx_t MAX_WORKERS = 1024;

  TaskScheduler();
  ~TaskScheduler();

  //! Marks code that waits instead of computing: while it is open, the worker
  //! hands its CPU slot to a spare thread. Used for waits in the kernel or on
  //! another thread (fsync, events, futures, condition variables) and for
  //! remote reads (HTTP and S3, AI providers, PostgreSQL and ClickHouse
  //! clients). Background work that is not split into batches (compaction,
  //! refresh, cleanup, directory removal, ANN builds) runs as ASYNC tasks,
  //! which hold no slot.
  class BlockingScope {
   public:
    BlockingScope() : BlockingScope(true) {}
    explicit BlockingScope(bool wake);
    ~BlockingScope();
    BlockingScope(const BlockingScope&) = delete;
    BlockingScope& operator=(const BlockingScope&) = delete;

   private:
    SchedulerWorker* worker;
  };

  template<typename Ready>
  static void Await(absl::Mutex& mutex,
                    const Ready& ready) ABSL_NO_THREAD_SAFETY_ANALYSIS {
    if (!ready()) {
      const BlockingScope blocking;
      mutex.Await(absl::Condition{&ready});
    }
  }

  //! Sets whose interrupt ends the waits that start on this thread while it is
  //! open
  class InterruptScope {
   public:
    InterruptScope();
    //! [account]'s: a query's work that runs on a thread of another account or
    //! of no task, as a shell's main thread
    explicit InterruptScope(std::shared_ptr<SchedulerAccount> account);
    ~InterruptScope();
    InterruptScope(const InterruptScope&) = delete;
    InterruptScope& operator=(const InterruptScope&) = delete;

   private:
    friend class TaskScheduler;
    std::shared_ptr<SchedulerAccount> account;
    const InterruptScope* previous;
  };

  class DriverSlice {
   public:
    DriverSlice();
    ~DriverSlice();
    DriverSlice(const DriverSlice&) = delete;
    DriverSlice& operator=(const DriverSlice&) = delete;

   private:
    int64_t previous;
  };

 public:
  std::shared_ptr<SchedulerAccount> CreateAccount(
    SchedulerClass scheduler_class) {
    return std::make_shared<SchedulerAccount>(queue, scheduler_class);
  }
  std::unique_ptr<ProducerToken> CreateProducer();
  std::unique_ptr<ProducerToken> CreateProducer(
    std::shared_ptr<SchedulerAccount> account);
  //! Returns the number of threads
  idx_t NumberOfThreads();
  //! Whether background workers run scheduled tasks, of either pool; without
  //! them a scheduled task runs only when a thread takes it from its producer
  bool HasWorkers() const {
    return target.load(std::memory_order_relaxed) != 0;
  }
  bool HasFreeWorkers() const {
    return running.load(std::memory_order_relaxed) +
             waking.load(std::memory_order_relaxed) <
           target.load(std::memory_order_relaxed);
  }
  static idx_t QueryThreads(ClientContext& context);
  //! Returns the number of async threads
  idx_t NumberOfAsyncThreads() {
    return async_threads.load(std::memory_order_relaxed);
  }
  static idx_t QueryAsyncThreads(ClientContext& context);
  static TaskSchedulerType QueryAsyncPool(ClientContext& context) {
    return QueryAsyncThreads(context) == 0 ? TaskSchedulerType::REGULAR
                                           : TaskSchedulerType::ASYNC;
  }

  idx_t GetTaskCountForProducer(ProducerToken& token) const {
    return queue.GetTaskCountForProducer(token);
  }

  //! Schedule a task to be executed by the task scheduler in the given pool
  void ScheduleTask(ProducerToken& producer, std::shared_ptr<Task> task,
                    TaskSchedulerType pool_type = TaskSchedulerType::REGULAR) {
    Enqueue(producer, &task, 1, pool_type, true);
  }
  void ScheduleTasks(ProducerToken& producer,
                     std::span<std::shared_ptr<Task>> tasks,
                     TaskSchedulerType pool_type = TaskSchedulerType::REGULAR) {
    Enqueue(producer, tasks.data(), tasks.size(), pool_type, true);
  }
  void ScheduleConcurrentTask(ProducerToken& producer,
                              std::shared_ptr<Task> task) {
    Enqueue(producer, &task, 1, TaskSchedulerType::REGULAR, false);
  }
  void ScheduleConcurrentTasks(ProducerToken& producer,
                               std::span<std::shared_ptr<Task>> tasks) {
    Enqueue(producer, tasks.data(), tasks.size(), TaskSchedulerType::REGULAR,
            false);
  }
  //! Runs [task], which waits rather than computes, at once on a parked thread
  //! or a new spare, outside the CPU slots: a caller waiting for it then waits
  //! for no worker. False when no thread is parked and no spare may start
  bool StartBlockingTask(std::shared_ptr<Task> task);
  //! Fetches a task from a specific producer, returns true if successful or
  //! false if no tasks were available
  bool GetTaskFromProducer(ProducerToken& token, std::shared_ptr<Task>& task);
  //! Fetches a task from a specific producer, returns whether a task was found
  //! and assigned to `task`.
  bool GetTaskFromProducerLocked(ProducerToken& token,
                                 std::shared_ptr<Task>& task)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(token.producer_lock) {
    return queue.DequeueFromProducer(token, task);
  }
  //! Run tasks forever until "marker" is set to false, "marker" must remain
  //! valid until the thread is joined
  void ExecuteForever(std::atomic<bool>* marker) { WorkerLoop(marker, false); }
  void ExecuteSpare(std::atomic<bool>* marker) { WorkerLoop(marker, true); }
  void FlushThread();
  static constexpr int64_t INITIAL_FLUSH_WAIT = 500000;
  static bool ShouldYield();
  static bool ShouldYield(TaskExecutionMode mode) {
    return mode == TaskExecutionMode::PROCESS_PARTIAL && ShouldYield();
  }
  //! The account whose interrupt ends the waits of the running task: its own
  //! unless an InterruptScope sets another, none outside a task
  static std::shared_ptr<SchedulerAccount> CurrentAccount();

  void SetThreads(idx_t total, idx_t external);
  void SetAsyncThreads(idx_t n) {
    async_threads.store(n, std::memory_order_relaxed);
  }
  void RelaunchThreads();
  void InterruptBackground() { background_account->interrupts.Interrupt(); }
  void Join();

  //! Yield to other threads
  static void YieldThread() { std::this_thread::yield(); }
  //! Get the number of the CPU on which the calling thread is currently
  //! executing. Fallback to calling thread id if CPU number is not available.
  //! Result do not need to be exact 'return 0' is a valid fallback strategy
  static idx_t GetEstimatedCPUId();

 private:
  friend struct ProducerToken;
  friend class TaskSchedulerPool;
  friend class TaskExecutor;

  void Enqueue(ProducerToken& producer, std::shared_ptr<Task>* tasks,
               idx_t count, TaskSchedulerType pool_type, bool keep_in_task);
  void WorkerLoop(std::atomic<bool>* marker, bool spare);
  bool TakeTask(SchedulerWorker& worker, std::shared_ptr<Task>& task);
  bool TakeStarted(std::shared_ptr<Task>& task);
  void RunStarted(SchedulerWorker& worker, std::shared_ptr<Task>& task);
  void Arrive(SchedulerWorker& worker);
  void Leave(SchedulerWorker& worker);
  bool Rebind(SchedulerWorker& worker);
  void Unbind(SchedulerWorker& worker);
  void ReleaseClaims(SchedulerWorker& worker, bool wake = true);
  bool Park(SchedulerWorker& worker);
  void RunTask(SchedulerWorker& worker, std::shared_ptr<Task>& task);
  bool CheckLeave(SchedulerWorker& worker, int64_t slice);
  void ReleaseSlot(SchedulerWorker& worker, bool wake = true);
  void ReacquireSlot(SchedulerWorker& worker);
  void Unblock();
  void Wake(idx_t count, optional_ptr<SchedulerAccount> account);
  void ReleaseHandoff(SchedulerWorker& worker);
  bool LockToDispatch() ABSL_EXCLUSIVE_TRYLOCK_FUNCTION(true, queue.lock);
  std::shared_ptr<SchedulerAccount> Dispatch();
  SchedulerWorker* HandOffListed(idx_t reserved)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(queue.lock);
  void RestoreIdle(idx_t index);
  bool Register(SchedulerWorker& worker);
  void Unregister(SchedulerWorker& worker);
  bool ClearIdle(idx_t index);
  bool ClaimIdle(idx_t& index);
  bool SpawnSpare();
  bool RetireSpare(SchedulerWorker& worker, bool force);
  void RetireIdleSpare();
  void WakeAll();
  void SetTargetThreads(idx_t count);
  int64_t IdleWaitMicros(SchedulerWorker& worker);
  void IdleTimeout(SchedulerWorker& worker);

 private:
  std::unique_ptr<TaskSchedulerPool> pool;
  TaskSchedulerQueue queue;
  static constexpr idx_t WORKER_WORDS = MAX_WORKERS / 64;
  std::array<std::atomic<SchedulerWorker*>, MAX_WORKERS> workers{};
  std::array<std::atomic<uint64_t>, WORKER_WORDS> registered{};
  std::array<std::atomic<uint64_t>, WORKER_WORDS> idle_bits{};
  std::array<std::atomic<uint64_t>, WORKER_WORDS> spare_bits{};
  std::atomic<idx_t> idle_count{0};
  std::atomic<bool> lock_waiter{false};
  std::atomic<idx_t> waking{0};
  std::atomic<idx_t> blocked{0};
  std::atomic<idx_t> spares{0};
  std::atomic<idx_t> running{0};
  std::atomic<idx_t> target{0};
  std::atomic<idx_t> async_threads{0};
  absl::Mutex started_lock;
  std::vector<std::shared_ptr<Task>> started_tasks
    ABSL_GUARDED_BY(started_lock);
  std::atomic<idx_t> started_count{0};
  std::shared_ptr<SchedulerAccount> background_account;
};

}  // namespace duckdb
