//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parallel/task_scheduler.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <array>
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/common.hpp"
#include <absl/synchronization/mutex.h>
#include <vector>
#include "iresearch/parallel/task.hpp"
#include "iresearch/common/enums/task_scheduler_type.hpp"
#include "iresearch/parallel/task_scheduler_queue.hpp"
#include "iresearch/parallel/task_scheduler_token.hpp"

#include <optional>
#include <span>

namespace duckdb {

class ClientContext;
struct DBConfig;
class DatabaseInstance;
class TaskScheduler;
class TaskSchedulerPool;
struct SchedulerWorker;

//! The TaskScheduler is responsible for managing tasks and threads
class TaskScheduler {
public:
	static constexpr idx_t MAX_WORKERS = 1024;

	explicit TaskScheduler(DatabaseInstance &db);
	~TaskScheduler();

	class [[nodiscard]] ScanBudget {
	public:
		explicit ScanBudget(TaskScheduler &scheduler) noexcept;
		~ScanBudget() noexcept;
		ScanBudget(const ScanBudget &) = delete;
		ScanBudget &operator=(const ScanBudget &) = delete;

		idx_t MaxThreads() const;

	private:
		TaskScheduler &scheduler;
		const idx_t concurrent;
	};

	//! Marks code that waits instead of computing: while it is open, the worker hands its CPU slot to a spare thread.
	//! Used for waits in the kernel or on another thread (fsync, events, futures, condition variables) and for remote
	//! reads (HTTP and S3, AI providers, PostgreSQL and ClickHouse clients). Background work that is not split into
	//! batches (compaction, refresh, cleanup, directory removal, ANN builds) runs as ASYNC tasks, which hold no slot.
	class BlockingScope {
	public:
		BlockingScope();
		explicit BlockingScope(bool wake);
		~BlockingScope();
		BlockingScope(const BlockingScope &) = delete;
		BlockingScope &operator=(const BlockingScope &) = delete;

	private:
		SchedulerWorker *worker;
	};

	//! Sets whose interrupt ends the waits that start on this thread while it is open
	class InterruptScope {
	public:
		//! No one's: cleanup that has to finish after a cancel, and work other queries wait on as well
		InterruptScope() : InterruptScope(nullptr) {
		}
		//! [account]'s: a query's work that runs on a thread of another account or of no task, as a shell's main thread
		explicit InterruptScope(std::shared_ptr<SchedulerAccount> account);
		~InterruptScope();
		InterruptScope(const InterruptScope &) = delete;
		InterruptScope &operator=(const InterruptScope &) = delete;

	private:
		friend class TaskScheduler;
		std::shared_ptr<SchedulerAccount> account;
		const InterruptScope *previous;
	};

	class DriverSlice {
	public:
		DriverSlice();
		~DriverSlice();
		DriverSlice(const DriverSlice &) = delete;
		DriverSlice &operator=(const DriverSlice &) = delete;

	private:
		int64_t previous;
	};

public:
	DUCKDB_API static TaskScheduler &GetScheduler(ClientContext &context);
	DUCKDB_API static TaskScheduler &GetScheduler(DatabaseInstance &db);

	std::shared_ptr<SchedulerAccount> CreateAccount(SchedulerClass scheduler_class);
	std::unique_ptr<ProducerToken> CreateProducer();
	std::unique_ptr<ProducerToken> CreateProducer(std::shared_ptr<SchedulerAccount> account);
	//! Returns the number of threads
	DUCKDB_API idx_t NumberOfThreads();
	//! Whether background workers run scheduled tasks, of either pool; without them a scheduled task runs only when
	//! a thread takes it from its producer
	DUCKDB_API bool HasWorkers() const;
	DUCKDB_API static idx_t QueryThreads(ClientContext &context);
	//! Returns the number of async threads
	DUCKDB_API idx_t NumberOfAsyncThreads();
	DUCKDB_API static idx_t QueryAsyncThreads(ClientContext &context);
	DUCKDB_API static TaskSchedulerType QueryAsyncPool(ClientContext &context);

	idx_t GetTaskCountForProducer(ProducerToken &token) const;

	//! Schedule a task to be executed by the task scheduler in the given pool
	void ScheduleTask(ProducerToken &producer, std::shared_ptr<Task> task, TaskSchedulerType pool_type);
	void ScheduleTasks(ProducerToken &producer, std::span<std::shared_ptr<Task>> tasks, TaskSchedulerType pool_type);
	//! Helpers for regular tasks
	void ScheduleTask(ProducerToken &producer, std::shared_ptr<Task> task);
	void ScheduleTasks(ProducerToken &producer, std::span<std::shared_ptr<Task>> tasks);
	void ScheduleConcurrentTask(ProducerToken &producer, std::shared_ptr<Task> task);
	void ScheduleConcurrentTasks(ProducerToken &producer, std::span<std::shared_ptr<Task>> tasks);
	//! Runs [task], which waits rather than computes, at once on a parked thread or a new spare, outside the CPU
	//! slots: a caller waiting for it then waits for no worker. False when no thread is parked and no spare may start
	bool StartBlockingTask(std::shared_ptr<Task> task);
	//! Fetches a task from a specific producer, returns true if successful or false if no tasks were available
	bool GetTaskFromProducer(ProducerToken &token, std::shared_ptr<Task> &task);
	//! Fetches a task from a specific producer, returns whether a task was found and assigned to `task`.
	bool GetTaskFromProducerLocked(ProducerToken &token, std::shared_ptr<Task> &task) ABSL_EXCLUSIVE_LOCKS_REQUIRED(token.producer_lock);
	//! Run tasks forever until "marker" is set to false, "marker" must remain valid until the thread is joined
	void ExecuteForever(std::atomic<bool> *marker);
	void ExecuteSpare(std::atomic<bool> *marker);
	void FlushThread();
	static constexpr int64_t INITIAL_FLUSH_WAIT = 500000;
	DUCKDB_API static bool ShouldYield();
	static bool ShouldYield(TaskExecutionMode mode) {
		return mode == TaskExecutionMode::PROCESS_PARTIAL && ShouldYield();
	}
	//! The account whose interrupt ends the waits of the running task: its own unless an InterruptScope sets another,
	//! none outside a task
	DUCKDB_API static std::shared_ptr<SchedulerAccount> CurrentAccount();

	//! Sets the amount of background threads to be used for execution, based on the number of total threads
	//! and the number of external threads. External threads, e.g. the main thread, will also be used for execution.
	//! Launches `total_threads - external_threads` background worker threads.
	void SetThreads(idx_t total_threads, idx_t external_threads);
	void SetAsyncThreads(idx_t n);
	void RelaunchThreads();
	//! Stop and join every worker thread in every pool without destroying the scheduler. Unlike SetThreads, this
	//! reaches zero regular workers (RelaunchThreads with destroy=true bypasses the clamp-to-one), so after it returns
	//! from a non-worker thread no worker is left running. Idempotent; the destructor runs the same loop.
	void Join();

	//! Yield to other threads
	static void YieldThread();
	//! Get the number of the CPU on which the calling thread is currently executing.
	//! Fallback to calling thread id if CPU number is not available.
	//! Result do not need to be exact 'return 0' is a valid fallback strategy
	static idx_t GetEstimatedCPUId();

private:
	friend struct ProducerToken;
	friend class TaskSchedulerPool;
	friend class TaskExecutor;

	void Enqueue(ProducerToken &producer, std::shared_ptr<Task> *tasks, idx_t count, TaskSchedulerType pool_type,
	             bool keep_in_task);
	void WorkerLoop(std::atomic<bool> *marker, bool spare);
	bool TakeTask(SchedulerWorker &worker, std::shared_ptr<Task> &task);
	bool TakeStarted(std::shared_ptr<Task> &task);
	void RunStarted(SchedulerWorker &worker, std::shared_ptr<Task> &task);
	void Arrive(SchedulerWorker &worker);
	void Leave(SchedulerWorker &worker);
	bool Rebind(SchedulerWorker &worker);
	void Unbind(SchedulerWorker &worker);
	void ReleaseClaims(SchedulerWorker &worker, bool wake = true);
	bool Park(SchedulerWorker &worker);
	void RunTask(SchedulerWorker &worker, std::shared_ptr<Task> &task);
	bool CheckLeave(SchedulerWorker &worker, int64_t slice);
	void ReleaseSlot(SchedulerWorker &worker, bool wake = true);
	void ReacquireSlot(SchedulerWorker &worker);
	void Unblock();
	void Wake(idx_t count, optional_ptr<SchedulerAccount> account);
	void ReleaseHandoff(SchedulerWorker &worker);
	bool LockToDispatch() ABSL_EXCLUSIVE_TRYLOCK_FUNCTION(true, queue.lock);
	std::shared_ptr<SchedulerAccount> Dispatch();
	SchedulerWorker *HandOffListed(idx_t reserved) ABSL_EXCLUSIVE_LOCKS_REQUIRED(queue.lock);
	void RestoreIdle(idx_t index);
	bool Register(SchedulerWorker &worker);
	void Unregister(SchedulerWorker &worker);
	bool ClearIdle(idx_t index);
	bool ClaimIdle(idx_t &index);
	bool SpawnSpare();
	bool RetireSpare(SchedulerWorker &worker, bool force);
	void RetireIdleSpare();
	void WakeAll();
	void SetTargetThreads(idx_t count);
	int64_t IdleWaitMicros(SchedulerWorker &worker);
	void IdleTimeout(SchedulerWorker &worker);

private:
	DatabaseInstance &db;
	//! Lock for modifying the thread count
	absl::Mutex thread_lock;
	std::unique_ptr<TaskSchedulerPool> pool;
	TaskSchedulerQueue queue;
	static constexpr idx_t WORKER_WORDS = MAX_WORKERS / 64;
	std::array<std::atomic<SchedulerWorker *>, MAX_WORKERS> workers {};
	std::array<std::atomic<uint64_t>, WORKER_WORDS> registered {};
	std::array<std::atomic<uint64_t>, WORKER_WORDS> idle_bits {};
	std::array<std::atomic<uint64_t>, WORKER_WORDS> spare_bits {};
	std::atomic<idx_t> idle_count {0};
	std::atomic<bool> lock_waiter {false};
	std::atomic<idx_t> waking {0};
	std::atomic<idx_t> blocked {0};
	std::atomic<idx_t> spares {0};
	std::atomic<idx_t> running {0};
	std::atomic<idx_t> target {0};
	std::atomic<idx_t> async_threads {0};
	absl::Mutex started_lock;
	std::vector<std::shared_ptr<Task>> started_tasks ABSL_GUARDED_BY(started_lock);
	std::atomic<idx_t> started_count {0};
	std::shared_ptr<SchedulerAccount> background_account;
	std::atomic<idx_t> parallel_scans {0};
};

} // namespace duckdb
