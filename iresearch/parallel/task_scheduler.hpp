//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parallel/task_scheduler.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/array.hpp"
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/mutex.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/parallel/task.hpp"
#include "iresearch/common/enums/task_scheduler_type.hpp"
#include "iresearch/parallel/task_scheduler_queue.hpp"
#include "iresearch/parallel/task_scheduler_token.hpp"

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

	shared_ptr<SchedulerAccount> CreateAccount(SchedulerClass scheduler_class);
	unique_ptr<ProducerToken> CreateProducer();
	unique_ptr<ProducerToken> CreateProducer(shared_ptr<SchedulerAccount> account);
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

	idx_t GetNumberOfTasks() const;
	idx_t GetTaskCountForProducer(ProducerToken &token) const;

	//! Schedule a task to be executed by the task scheduler in the given pool
	void ScheduleTask(ProducerToken &producer, shared_ptr<Task> task, TaskSchedulerType pool_type);
	void ScheduleTasks(ProducerToken &producer, std::span<shared_ptr<Task>> tasks, TaskSchedulerType pool_type);
	//! Helpers for regular tasks
	void ScheduleTask(ProducerToken &producer, shared_ptr<Task> task);
	void ScheduleTasks(ProducerToken &producer, std::span<shared_ptr<Task>> tasks);
	void ScheduleConcurrentTask(ProducerToken &producer, shared_ptr<Task> task);
	void ScheduleConcurrentTasks(ProducerToken &producer, std::span<shared_ptr<Task>> tasks);
	//! Runs [task], which waits rather than computes, at once on a parked thread or a new spare, outside the CPU
	//! slots: a caller waiting for it then waits for no worker. False when no thread is parked and no spare may start
	bool StartBlockingTask(shared_ptr<Task> task);
	//! Fetches a task from a specific producer, returns true if successful or false if no tasks were available
	bool GetTaskFromProducer(ProducerToken &token, shared_ptr<Task> &task);
	//! Fetches a task from a specific producer, returns whether a task was found and assigned to `task`.
	bool GetTaskFromProducerLocked(ProducerToken &token, shared_ptr<Task> &task) DUCKDB_REQUIRES(token.producer_lock);
	//! Run tasks forever until "marker" is set to false, "marker" must remain valid until the thread is joined
	void ExecuteForever(atomic<bool> *marker);
	void ExecuteSpare(atomic<bool> *marker);
	//! Run tasks until `marker` is set to false, `max_tasks` have been completed, or until there are no more tasks
	//! available. Returns the number of tasks that were completed.
	idx_t ExecuteTasks(atomic<bool> *marker, idx_t max_tasks);
	//! Run tasks until `max_tasks` have been completed, or until there are no more tasks available
	void ExecuteTasks(idx_t max_tasks);
	//! Send signals to n threads, signalling for them to wake up and attempt to execute a task
	void Signal(idx_t n);
	DUCKDB_API static bool ShouldYield();
	static bool ShouldYield(TaskExecutionMode mode) {
		return mode == TaskExecutionMode::PROCESS_PARTIAL && ShouldYield();
	}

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

	void Enqueue(ProducerToken &producer, shared_ptr<Task> *tasks, idx_t count, TaskSchedulerType pool_type,
	             bool keep_in_task);
	void WorkerLoop(atomic<bool> *marker, bool spare);
	bool TakeTask(SchedulerWorker &worker, shared_ptr<Task> &task);
	bool TakeStarted(shared_ptr<Task> &task);
	void RunStarted(SchedulerWorker &worker, shared_ptr<Task> &task);
	void Arrive(SchedulerWorker &worker);
	void Leave(SchedulerWorker &worker);
	bool Rebind(SchedulerWorker &worker);
	void Unbind(SchedulerWorker &worker);
	void ReleaseClaims(SchedulerWorker &worker, bool wake = true);
	bool Park(SchedulerWorker &worker);
	void RunTask(SchedulerWorker &worker, shared_ptr<Task> &task);
	bool CheckLeave(SchedulerWorker &worker, int64_t slice);
	void ReleaseSlot(SchedulerWorker &worker, bool wake = true);
	void ReacquireSlot(SchedulerWorker &worker);
	void Unblock();
	void Wake(idx_t count, optional_ptr<SchedulerAccount> account);
	void ReleaseHandoff(SchedulerWorker &worker);
	bool LockToDispatch() DUCKDB_TRY_ACQUIRE(true, queue.lock);
	shared_ptr<SchedulerAccount> Dispatch();
	SchedulerWorker *HandOffListed(idx_t reserved) DUCKDB_REQUIRES(queue.lock);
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
	mutex thread_lock;
	unique_ptr<TaskSchedulerPool> pool;
	TaskSchedulerQueue queue;
	static constexpr idx_t WORKER_WORDS = MAX_WORKERS / 64;
	array<atomic<SchedulerWorker *>, MAX_WORKERS> workers {};
	array<atomic<uint64_t>, WORKER_WORDS> registered {};
	array<atomic<uint64_t>, WORKER_WORDS> idle_bits {};
	array<atomic<uint64_t>, WORKER_WORDS> spare_bits {};
	atomic<idx_t> idle_count {0};
	atomic<bool> lock_waiter {false};
	atomic<idx_t> waking {0};
	atomic<idx_t> blocked {0};
	atomic<idx_t> spares {0};
	atomic<idx_t> running {0};
	atomic<idx_t> target {0};
	atomic<idx_t> async_threads {0};
	annotated_mutex started_lock;
	vector<shared_ptr<Task>> started_tasks DUCKDB_GUARDED_BY(started_lock);
	atomic<idx_t> started_count {0};
	shared_ptr<SchedulerAccount> background_account;
};

} // namespace duckdb
