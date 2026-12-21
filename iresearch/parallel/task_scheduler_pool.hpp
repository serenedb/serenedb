//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parallel/task_scheduler_pool.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/common/atomic.hpp"
#include <vector>

namespace duckdb {

class TaskScheduler;
class DatabaseInstance;
struct TaskSchedulerThread;
struct TaskSchedulerSpare;

class TaskSchedulerPool {
public:
	explicit TaskSchedulerPool(DatabaseInstance &db);
	~TaskSchedulerPool();

public:
	void SetThreads(idx_t n);
	idx_t NumberOfThreads();
	void RelaunchThreads(TaskScheduler &scheduler, bool destroy);
	bool SpawnSpare(TaskScheduler &scheduler);

private:
	void ReapSpares();
	bool Rest(TaskScheduler &scheduler, TaskSchedulerSpare &spare);
	void StopSpares(TaskScheduler &scheduler);

	DatabaseInstance &db;
	//! The active background threads of the task scheduler
	std::vector<std::unique_ptr<TaskSchedulerThread>> threads;
	//! Markers used by the various threads, if the markers are set to "false" the thread execution is stopped
	std::vector<std::unique_ptr<std::atomic<bool>>> markers;
	//! Requested thread count (set by the 'threads' setting)
	std::atomic<idx_t> requested_thread_count;
	//! The amount of threads currently running
	std::atomic<idx_t> current_thread_count;
	absl::Mutex spare_lock;
	std::atomic<bool> spares_stopped {false};
	std::vector<std::unique_ptr<TaskSchedulerSpare>> spares;
	std::vector<TaskSchedulerSpare *> resting;
};

}; // namespace duckdb
