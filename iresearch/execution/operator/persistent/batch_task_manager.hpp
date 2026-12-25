//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/persistent/batch_task_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"
#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include <queue>

namespace duckdb {

template <class TASK>
class BatchTaskManager {
public:
	void AddTask(std::unique_ptr<TASK> task) {
		absl::MutexLock l(task_lock);
		task_queue.push(std::move(task));
	}

	std::unique_ptr<TASK> GetTask() {
		absl::MutexLock l(task_lock);
		if (task_queue.empty()) {
			return nullptr;
		}
		auto entry = std::move(task_queue.front());
		task_queue.pop();
		return entry;
	}

	idx_t TaskCount() {
		absl::MutexLock l(task_lock);
		return task_queue.size();
	}

private:
	absl::Mutex task_lock;
	//! The task queue for the batch copy to file
	std::queue<std::unique_ptr<TASK>> task_queue;
};

} // namespace duckdb
