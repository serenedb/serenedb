#pragma once

#include "iresearch/iceberg/catalog/rest/iceberg_request_task.hpp"
#include "iresearch/parallel/interrupt_listeners.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parallel/task_scheduler_token.hpp"

namespace duckdb {

//! Schedules owned requests on one producer and drains them when this scope ends.
//! The caller must keep the context and catalog alive; publication remains the caller's responsibility.
class IcebergRequestExecutor {
public:
	IcebergRequestExecutor(ClientContext &context, IcebergCatalog &catalog)
	    : context(context), catalog(catalog), executor(context, TaskSchedulerType::ASYNC) {
	}

	template <class REQUEST>
	std::shared_ptr<IcebergRequestResult<typename REQUEST::Result>> Schedule(REQUEST request) {
		auto result = std::make_shared<IcebergRequestResult<typename REQUEST::Result>>();
		executor.ScheduleTask(
		    std::make_unique<IcebergRequestTask<REQUEST>>(executor, context, catalog, std::move(request), result));
		return result;
	}

	//! Consume a result scheduled by this executor, leaving the caller available to refill its request window.
	//! Other requests and task cleanup may still be running when this returns.
	template <class RESULT>
	RESULT WaitAndTakeResult(IcebergRequestResult<RESULT> &result) {
		WaitUntilReady(result);
		return result.TakeResult();
	}

	//! Wait without consuming, so callers can discard responses superseded by transaction-local state.
	template <class RESULT>
	void WaitUntilReady(IcebergRequestResult<RESULT> &result) {
		InterruptFlag interrupted(&context.GetSchedulerAccount()->interrupts, result.lock);
		while (true) {
			context.InterruptCheck();
			if (executor.HasError()) {
				executor.ThrowError();
			}
			if (result.IsReady()) {
				return;
			}
			std::shared_ptr<Task> task;
			// With dedicated async workers, borrowing a request can block the caller after its awaited result
			// is ready, leaving completed window slots unfilled. Help only when no async workers are available.
			if (TaskScheduler::QueryAsyncThreads(context) == 0 && executor.GetTask(task)) {
				const auto task_result = task->Execute(TaskExecutionMode::PROCESS_ALL);
				D_ASSERT(task_result != TaskExecutionResult::TASK_NOT_FINISHED);
				continue;
			}
			absl::MutexLock guard(result.lock);
			auto settled = [&]() {
				return result.ready || interrupted.Raised();
			};
			if (!settled()) {
				TaskScheduler::BlockingScope blocking;
				result.lock.Await(absl::Condition(&settled));
			}
		}
	}

	//! Executor failures abort the operation; individual request failures are handled by the caller.
	bool HasError() {
		return executor.HasError();
	}

	//! Join at the operation boundary and surface executor failures. Destruction cancels and drains on unwind.
	void Drain() {
		executor.WorkOnTasks();
		context.InterruptCheck();
	}

private:
	ClientContext &context;
	IcebergCatalog &catalog;
	TaskExecutor executor;
};

} // namespace duckdb
