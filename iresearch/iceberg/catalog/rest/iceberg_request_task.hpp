#pragma once

#include "iresearch/common/error_data.hpp"
#include "iresearch/common/mutex.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/shared_ptr.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/task_executor.hpp"

namespace duckdb {

class IcebergCatalog;

//! One task publishes this result and one caller consumes it. Completion is independent of executor draining.
//! The task retains the result holder. The execution context and catalog must outlive the executor's tasks.
template <class RESULT>
class IcebergRequestResult {
public:
	bool IsReady() const {
		lock_guard<mutex> guard(lock);
		return ready;
	}

	RESULT TakeResult() {
		lock_guard<mutex> guard(lock);
		if (!ready) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Iceberg request result is not ready"));
		}
		if (error.HasError()) {
			error.Throw();
		}
		if (!result) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Iceberg request result was already consumed"));
		}
		auto value = std::move(*result);
		result.reset();
		return value;
	}

private:
	friend class IcebergRequestExecutor;
	template <class REQUEST>
	friend class IcebergRequestTask;

	void SetResult(RESULT value) {
		lock_guard<mutex> guard(lock);
		D_ASSERT(!ready);
		result.emplace(std::move(value));
		ready = true;
	}

	void SetError(ErrorData value) {
		lock_guard<mutex> guard(lock);
		D_ASSERT(!ready);
		error = std::move(value);
		ready = true;
	}

	mutable mutex lock;
	bool ready = false;
	//! An engaged outer optional can contain an empty RESULT optional (a successfully refused listing).
	optional<RESULT> result;
	ErrorData error;
};

//! Executes an owned request without retaining catalog entries or publishing its response.
//! Scheduling, draining, and handling request failures remain the caller's responsibility.
template <class REQUEST>
class IcebergRequestTask : public BaseExecutorTask {
public:
	using Result = typename REQUEST::Result;

	IcebergRequestTask(TaskExecutor &executor, ClientContext &context, IcebergCatalog &catalog, REQUEST request,
	                   shared_ptr<IcebergRequestResult<Result>> result)
	    : BaseExecutorTask(executor), context(context), catalog(catalog), request(std::move(request)),
	      result(std::move(result)) {
	}

	void ExecuteTask() override {
		if (context.IsInterrupted()) {
			ErrorData error(SQL_ERROR_DATA(ERR_CODE(ERRCODE_QUERY_CANCELED),
			                               ERR_MSG("canceling statement due to user request")));
			result->SetError(error);
			error.Throw();
		}
		try {
			result->SetResult(request.Execute(context, catalog));
		} catch (std::exception &ex) {
			// Let the caller decide whether a request failure aborts the operation or is only a warning.
			result->SetError(ErrorData(ex));
		} catch (...) {
			result->SetError(ErrorData("Unknown exception while executing an Iceberg catalog request"));
			throw;
		}
	}

	void Cancel() override {
		result->SetError(ERROR_DATA(ERR_CODE(ERRCODE_QUERY_CANCELED), ERR_MSG("canceling statement due to user request"),
		                            ERR_DETAIL("Iceberg catalog request was cancelled")));
	}

	string TaskType() const override {
		return "IcebergRequestTask";
	}

private:
	ClientContext &context;
	IcebergCatalog &catalog;
	REQUEST request;
	shared_ptr<IcebergRequestResult<Result>> result;
};

} // namespace duckdb
