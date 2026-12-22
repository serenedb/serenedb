//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/physical_operator_states.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/operator_result_type.hpp"
#include "iresearch/common/enums/physical_operator_type.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/execution/execution_context.hpp"
#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/execution/partition_info.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
class Event;
class Executor;
class PhysicalOperator;
class Pipeline;
class PipelineBuildState;
class MetaPipeline;
class InterruptState;

// LCOV_EXCL_START
class OperatorState : public irs::utils::Castable {
public:
	virtual ~OperatorState() {
	}

	virtual void Finalize(const PhysicalOperator &op, ExecutionContext &context) {
	}

	virtual bool SupportsReuse() const {
		return false;
	}

	virtual void Reset() {
	}
};

class GlobalOperatorState : public irs::utils::Castable {
public:
	virtual ~GlobalOperatorState() {
	}

	virtual idx_t MaxThreads(idx_t source_max_threads) {
		return source_max_threads;
	}
};

class GlobalSinkState : public StateWithBlockableTasks, public irs::utils::Castable {
public:
	GlobalSinkState() : state(SinkFinalizeType::READY) {
	}
	virtual ~GlobalSinkState() {
	}

	SinkFinalizeType state;

	virtual bool SupportsReuse() const {
		return false;
	}

	virtual void Reset(ClientContext &context) {
		absl::MutexLock guard(lock);
		ResetBlocking();
		state = SinkFinalizeType::READY;
	}

	virtual void ResetForThreads(ClientContext &context, idx_t thread_count) {
		Reset(context);
	}

	virtual idx_t MaxThreads(idx_t source_max_threads) {
		return source_max_threads;
	}
};

class LocalSinkState : public irs::utils::Castable {
public:
	virtual ~LocalSinkState() {
	}

	//! Source partition info
	SourcePartitionInfo partition_info;

	virtual bool SupportsReuse() const {
		return false;
	}

	virtual void Reset(ExecutionContext &context, GlobalSinkState &gstate) {
	}
};

class GlobalSourceState : public StateWithBlockableTasks, public irs::utils::Castable {
public:
	virtual ~GlobalSourceState() {
	}

	virtual idx_t MaxThreads() {
		return 1;
	}

	virtual bool SupportsReuse() const {
		return false;
	}

	virtual void Reset(ClientContext &context) {
		enough_rows = false;
		absl::MutexLock guard(lock);
		ResetBlocking();
	}

	std::atomic<bool> enough_rows {false};
};

class LocalSourceState : public irs::utils::Castable {
public:
	virtual ~LocalSourceState() {
	}

	virtual bool SupportsReuse() const {
		return false;
	}

	virtual void Reset(ExecutionContext &context, GlobalSourceState &gstate) {
	}
};

struct OperatorSinkInput {
	GlobalSinkState &global_state;
	LocalSinkState &local_state;
	InterruptState &interrupt_state;
};

struct OperatorSourceInput {
	GlobalSourceState &global_state;
	LocalSourceState &local_state;
	InterruptState &interrupt_state;
	SourceBatchIndexState batch_index_state = SourceBatchIndexState::UNCHANGED;
};

struct OperatorSinkCombineInput {
	GlobalSinkState &global_state;
	LocalSinkState &local_state;
	InterruptState &interrupt_state;
};

struct OperatorSinkFinalizeInput {
	GlobalSinkState &global_state;
	InterruptState &interrupt_state;
};

struct OperatorFinalizeInput {
	GlobalOperatorState &global_state;
	InterruptState &interrupt_state;
};

struct OperatorSinkNextBatchInput {
	GlobalSinkState &global_state;
	LocalSinkState &local_state;
	InterruptState &interrupt_state;
};

// LCOV_EXCL_STOP

} // namespace duckdb
