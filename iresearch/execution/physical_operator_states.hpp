////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/operator_result_type.hpp"
#include "iresearch/common/enums/physical_operator_type.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/execution/execution_context.hpp"
#include "iresearch/execution/partition_info.hpp"
#include "iresearch/parallel/interrupt.hpp"

namespace duckdb {

class Event;
class Executor;
class PhysicalOperator;
class Pipeline;
class PipelineBuildState;
class MetaPipeline;
class InterruptState;

// LCOV_EXCL_START
class OperatorState {
 public:
  virtual ~OperatorState() = default;

  virtual void Finalize(const PhysicalOperator& op, ExecutionContext& context) {
  }

  virtual bool SupportsReuse() const { return false; }

  virtual void Reset() {}

  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }
};

class GlobalOperatorState {
 public:
  virtual ~GlobalOperatorState() = default;

  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }

  virtual idx_t MaxThreads(idx_t source_max_threads) {
    return source_max_threads;
  }
};

class GlobalSinkState : public StateWithBlockableTasks {
 public:
  GlobalSinkState() : state(SinkFinalizeType::READY) {}
  virtual ~GlobalSinkState() = default;

  SinkFinalizeType state;

  virtual bool SupportsReuse() const { return false; }

  virtual void Reset(ClientContext& context) {
    absl::MutexLock guard(lock);
    ResetBlocking();
    state = SinkFinalizeType::READY;
  }

  virtual void ResetForThreads(ClientContext& context, idx_t thread_count) {
    Reset(context);
  }

  virtual void AdjustRescheduledWorkers(ClientContext& context,
                                        idx_t scheduled_workers) {}

  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }

  virtual idx_t MaxThreads(idx_t source_max_threads) {
    return source_max_threads;
  }
};

class LocalSinkState {
 public:
  virtual ~LocalSinkState() = default;

  //! Source partition info
  SourcePartitionInfo partition_info;

  virtual bool SupportsReuse() const { return false; }

  virtual void Reset(ExecutionContext& context, GlobalSinkState& gstate) {}

  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }
};

class GlobalSourceState : public StateWithBlockableTasks {
 public:
  virtual ~GlobalSourceState() = default;

  virtual idx_t MaxThreads() { return 1; }

  virtual bool SupportsReuse() const { return false; }

  virtual void Reset(ClientContext& context) {
    enough_rows = false;
    absl::MutexLock guard(lock);
    ResetBlocking();
  }

  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }

  std::atomic<bool> enough_rows{false};
};

class LocalSourceState {
 public:
  virtual ~LocalSourceState() = default;

  virtual bool SupportsReuse() const { return false; }

  virtual void Reset(ExecutionContext& context, GlobalSourceState& gstate) {}

  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }
};

struct OperatorSinkInput {
  GlobalSinkState& global_state;
  LocalSinkState& local_state;
  InterruptState& interrupt_state;
};

struct OperatorSourceInput {
  GlobalSourceState& global_state;
  LocalSourceState& local_state;
  InterruptState& interrupt_state;
  SourceBatchIndexState batch_index_state = SourceBatchIndexState::UNCHANGED;
};

struct OperatorSinkCombineInput {
  GlobalSinkState& global_state;
  LocalSinkState& local_state;
  InterruptState& interrupt_state;
};

struct OperatorSinkFinalizeInput {
  GlobalSinkState& global_state;
  InterruptState& interrupt_state;
};

struct OperatorFinalizeInput {
  GlobalOperatorState& global_state;
  InterruptState& interrupt_state;
};

struct OperatorSinkNextBatchInput {
  GlobalSinkState& global_state;
  LocalSinkState& local_state;
  InterruptState& interrupt_state;
};

// LCOV_EXCL_STOP

}  // namespace duckdb
