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

#include <functional>
#include <vector>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/operator_result_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/context.hpp"
#include "server/execution/operator_type.hpp"
#include "server/execution/partition_info.hpp"

namespace duckdb {

class PhysicalOperator;
class InterruptState;

class OperatorState {
 public:
  virtual ~OperatorState() = default;

  virtual void Finalize(const PhysicalOperator& op, ExecutionContext& context) {
  }

  virtual bool SupportsReuse() const { return false; }

  virtual void Reset() {}
};

class GlobalOperatorState {
 public:
  virtual ~GlobalOperatorState() = default;

  virtual idx_t MaxThreads(idx_t source_max_threads) {
    return source_max_threads;
  }
};

class GlobalSinkState : public StateWithBlockableTasks {
 public:
  GlobalSinkState() {}
  virtual ~GlobalSinkState() = default;

  SinkFinalizeType state{SinkFinalizeType::READY};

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
};

class GlobalSourceState : public StateWithBlockableTasks {
 public:
  virtual ~GlobalSourceState() = default;

  virtual idx_t MaxThreads() { return 1; }
  virtual idx_t MaxThreadsInOrder() { return MaxThreads(); }
  virtual idx_t FirstThreads() { return MaxThreads(); }
  virtual void HoldBack(idx_t threads, std::function<void(idx_t)> start) {}

  virtual bool SupportsReuse() const { return false; }

  virtual void Reset(ClientContext& context) {
    enough_rows = false;
    absl::MutexLock guard(lock);
    ResetBlocking();
  }

  std::atomic<bool> enough_rows{false};
};

class LocalSourceState {
 public:
  virtual ~LocalSourceState() = default;

  virtual bool SupportsReuse() const { return false; }

  virtual void Reset(ExecutionContext& context, GlobalSourceState& gstate) {}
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

}  // namespace duckdb
