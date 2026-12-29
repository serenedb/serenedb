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

#include "server/session/result/buffered_data.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/execution/pipeline/executor.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb {

static std::shared_ptr<ResultFormat> FormatOrChunk(
  std::shared_ptr<ResultFormat> format) {
  if (!format) {
    return ChunkFormat::InMemory();
  }
  return format;
}

BufferedData::BufferedData(Type type, sdb::ConnectionContext& context_p,
                           ResultLifetime lifetime,
                           ResultFormatContext format_context_p,
                           std::shared_ptr<ResultFormat> format_p)
  : context(context_p.shared_from_this()),
    total_buffer_size(
      std::max<idx_t>(context_p.config.max_streaming_buffer_size, 1)),
    // The setting has no lower bound. A buffer that can never admit a chunk
    // blocks every sink while empty, and the stream silently ends with zero
    // rows
    lifetime(lifetime),
    type(type),
    format_context(std::move(format_context_p)),
    format(FormatOrChunk(std::move(format_p))),
    format_state(format->InitGlobal(format_context)) {}

BufferedData::~BufferedData() = default;

ResultLifetime BufferedData::Decide(ResultLifetime decision) {
  D_ASSERT(decision != ResultLifetime::UNDECIDED);
  // Decided once and never changed, so a settled buffer answers without the
  // lock
  if (lifetime != ResultLifetime::UNDECIDED) {
    return lifetime;
  }
  std::vector<InterruptState> to_wake;
  {
    absl::MutexLock lock(glock);
    if (lifetime == ResultLifetime::UNDECIDED) {
      lifetime = decision;
    }
    to_wake = std::move(undecided_sinks);
    undecided_sinks.clear();
  }
  // Callback() takes the executor lock, so the wake runs outside glock
  for (auto& state : to_wake) {
    state.Callback();
  }
  return lifetime;
}

void BufferedData::DecideDraining() {
  if (Decide(ResultLifetime::DRAINING) != ResultLifetime::DRAINING) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("Cannot fetch from a stream result that is being materialized"));
  }
}

bool BufferedData::ParkUndecided(const InterruptState& blocked_sink) {
  absl::MutexLock lock(glock);
  if (lifetime != ResultLifetime::UNDECIDED) {
    return false;
  }
  undecided_sinks.push_back(blocked_sink);
  return true;
}

bool BufferedData::WaitsOnConsumer() {
  // The undecided list is empty once the retention is settled: ParkUndecided
  // re-checks under glock
  if (lifetime == ResultLifetime::UNDECIDED) {
    absl::MutexLock lock(glock);
    if (!undecided_sinks.empty()) {
      return true;
    }
  }
  // A space park is only the consumer's to release when a pop is possible: the
  // batched buffer also parks read-ahead batches while the read queue is empty,
  // and the minimum batch releases those
  return HasBlockedSink() && HasObservableUnit();
}

QueryResultState BufferedData::Cancelled(QueryResult& result) {
  return result.Cancelled();
}

std::unique_ptr<DataChunk> BufferedData::CopyForBuffering(DataChunk& chunk) {
  auto copy = std::make_unique<DataChunk>();
  copy->Initialize(Allocator::DefaultAllocator(), chunk.GetTypes(),
                   std::max<idx_t>(chunk.size(), 1));
  chunk.Copy(*copy, 0);
  return copy;
}

idx_t BufferedData::LowWaterMark(idx_t capacity) {
  return std::max<idx_t>(capacity / 2, 1);
}

QueryResultState BufferedData::Participate(sdb::ConnectionLock& context_lock,
                                           QueryResult& result) {
  auto cc = context.lock();
  if (!cc) {
    return Cancelled(result);
  }
  if (!cc->IsActiveResult(context_lock, result)) {
    return Cancelled(result);
  }
  DecideDraining();
  // Checked with units poppable too, so a cancel ends the drain early. A worker
  // error also raises the flag, so only a flag without an executor error is a
  // cancel; both loads are seq_cst
  const bool interrupted =
    cc->interrupt_state.load() == ClientInterruptState::INTERRUPTED;
  if (interrupted && !Executor::Get(*cc).HasError()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_QUERY_CANCELED),
                    ERR_MSG(irs::pg::kCanceledByUser));
  }
  if (!interrupted && ReplenishSatisfied()) {
    return QueryResultState::READY;
  }
  UnblockSinks();
  // Let the executor run until the buffer is no longer empty
  auto execution_result = cc->ExecuteTaskInternal(context_lock, result);
  if (execution_result == QueryResultState::EXECUTION_ERROR) {
    // The query has ended, so a still-buffered unit must not be reported as
    // poppable
    Close();
    return QueryResultState::EXECUTION_ERROR;
  }
  if (ReplenishSatisfied()) {
    return QueryResultState::READY;
  }
  // Engine READY means a parked producer with a unit to pop, which satisfies
  // the replenish above
  D_ASSERT(execution_result != QueryResultState::READY);
  return execution_result;
}

QueryResultState BufferedData::ReplenishBuffer(
  sdb::ConnectionLock& context_lock, QueryResult& result) {
  auto cc = context.lock();
  if (!cc) {
    return Cancelled(result);
  }

  QueryResultState execution_result;
  while (!IsObservable(execution_result = Participate(context_lock, result))) {
    if (execution_result == QueryResultState::BLOCKED) {
      UnblockSinks();
      cc->WaitForTask(context_lock, result);
    } else if (execution_result == QueryResultState::NO_TASKS_AVAILABLE) {
      cc->WaitForTask(context_lock, result);
    }
  }
  if (result.HasError()) {
    Close();
  }
  return execution_result;
}

}  // namespace duckdb
