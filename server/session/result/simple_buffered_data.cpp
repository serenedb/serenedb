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

#include "server/session/result/simple_buffered_data.hpp"

#include <vector>

#include "iresearch/utils/helper.hpp"
#include "server/execution/pipeline/executor.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb {

bool SimpleBufferedData::ReplenishSatisfied() {
  absl::MutexLock lock(glock);
  return buffered_count >= total_buffer_size || !blocked_sinks.empty();
}

bool SimpleBufferedData::HasBlockedSink() {
  absl::MutexLock lock(glock);
  return !blocked_sinks.empty();
}

bool SimpleBufferedData::HasObservableUnit() {
  absl::MutexLock lock(glock);
  // Readiness is the unit queue, never the byte count: units with rows but zero
  // data bytes exist
  return !unread_units.empty();
}

void SimpleBufferedData::CollectRestartableSinks(
  absl::MutexLock& lock, std::vector<BlockedSink>& to_unblock) {
  D_ASSERT(to_unblock.empty());
  // Reserve first so a failed allocation loses no blocked sink
  to_unblock.reserve(blocked_sinks.size());
  while (!blocked_sinks.empty()) {
    auto& front = blocked_sinks.front();
    // Sinks restart in FIFO order. Stop at the first unit that does not fit yet
    if (buffered_count > 0 &&
        buffered_count + front.PendingBytes() > total_buffer_size) {
      break;
    }
    // Deposit the parked unit, so it is visible before the producer wakes.
    // Parks always carry their unit; the guard keeps a null from corrupting the
    // queue
    if (front.pending_unit) {
      const idx_t pending_bytes = front.pending_unit->byte_size;
      parked_bytes -= pending_bytes;
      buffered_count += pending_bytes;
      unread_units.push(std::move(front.pending_unit));
      NotePeaks(buffered_count);
    }
    to_unblock.push_back(std::move(front));
    blocked_sinks.pop();
  }
}

void SimpleBufferedData::UnblockSinks() {
  auto cc = context.lock();
  if (!cc) {
    return;
  }

  if (buffered_count >= total_buffer_size) {
    return;
  }
  // Reschedule enough blocked sinks to populate the buffer
  std::vector<BlockedSink> to_unblock;
  {
    absl::MutexLock lock(glock);
    CollectRestartableSinks(lock, to_unblock);
  }
  InvokeUnblocks(to_unblock);
}

std::unique_ptr<ResultUnit> SimpleBufferedData::Scan() {
  if (Closed()) {
    return nullptr;
  }

  std::unique_ptr<ResultUnit> unit;
  std::vector<BlockedSink> to_unblock;
  {
    absl::MutexLock lock(glock);
    if (unread_units.empty()) {
      Close();
      return nullptr;
    }
    unit = std::move(unread_units.front());
    unread_units.pop();
    buffered_count -= unit->byte_size;
    // The pop restarts blocked producers below the low-water mark
    if (buffered_count < LowWaterMark(total_buffer_size)) {
      CollectRestartableSinks(lock, to_unblock);
    }
  }
  InvokeUnblocks(to_unblock);
  return unit;
}

bool SimpleBufferedData::AppendOrBlock(std::unique_ptr<ResultUnit> unit,
                                       const InterruptState& blocked_sink) {
  const idx_t unit_data_size = unit->byte_size;
  absl::MutexLock lock(glock);
  // The buffer admits a unit that fits, and always one unit when empty
  if (buffered_count > 0 &&
      buffered_count + unit_data_size > total_buffer_size) {
    // Park holding the finished unit. Restart selection deposits it at wake
    // time
    parked_bytes += unit_data_size;
    NotePeaks(buffered_count);
    blocked_sinks.push(BlockedSink{blocked_sink, std::move(unit)});
    return true;
  }
  unread_units.push(std::move(unit));
  buffered_count += unit_data_size;
  NotePeaks(buffered_count);
  return false;
}

}  // namespace duckdb
