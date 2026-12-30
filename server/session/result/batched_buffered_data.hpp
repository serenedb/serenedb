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

#include <absl/base/thread_annotations.h>

#include <map>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/size.hpp"
#include "server/session/result/simple_buffered_data.hpp"

namespace sdb {

class ConnectionContext;

}  // namespace sdb
namespace duckdb {

class InProgressBatch {
 public:
  //! The batch's units, in arrival order.
  irs::TrackedVector<std::unique_ptr<ResultUnit>> units;
  //! Whether the batch is completed (CompleteBatch has been called).
  bool completed = false;
};

//! The order-preserving streaming buffer: units wait in `buffer` until their
//! batch becomes the minimum, then move to the `read_queue` the consumer pops.
//! A minimum-batch producer only parks while units are poppable, so a pop
//! always wakes it
class BatchedBufferedData : public BufferedData {
 public:
  static constexpr const BufferedData::Type TYPE = BufferedData::Type::BATCHED;

 public:
  BatchedBufferedData(sdb::ConnectionContext& context, ResultLifetime lifetime,
                      ResultFormatContext format_context,
                      std::shared_ptr<ResultFormat> format)
    : BufferedData(BufferedData::Type::BATCHED, context, lifetime,
                   std::move(format_context), std::move(format)) {}

 public:
  //! Buffer the finished unit under its batch, or block the sink when the unit
  //! does not fit. Returns true on block.
  bool AppendOrBlock(std::unique_ptr<ResultUnit> unit, idx_t batch,
                     const InterruptState& blocked_sink);

  std::unique_ptr<ResultUnit> Scan() override;
  void UpdateMinBatchIndex(idx_t min_batch_index);
  bool IsMinimumBatchIndex(absl::MutexLock& lock, idx_t batch)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(glock);
  void CompleteBatch(idx_t batch);
  bool BufferIsEmpty();
  bool HasBlockedSink() override {
    absl::MutexLock lock(glock);
    return !blocked_sinks.empty();
  }
  bool HasObservableUnit() override { return !BufferIsEmpty(); }
  void UnblockSinks() override;
  void AssertNoBlockedSinks() override;

  //! The highest number of bytes the buffer ever held. Used for reserving space
  //! and for profiling.
  idx_t PeakBufferedBytes() override {
    absl::MutexLock lock(glock);
    return peak_buffered_bytes;
  }
  idx_t PeakStreamingBytes() override {
    absl::MutexLock lock(glock);
    return peak_streaming_bytes;
  }

 protected:
  //! Consumption order is the read queue, so the replenish stops once it holds
  //! a unit
  bool ReplenishSatisfied() override { return !BufferIsEmpty(); }
  void MoveCompletedBatches(absl::MutexLock& lock)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(glock);
  //! Whether a unit of incoming_bytes may not be buffered for this batch right
  //! now.
  bool ShouldBlockBatch(absl::MutexLock& lock, idx_t batch,
                        idx_t incoming_bytes)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(glock);
  //! Pop restartable sinks into to_unblock.
  void CollectRestartableSinks(
    absl::MutexLock& lock,
    std::vector<std::pair<idx_t, BlockedSink>>& to_unblock)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(glock);
  //! Deposit a restarting sink's parked unit.
  void DepositParked(absl::MutexLock& lock, idx_t batch, BlockedSink& sink)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(glock);
  //! Invoke the collected restartable sinks in to_unblock.
  void InvokeUnblocks(std::span<const std::pair<idx_t, BlockedSink>> to_unblock)
    ABSL_LOCKS_EXCLUDED(glock);

 protected:
  //! The buffer where units are written before they are ready to be read.
  std::map<idx_t, InProgressBatch, std::less<>,
           irs::TrackedAllocator<std::pair<const idx_t, InProgressBatch>>>
    buffer ABSL_GUARDED_BY(glock);
  idx_t buffer_byte_count ABSL_GUARDED_BY(glock) = 0;

  //! The readable units, in consumption order
  std::queue<std::unique_ptr<ResultUnit>,
             irs::TrackedDeque<std::unique_ptr<ResultUnit>>>
    read_queue ABSL_GUARDED_BY(glock);
  idx_t read_queue_byte_count ABSL_GUARDED_BY(glock) = 0;

  std::map<idx_t, BlockedSink> blocked_sinks ABSL_GUARDED_BY(glock);
  //! Counted by the streaming peak, never against the cap
  idx_t parked_bytes ABSL_GUARDED_BY(glock) = 0;

  idx_t min_batch ABSL_GUARDED_BY(glock) = 0;
  //! Debug variable to verify that order is preserved correctly.
  idx_t lowest_moved_batch ABSL_GUARDED_BY(glock) = 0;
  //! The highest number of bytes ever buffered
  idx_t peak_buffered_bytes ABSL_GUARDED_BY(glock) = 0;
  idx_t peak_streaming_bytes ABSL_GUARDED_BY(glock) = 0;
  //! The largest single unit seen so far
  idx_t max_seen_unit_bytes ABSL_GUARDED_BY(glock) = 0;
};

}  // namespace duckdb
