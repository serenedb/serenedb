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
#include <absl/synchronization/mutex.h>

#include <memory>
#include <span>
#include <vector>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/size.hpp"
#include "server/execution/operator_states.hpp"
#include "server/session/connection_lock.hpp"
#include "server/session/result/format.hpp"
#include "server/session/result/lifetime.hpp"
#include "server/session/result/query_result_state.hpp"
#include "server/session/result/unit.hpp"

namespace sdb {

class ConnectionContext;

}  // namespace sdb
namespace duckdb {

class QueryResult;

//! A blocked sink. Holds the InterruptState and owns the finished unit it could
//! not append.
struct BlockedSink {
 public:
  InterruptState state;
  std::unique_ptr<ResultUnit> pending_unit;

 public:
  //! The bytes the parked unit counts against the cap, zero once the unit has
  //! been deposited
  idx_t PendingBytes() const {
    return pending_unit ? pending_unit->byte_size : 0;
  }
};

class BufferedData {
 protected:
  enum class Type {
    SIMPLE,
    BATCHED,
  };

 public:
  //! Runs the format's InitGlobal on the constructing thread, before any worker
  //! sees it. A null format means chunks
  BufferedData(Type type, sdb::ConnectionContext& context,
               ResultLifetime lifetime, ResultFormatContext format_context,
               std::shared_ptr<ResultFormat> format);
  virtual ~BufferedData() = default;

 public:
  //! The retention this buffer serves. UNDECIDED until the consumer's first
  //! call
  ResultLifetime Lifetime() const { return lifetime; }
  //! The first decision stands
  ResultLifetime Decide(ResultLifetime decision);
  //! Fixed at construction; safe to read without synchronization
  ResultFormat& Format() const {
    D_ASSERT(format);
    return *format;
  }
  //! Fixed at construction; safe to read without synchronization
  ResultFormatGlobalState& FormatState() const {
    D_ASSERT(format_state);
    return *format_state;
  }
  const std::shared_ptr<ResultFormat>& SharedFormat() const { return format; }
  const std::shared_ptr<ResultFormatGlobalState>& SharedFormatState() const {
    return format_state;
  }
  //! Fixed at construction; safe to read without synchronization
  const ResultFormatContext& FormatContext() const { return format_context; }
  //! Choose draining, as every fetch-shaped call does. Throws when the result
  //! is being materialized
  void DecideDraining();
  //! Park a producer until the retention is decided. False when it already is
  bool ParkUndecided(const InterruptState& blocked_sink);
  //! Whether the engine waits on the consumer: a producer is parked for the
  //! retention decision, or for space that only a pop frees
  bool WaitsOnConsumer();
  //! Blocking call that executes tasks on the calling thread until a unit is
  //! buffered or execution reaches a terminal state.
  QueryResultState ReplenishBuffer(sdb::ConnectionLock& context_lock,
                                   QueryResult& result);
  //! Lend the calling thread to production: settle draining, wake parked
  //! producers and run at most one task slice. Reports whether a unit is
  //! poppable. Never waits
  QueryResultState Participate(sdb::ConnectionLock& context_lock,
                               QueryResult& result);
  virtual std::unique_ptr<ResultUnit> Scan() = 0;
  virtual void UnblockSinks() = 0;
  std::shared_ptr<sdb::ConnectionContext> GetContext() {
    return context.lock();
  }
  //! The highest number of bytes the buffer ever queued. This is what the cap
  //! governs
  idx_t PeakBufferedBytes() {
    absl::MutexLock lock(glock);
    return peak_buffered_bytes;
  }
  //! Queued bytes plus the units parked producers hold, as
  //! system.peak_streaming_buffer_size reports
  idx_t PeakStreamingBytes() {
    absl::MutexLock lock(glock);
    return peak_streaming_bytes;
  }
  //! Whether a producer is parked for space.
  virtual bool HasBlockedSink() = 0;
  //! Whether a unit is ready for the consumer to pop.
  virtual bool HasObservableUnit() = 0;
  //! Debug assert that no blocked sinks exist.
  void AssertNoBlockedSinks() { D_ASSERT(!HasBlockedSink()); }
  //! An owned, exactly-sized copy: the producer reuses its output chunk, and
  //! the copy's GetDataSize is what the cap counts
  static std::unique_ptr<DataChunk> CopyForBuffering(DataChunk& chunk);
  bool Closed() const {
    if (context.expired()) {
      return true;
    }
    auto c = context.lock();
    return c == nullptr;
  }
  void Close() { context.reset(); }

 public:
  template<typename T>
  bool AllowsDownCast() const {
    return T::TYPE == type;
  }

 protected:
  //! Record on the result that it is no longer the connection's active query,
  //! and report it as an error state
  static QueryResultState Cancelled(QueryResult& result);
  //! Whether the blocking replenish can stop: a unit is poppable, and the
  //! buffer will not accept more input right now
  virtual bool ReplenishSatisfied() = 0;
  //! Pops below this mark restart blocked sinks. The floor keeps it reachable
  //! for tiny buffers
  static idx_t LowWaterMark(idx_t capacity) {
    return std::max<idx_t>(capacity / 2, 1);
  }
  //! Called when 'queued_bytes' or 'parked_bytes' grew
  void NotePeaks(idx_t queued_bytes) ABSL_EXCLUSIVE_LOCKS_REQUIRED(glock) {
    peak_buffered_bytes = std::max(peak_buffered_bytes, queued_bytes);
    peak_streaming_bytes =
      std::max(peak_streaming_bytes, queued_bytes + parked_bytes);
  }
  //! Invoked outside glock: Callback() takes the executor lock. A throw here
  //! terminates the query, and teardown reclaims the parked tasks
  void InvokeUnblocks(std::span<const BlockedSink> to_unblock)
    ABSL_LOCKS_EXCLUDED(glock) {
    for (auto& blocked : to_unblock) {
      blocked.state.Callback();
    }
  }

 protected:
  //! This is weak to avoid a cyclical reference
  std::weak_ptr<sdb::ConnectionContext> context;
  //! The maximum amount of memory we should keep buffered
  const idx_t total_buffer_size;
  //! Protect against populate/fetch race condition
  absl::Mutex glock;
  //! Read unlocked on the producers' fast path; written once, under glock, by
  //! Decide
  std::atomic<ResultLifetime> lifetime;
  Type type;
  //! Producers parked with their first chunk unconsumed, until the retention is
  //! decided
  std::vector<InterruptState> undecided_sinks ABSL_GUARDED_BY(glock);
  //! Counted by the streaming peak, never against the cap
  idx_t parked_bytes ABSL_GUARDED_BY(glock) = 0;
  idx_t peak_buffered_bytes ABSL_GUARDED_BY(glock) = 0;
  idx_t peak_streaming_bytes ABSL_GUARDED_BY(glock) = 0;
  const ResultFormatContext format_context;
  //! Set at construction and never changed afterwards, so workers read these
  //! without synchronization
  std::shared_ptr<ResultFormat> format;
  std::shared_ptr<ResultFormatGlobalState> format_state;
};

}  // namespace duckdb
