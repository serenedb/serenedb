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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <memory>
#include <queue>
#include <vector>

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/enums/query_result_state.hpp"
#include "iresearch/common/enums/result_lifetime.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/vector_size.hpp"
#include "iresearch/execution/physical_operator_states.hpp"
#include "iresearch/main/result_format.hpp"
#include "iresearch/main/result_unit.hpp"
#include "iresearch/parallel/interrupt.hpp"

namespace duckdb {

class QueryResult;
class ClientContextLock;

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
  BufferedData(Type type, ClientContext& context, ResultLifetime lifetime,
               ResultFormatContext format_context,
               std::shared_ptr<ResultFormat> format);
  virtual ~BufferedData();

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
  QueryResultState ReplenishBuffer(ClientContextLock& context_lock,
                                   QueryResult& result);
  //! Lend the calling thread to production: settle draining, wake parked
  //! producers and run at most one task slice. Reports whether a unit is
  //! poppable. Never waits
  QueryResultState Participate(ClientContextLock& context_lock,
                               QueryResult& result);
  virtual std::unique_ptr<ResultUnit> Scan() = 0;
  virtual void UnblockSinks() = 0;
  std::shared_ptr<ClientContext> GetContext() { return context.lock(); }
  //! The highest number of bytes the buffer ever queued. This is what the cap
  //! governs
  virtual idx_t PeakBufferedBytes() = 0;
  //! Queued bytes plus the units parked producers hold, as
  //! system.peak_streaming_buffer_size reports
  virtual idx_t PeakStreamingBytes() = 0;
  //! Whether a producer is parked for space.
  virtual bool HasBlockedSink() = 0;
  //! Whether a unit is ready for the consumer to pop.
  virtual bool HasObservableUnit() = 0;
  //! Debug assert that no blocked sinks exist.
  virtual void AssertNoBlockedSinks() = 0;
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
  template<typename TARGET>
  TARGET& Cast() {
    if (TARGET::TYPE != type) {
      throw InternalException(
        "Failed to cast buffered data to type - buffered data type mismatch");
    }
    return reinterpret_cast<TARGET&>(*this);
  }

  template<typename TARGET>
  const TARGET& Cast() const {
    if (TARGET::TYPE != type) {
      throw InternalException(
        "Failed to cast buffered data to type - buffered data type mismatch");
    }
    return reinterpret_cast<const TARGET&>(*this);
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
  static idx_t LowWaterMark(idx_t capacity);

 protected:
  Type type;
  //! This is weak to avoid a cyclical reference
  std::weak_ptr<ClientContext> context;
  //! The maximum amount of memory we should keep buffered
  const idx_t total_buffer_size;
  //! Protect against populate/fetch race condition
  absl::Mutex glock;
  //! Read unlocked on the producers' fast path; written once, under glock, by
  //! Decide
  std::atomic<ResultLifetime> lifetime;
  //! Producers parked with their first chunk unconsumed, until the retention is
  //! decided
  std::vector<InterruptState> undecided_sinks ABSL_GUARDED_BY(glock);
  const ResultFormatContext format_context;
  //! Set at construction and never changed afterwards, so workers read these
  //! without synchronization
  std::shared_ptr<ResultFormat> format;
  std::shared_ptr<ResultFormatGlobalState> format_state;
};

}  // namespace duckdb
