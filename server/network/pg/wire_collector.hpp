////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>
#include <absl/container/btree_map.h>

#include <atomic>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/operator.hpp"
#include "server/formats/values/serialize.hpp"
#include "server/network/cpu_resumer.hpp"
#include "server/network/pg/wire_frames.hpp"

namespace duckdb {

class PreparedStatementData;
}

namespace sdb::network::pg {

struct RowShape {
  std::vector<duckdb::LogicalType> types;
  std::vector<duckdb::Identifier> names;
  bool returns_rows = false;
};

// Per-execution contract between the session and the wire collector: the
// session arms a pointer to this in the ConnectionContext before PendingQuery
// (the get_result_collector hook reads it while the executor is initialized,
// synchronously inside PendingQuery) and disarms right after.
//
// Three modes, decided by MakeWireCollector from the plan and the thread count:
// - kDirect: a single sink thread encodes straight into the session's _send
//   buffer -- no chains, no queue. Used for any ORDER BY / TOP N, for
//   single-threaded plans, and for paged Execute.
//   The single sink is the only _send producer for the drive (RowDescription
//   goes out before, CommandComplete after), so its bytes are already in order;
//   the completion wake hands the producer role back.
// - kParallel: worker threads each encode into their own lstate buffer and seal
//   byte chains into one shared completion-order queue; the session splices
//   them into _send as they arrive. No ordering, so only chosen when the result
//   order is not client-observable. This is the throughput path.
// - kOrdered: like kParallel for rows that keep the order of their input
//   (preserve_insertion_order on). A chain waits for the turn of its batch, and
//   workers that are ahead park once too many bytes wait.
//
// Backpressure mirrors SimpleBufferedData. Parallel: a worker over
// kSendHighWater queued bytes parks via SinkResultType::BLOCKED +
// InterruptState; the session (awake on writer wakes during the drive) drains
// the queue into _send and fires the unblocks once back under the cap. Direct
// rides _send's own committed-vs-written window (OverSendHighWater) instead of
// a queue.
class WireSinkContext {
 public:
  enum class Mode : uint8_t {
    Direct,
    Parallel,
    Ordered,
  };

  static constexpr size_t kAheadPerThread = 2 << 20;
  static constexpr size_t kAheadMax = 64 << 20;

  // Set by the hook; GetResult builds the placeholder result through it.
  std::weak_ptr<duckdb::ClientContext> context;

  // --- set by the session before PendingQuery ---
  // _send, the direct-mode target; also the splice destination for chains.
  message::Buffer* send = nullptr;
  // Writer progress, paired with the send buffer's TotalCommitted() for
  // backpressure.
  const std::atomic<size_t>* send_written = nullptr;
  // The session's cpu resumer; woken (RequestRun) on chain ready / sink
  // registration.
  CpuResumer* task = nullptr;
  // Simple protocol only: the hook writes RowDescription itself, post-bind
  // but before any task can emit DataRows (the session no longer has a
  // pre-bound PreparedStatement to describe from).
  bool announce_rowdesc = false;
  const RowShape* described = nullptr;
  bool engaged = false;
  // Normal SELECT emits DataRow; COPY ... TO STDOUT emits PGCOPY rows
  // (CopyBinary) or PG-text rows (CopyText). The session brackets a COPY
  // stream -- CopyOutResponse before, trailer (binary) + CopyDone after --
  // while mode selection / chain splice stay shared with SELECT, so COPY
  // inherits Direct/Parallel + zero-copy.
  RowEncoding row_encoding = RowEncoding::DataRow;
  bool copy_binary_header = false;
  bool duckdb_rendering = false;

  // Paged Execute (protocol max_rows>0): force single-threaded Direct mode and
  // cap emitted rows at row_budget. The sink suspends (BLOCKED) when the budget
  // is reached; a re-Execute raises the budget and unblocks. page_offset is the
  // row offset within the chunk DuckDB re-delivers after a mid-chunk suspend.
  bool paged = false;
  // Filled by the collector.
  Mode mode = Mode::Direct;

  std::vector<irs::pg::VarFormat> formats;
  irs::pg::SerializationContext proto;
  std::atomic<uint64_t> row_budget{0};
  duckdb::idx_t page_offset = 0;
  std::unique_ptr<duckdb::ColumnDataCollection> rest;

  // --- filled by the collector ---
  size_t ahead_max = 0;
  std::atomic<uint64_t> rows{0};
  // Direct mode: committed bytes mirrored to an atomic after each chunk so
  // the session can evaluate backpressure (_send.TotalCommitted is plain and
  // owned by the producing sink during the drive).
  std::atomic<size_t> direct_committed{0};
  // Parallel mode: aggregate size of the sealed-but-unspliced chains in the
  // queue; the worker backpressure bound.
  std::atomic<size_t> queued_bytes{0};

  // Prepares the context for the session's next query (the context is reused
  // per session: a fresh one per query costs ~9% on prepared select1 at c8).
  // Leftover state is only possible after an error/cancel teardown: the stray
  // chain just frees; stray blocked entries hold weak task refs the executor
  // already cancelled, so dropping them without firing is safe.
  void Reset() {
    context.reset();
    announce_rowdesc = false;
    described = nullptr;
    engaged = false;
    proto = irs::pg::SerializationContext{};
    row_encoding = RowEncoding::DataRow;
    copy_binary_header = false;
    duckdb_rendering = false;
    mode = Mode::Direct;
    paged = false;
    row_budget.store(0, std::memory_order_relaxed);
    page_offset = 0;
    rest.reset();
    rows.store(0, std::memory_order_relaxed);
    direct_committed.store(0, std::memory_order_relaxed);
    std::lock_guard lock{_lock};
    _pending = {};
    _blocked.clear();
    queued_bytes.store(0, std::memory_order_relaxed);
    _ahead.clear();
    _early.clear();
    _ahead_bytes.store(0, std::memory_order_relaxed);
    _turn.store(0, std::memory_order_relaxed);
  }

  // Parallel: a worker seals its buffer and appends the chain to the shared
  // queue (Chain::Append concats in O(1)), then wakes the session to splice.
  void PushChain(message::Chain&& chain) {
    const auto bytes = chain.bytes;
    {
      std::lock_guard lock{_lock};
      _pending.Append(std::move(chain));
      queued_bytes.fetch_add(bytes, std::memory_order_relaxed);
    }
    task->RequestRun();
  }

  bool IsAhead(duckdb::idx_t batch) const noexcept {
    return batch > _turn.load(std::memory_order_acquire);
  }

  void PushBatch(duckdb::idx_t batch, message::Chain&& chain) {
    if (IsAhead(batch)) {
      std::lock_guard lock{_lock};
      if (IsAhead(batch)) {
        _ahead_bytes.fetch_add(chain.bytes, std::memory_order_relaxed);
        _ahead[batch].Append(std::move(chain));
        return;
      }
    }
    PushChain(std::move(chain));
  }

  bool ParkAhead(duckdb::idx_t batch, const duckdb::InterruptState& state) {
    if (_ahead_bytes.load(std::memory_order_relaxed) <= ahead_max) {
      return false;
    }
    {
      std::lock_guard lock{_lock};
      if (!IsAhead(batch) ||
          _ahead_bytes.load(std::memory_order_relaxed) <= ahead_max) {
        return false;
      }
      _early.push_back(state);
    }
    task->RequestRun();
    return true;
  }

  void MoveTurn(duckdb::idx_t batch) {
    if (!IsAhead(batch)) {
      return;
    }
    size_t bytes = 0;
    std::vector<duckdb::InterruptState> ready;
    {
      std::lock_guard lock{_lock};
      if (!IsAhead(batch)) {
        return;
      }
      const auto end = _ahead.upper_bound(batch);
      for (auto it = _ahead.begin(); it != end; ++it) {
        bytes += it->second.bytes;
        _pending.Append(std::move(it->second));
      }
      _ahead.erase(_ahead.begin(), end);
      _ahead_bytes.fetch_sub(bytes, std::memory_order_relaxed);
      queued_bytes.fetch_add(bytes, std::memory_order_relaxed);
      _turn.store(batch, std::memory_order_release);
      ready.swap(_early);
    }
    if (bytes != 0) {
      task->RequestRun();
    }
    duckdb::CallbackAll(ready);
  }

  // Session side: the whole accumulated chain, or nullopt. Its rows go out in
  // the order they got queued, so the splice takes everything in one move.
  std::optional<message::Chain> PopChain() {
    std::lock_guard lock{_lock};
    if (_pending.head == nullptr) {
      return std::nullopt;
    }
    auto chain = std::move(_pending);  // move-ctor leaves _pending empty
    queued_bytes.fetch_sub(chain.bytes, std::memory_order_relaxed);
    return chain;
  }

  // Registering wakes the session so a drain pass is guaranteed to follow every
  // registration -- otherwise a sink registering right after the session's last
  // drain would sleep forever.
  void BlockSink(const duckdb::InterruptState& state) {
    {
      std::lock_guard lock{_lock};
      _blocked.push_back(state);
    }
    task->RequestRun();
  }

  // Session side. Releases every blocked worker once the queue is back under
  // the cap (`under_cap` from the caller); `force_all` is the broken-connection
  // path.
  void UnblockSinks(bool under_cap, bool force_all = false) {
    std::vector<duckdb::InterruptState> ready;
    {
      std::lock_guard lock{_lock};
      if (!force_all && !under_cap) {
        return;
      }
      ready.swap(_blocked);
    }
    duckdb::CallbackAll(ready);
  }

  void Discard() {
    std::vector<duckdb::InterruptState> ready;
    {
      std::lock_guard lock{_lock};
      _pending = {};
      _ahead.clear();
      queued_bytes.store(0, std::memory_order_relaxed);
      _ahead_bytes.store(0, std::memory_order_relaxed);
      ready.swap(_early);
      absl::c_move(_blocked, std::back_inserter(ready));
      _blocked.clear();
    }
    duckdb::CallbackAll(ready);
  }

 private:
  absl::Mutex _lock;
  // The accumulator the session pops as a whole; pushes concat in O(1).
  message::Chain _pending;
  std::vector<duckdb::InterruptState> _blocked;
  absl::btree_map<duckdb::idx_t, message::Chain> _ahead;
  std::vector<duckdb::InterruptState> _early;
  std::atomic<duckdb::idx_t> _turn{0};
  std::atomic<size_t> _ahead_bytes{0};
};

class RowEncoder {
 public:
  RowEncoder(duckdb::ClientContext& context, const WireSinkContext& wire,
             std::span<const duckdb::LogicalType> types);
  RowEncoder(const RowEncoder&) = delete;
  RowEncoder& operator=(const RowEncoder&) = delete;

  duckdb::DataChunk& Render(duckdb::ClientContext& context,
                            duckdb::DataChunk& rows);
  irs::pg::ChunkSerializer& Serializer() noexcept { return *_serializer; }
  irs::pg::SerializationContext& Settings() noexcept { return _settings; }

 private:
  irs::pg::SerializationContext _settings;
  std::optional<irs::pg::ChunkSerializer> _serializer;
  std::vector<bool> _rendered;
  duckdb::DataChunk _text;
};

class KeptRows {
 public:
  KeptRows(duckdb::ClientContext& context, WireSinkContext& wire);

  uint64_t Begin() const noexcept { return _begin; }
  uint64_t End() const noexcept { return _begin + _rows->Count(); }

  void SetFormats(duckdb::ClientContext& context, const WireSinkContext& wire);

  uint64_t Write(duckdb::ClientContext& context, message::Buffer& out,
                 uint64_t row, uint64_t limit, bool backward);

 private:
  std::unique_ptr<duckdb::ColumnDataCollection> _rows;
  duckdb::ColumnDataScanState _scan;
  duckdb::DataChunk _chunk;
  duckdb::DataChunk* _page = nullptr;
  uint64_t _begin = 0;
  std::optional<RowEncoder> _encoder;
};

// get_result_collector hook: returns the wire collector when a WireSinkContext
// is armed in the ConnectionContext and the statement returns rows; falls
// back to DuckDB's stock collector choice otherwise.
std::unique_ptr<duckdb::PhysicalOperator> MakeWireCollector(
  duckdb::ClientContext& context, duckdb::PreparedStatementData& data);

}  // namespace sdb::network::pg
