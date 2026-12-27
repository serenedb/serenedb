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

#include <absl/functional/function_ref.h>
#include <absl/hash/hash.h>
#include <absl/synchronization/mutex.h>
#include <absl/types/span.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <iresearch/main/prepared_statement.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <iresearch/utils/pg/sql_error.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "query/prepared_cache.hpp"
#include "replication/pgoutput.hpp"
#include "replication/publisher_session.hpp"
#include "replication/repl_source.hpp"
#include "replication/repl_stream.hpp"
#include "replication/spill_buffer.hpp"
#include "replication/sync_session.hpp"
#include "server/utils/message_buffer.hpp"

namespace sdb::replication {

class SubscriptionState;

struct ConflictCounters {
  std::atomic<uint64_t> insert_exists{0};
  std::atomic<uint64_t> update_exists{0};
  std::atomic<uint64_t> update_missing{0};
  std::atomic<uint64_t> delete_missing{0};
  std::atomic<uint64_t> multiple_unique_conflicts{0};

  void Reset() noexcept {
    insert_exists.store(0, std::memory_order_relaxed);
    update_exists.store(0, std::memory_order_relaxed);
    update_missing.store(0, std::memory_order_relaxed);
    delete_missing.store(0, std::memory_order_relaxed);
    multiple_unique_conflicts.store(0, std::memory_order_relaxed);
  }
};

class PgReplicationClient final : public SyncSession {
 public:
  PgReplicationClient(ReplicationTarget target, SubscriptionState& state);

  void RunClient();
  void StopClient() noexcept;

  bool Connected() const noexcept {
    return _connected.load(std::memory_order_acquire);
  }
  bool SyncFailed() const noexcept {
    return _sync_failed.load(std::memory_order_acquire);
  }
  bool Streaming() const noexcept {
    return _streaming.load(std::memory_order_acquire);
  }
  bool Followed() const noexcept { return _followed; }
  bool Progressed() const noexcept {
    return _flushed_lsn.load(std::memory_order_relaxed) > _target.start_lsn;
  }
  uint64_t ReceivedLsn() const noexcept {
    return _received_lsn.load(std::memory_order_relaxed);
  }
  uint64_t FlushedLsn() const noexcept {
    return _flushed_lsn.load(std::memory_order_relaxed);
  }
  int64_t LastSendTime() const noexcept {
    return _last_send_time.load(std::memory_order_relaxed);
  }
  int64_t LastReceiptTime() const noexcept {
    return _last_receipt_time.load(std::memory_order_relaxed);
  }
  int64_t LatestEndTime() const noexcept {
    return _latest_end_time.load(std::memory_order_relaxed);
  }
  const ConflictCounters& Conflicts() const noexcept { return _conflicts; }
  void ResetConflicts() noexcept { _conflicts.Reset(); }

 private:
  void WaitStopped(std::chrono::steady_clock::duration timeout);
  bool FollowPublication();
  bool SyncTables();
  bool DropIndexes();
  bool CreateIndexes();
  bool ChangeIndex(catalog::TableProgress& table,
                   const catalog::PublishedIndex& index,
                   absl::FunctionRef<void(catalog::TableProgress&)> change);
  catalog::Oid CreateIndex(const catalog::TableProgress& table,
                           const catalog::PublishedIndex& index);
  std::string SyncSlotName() const;
  bool DescribeTables();
  bool SyncSequential();
  bool SyncParallel(size_t workers);
  void MarkSynced(const SyncTable& table, uint64_t lsn);
  bool StartReplication();
  void Feeder();
  void Tick();
  std::chrono::steady_clock::time_point NextTick() const noexcept;
  void AwaitDrained();
  bool Full() const noexcept;
  bool Flush();
  bool Enqueue(std::string_view payload, bool in_stream, bool in_place);
  bool Enqueue(PgOutputMessage message);
  bool ReplayStream(uint32_t xid, const StreamCommitMessage& commit);
  bool CancelEager();
  bool Receive(std::string_view payload, bool in_place);
  void SendFeedback(bool reply, bool force);

  void ReplicationLoop();
  const RelInfo* Relation(uint32_t relation_id) const;
  void OnRelation(const RelationMessage& message);
  void CheckRelation(const RelInfo& relation) const;
  bool IsOutdated(const PgOutputMessage& message);
  const catalog::TableProgress* CopyOf(std::string_view relation) const;
  bool CopyAgain(const catalog::TableProgress* table);
  void CopyOutdated();
  bool MultipleUniqueConflicts(duckdb::ColumnDataCollection& rows);
  bool ApplyChanges(const RelInfo& relation) const;
  bool ApplyMessage(const PgOutputMessage& message);
  void BeginTxn(const BeginMessage& message);
  void RollbackTxn();
  bool CommitTxn(const CommitMessage& message);
  bool FlushCommit();
  bool Reorder(std::span<const PgOutputMessage> messages);
  void GroupCommit(const CommitMessage& message);
  bool PassThrough(const PgOutputMessage& message);
  void ApplyTruncate(const TruncateMessage& message);
  std::string ApplyContext() const;
  bool RunBatch();

  SubscriptionState& _state;
  absl::Mutex _stop_mutex;
  bool _stopped ABSL_GUARDED_BY(_stop_mutex) = false;
  std::vector<SyncSession*> _workers ABSL_GUARDED_BY(_stop_mutex);
  ReplStream _stream;
  std::atomic<bool> _connected{false};
  std::atomic<bool> _sync_failed{false};
  std::atomic<bool> _streaming{false};
  std::atomic<bool> _apply_idle{true};
  bool _published = false;
  bool _in_flight = false;
  std::atomic<uint64_t> _received_lsn{0};
  std::atomic<uint64_t> _flushed_lsn{0};
  std::atomic<int64_t> _last_send_time{0};
  std::atomic<int64_t> _last_receipt_time{0};
  std::atomic<int64_t> _latest_end_time{0};
  ConflictCounters _conflicts;
  int64_t _last_activity = 0;
  int64_t _next_tick = 0;
  int64_t _pinged_at = 0;
  int64_t _reported_at = 0;
  uint64_t _reported_flush = 0;
  struct Outbox {
    std::vector<PgOutputMessage> messages;
    message::Buffer copies{4 << 10, 1 << 20};
    message::Chain received;
    size_t bytes = 0;

    void Clear(message::ChunkPool& pool) noexcept;
  };
  std::array<Outbox, 2> _outboxes;
  message::ChunkPool _received{8};
  size_t _staging = 0;

  Publication _publication;
  bool _followed = false;
  std::vector<SyncTable> _sync_tables;
  irs::containers::FlatHashMap<std::pair<std::string_view, std::string_view>,
                               size_t>
    _relation_index;

  irs::containers::FlatHashMap<uint32_t, SpillBuffer> _spools;
  struct Subxacts {
    std::vector<uint32_t> xids;
    irs::containers::FlatHashMap<uint32_t, size_t> offsets;
  };
  irs::containers::FlatHashMap<uint32_t, Subxacts> _subxacts;
  std::optional<uint32_t> _streamed_xid;
  std::optional<uint32_t> _eager_candidate;
  std::optional<uint32_t> _eager_xid;
  bool _txn_open = false;
  bool _skipping = false;
  bool _remote_txn = false;
  uint32_t _xid = 0;
  uint64_t _max_sync_lsn = 0;

  irs::containers::NodeHashMap<uint32_t, RelInfo> _relations;
  bool _outdated = false;
  std::vector<catalog::TableProgress> _outdated_tables;
  uint64_t _final_lsn = 0;
  size_t _hold_commits = 0;
  std::vector<PgOutputMessage> _reordered;
  irs::containers::FlatHashMap<uint32_t, size_t> _reorder_groups;
  std::vector<std::vector<size_t>> _reorder_order;
  uint64_t _pending_lsn = 0;
  int64_t _pending_since = 0;
  size_t _pending_txns = 0;
  ReplBatch _batch;

  struct StmtKey {
    char op = 0;
    bool full = false;
    uint32_t relid = 0;
    std::vector<size_t> keys;
    std::vector<size_t> cols;
  };

  struct StmtKeyView {
    char op = 0;
    bool full = false;
    uint32_t relid = 0;
    absl::Span<const size_t> keys;
    absl::Span<const size_t> cols;

    StmtKeyView(const StmtKey& key)
      : op{key.op},
        full{key.full},
        relid{key.relid},
        keys{key.keys},
        cols{key.cols} {}
    StmtKeyView(uint32_t relid_p, const RowShape& shape)
      : op{shape.op},
        full{shape.full},
        relid{relid_p},
        keys{shape.keys},
        cols{shape.cols} {}

    bool operator==(const StmtKeyView&) const = default;

    template<typename H>
    friend H AbslHashValue(H h, const StmtKeyView& k) {
      return H::combine(std::move(h), k.op, k.relid, k.keys, k.cols, k.full);
    }
  };

  struct StmtKeyHash {
    using is_transparent = void;
    size_t operator()(StmtKeyView key) const { return absl::HashOf(key); }
  };

  struct StmtKeyEq {
    using is_transparent = void;
    bool operator()(StmtKeyView a, StmtKeyView b) const { return a == b; }
  };

  query::PreparedCache<StmtKey, StmtKeyHash, StmtKeyEq> _stmts;
};

}  // namespace sdb::replication
