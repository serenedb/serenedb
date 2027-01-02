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

#include <absl/container/btree_map.h>
#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <array>
#include <atomic>
#include <bitset>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sync/lazy.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/index/sink_writer.hpp"
#include "server/storage/file_manifest.hpp"
#include "server/storage/keys/constraint_keys.hpp"
#include "server/storage/keys/hot_keys.hpp"
#include "server/storage/keys/key_spec.hpp"
#include "server/storage/keys/table_keys.hpp"
#include "server/storage/layout.hpp"
#include "server/storage/row_position_deduplicator.hpp"
#include "server/storage/store.hpp"
#include "server/storage/store_commit.hpp"
#include "server/storage/store_version.hpp"
#include "server/storage/table_changes.hpp"
#include "server/storage/walk_guard.hpp"

namespace sdb::catalog {

class Transaction;

}  // namespace sdb::catalog
namespace sdb::search {

enum class KeyConflict : uint8_t {
  Unique,
  Upsert,
};

struct StoreWrites {
  mutable absl::Mutex mutex;
  std::shared_ptr<Store> store;
  LayoutPtr layout;
  std::vector<const catalog::Definition*> definitions;
  std::vector<catalog::Oid> checked_rules;
  std::vector<catalog::Oid> unknown_rules;
  std::vector<std::unique_ptr<irs::SegmentSession>> transactions;
  LocalTableChangesEntry changes;
  irs::TrackedVector<HeldSegment> own_segments;
  uint64_t own_segment_rows = 0;
  irs::TrackedVector<irs::DocMap> own_maps;
  uint64_t rows_generation = 0;
  std::shared_ptr<const StoreVersion> rebuilt;
  uint64_t revision = 0;
  struct Pin {
    const StoreVersion* state = nullptr;
    std::unique_ptr<const StoreVersion> own;
    const FileManifest* manifest = nullptr;
    uint64_t revision = 0;

    const StoreVersion& Version() const noexcept { return own ? *own : *state; }
  };
  std::optional<Pin> pin;
  std::atomic<const Pin*> pinned{nullptr};
  std::unique_ptr<connector::RowPositionDeduplicator> rows_of_statement;
  std::vector<std::shared_ptr<const irs::DocRemoval>> removed_by_statement;
  StoreWrites* listed = nullptr;
  HeldSegment piece;
  uint64_t piece_id = 0;
  std::unique_ptr<duckdb::ColumnDataCollection> piece_rows;
  std::shared_ptr<const irs::DocumentMask> piece_removed;
  std::shared_ptr<const FileManifest> manifest;
  struct ChangedRows {
    Tick snapshot = 0;
    irs::TrackedVector<std::shared_ptr<const irs::DocRemoval>> rows;
  };
  std::vector<ChangedRows> changed;
  LoggedRows rows;
  StoreCommit commit;
  bool prepared = false;
  bool own_layout = false;
  bool reads_without_added = false;
  bool replaces_rows = false;
  bool insertion_order = false;
  bool alone = false;
  // The keys the table enforces, and what this transaction's rows were
  // checked against: the keys of the rows it still buffers, how many of those
  // rows and of its own segments were checked, and the committed rows all of
  // them were checked against.
  std::span<const KeySpec> keys;
  HotKeys buffered_keys;
  duckdb::idx_t keyed_rows = 0;
  uint64_t keyed_generation = 0;
  size_t checked_segments = 0;
  std::optional<LiveSegments> checked;
  bool merge_inserted = false;
  bool checks_keys_at_end = false;
  std::optional<KeyConflict> keys_to_check;
  struct VerifiedKey {
    KeySpec spec;
    std::shared_ptr<const StoreVersion> state;
  };
  std::vector<VerifiedKey> verified_keys;
  struct VerifiedReference {
    KeySpec spec;
    std::shared_ptr<const StoreVersion> state;
    std::shared_ptr<const StoreVersion> referenced;
    catalog::Oid role = 0;
  };
  std::vector<VerifiedReference> verified_references;
  struct VerifiedRules {
    std::vector<catalog::Oid> rules;
    std::shared_ptr<const StoreVersion> state;
  };
  std::vector<VerifiedRules> verified_rules;
  // The unique keys of the rows this transaction removed, for every unique
  // key a foreign key references, and how many of them were checked; a key
  // first referenced after the transaction removed rows misses theirs until
  // the commit reads them.
  struct RemovedKeys {
    irs::field_id field = 0;
    irs::TrackedVector<duckdb::string_t> keys;
    size_t checked = 0;
    bool complete = true;
  };
  irs::TrackedVector<RemovedKeys> removed_keys;
  duckdb::StringHeap removed_heap;
  bool removed_rows = false;
  irs::TrackedVector<irs::TrackedVector<duckdb::string_t>> statement_references;
  // The references of the rows that a statement rewrites without changing them:
  // of rows from before the transaction, and of rows it wrote itself
  struct KeptReferences {
    irs::TrackedVector<duckdb::string_t> before;
    irs::TrackedVector<duckdb::string_t> own;
  };
  irs::containers::FlatHashMap<irs::field_id, KeptReferences> kept_references;
  // How many rows with a reference to a missing row the transaction may leave:
  // as many as it found and rewrote
  irs::containers::FlatHashMap<irs::field_id,
                               irs::TrackedFlatHashMap<std::string, size_t>>
    missing_references;
  duckdb::StringHeap statement_heap;
  std::optional<catalog::Oid> writer;
  irs::containers::FlatHashSet<irs::field_id> postponed;
  using CheckedByForeignKey =
    irs::containers::FlatHashMap<irs::field_id,
                                 std::shared_ptr<const StoreVersion>>;
  CheckedByForeignKey referenced_checked;
  CheckedByForeignKey referencing_checked;
};

class RowsRemovedByStatement {
 public:
  RowsRemovedByStatement(
    std::span<const std::shared_ptr<const irs::DocRemoval>> removals,
    std::span<const irs::SegmentView> segments);

  bool Contains(uint64_t segment, irs::doc_id_t doc) const {
    const auto& docs = _of_segment[segment];
    return docs && docs->Contains(doc);
  }
  bool Contains(int64_t row_id) const {
    const auto position = static_cast<uint64_t>(row_id);
    return Contains(connector::RowPositionIndex(position),
                    connector::RowPositionDoc(position));
  }

 private:
  std::vector<std::optional<irs::DocumentMask>> _of_segment;
};

class ProposedKeys {
 public:
  static constexpr size_t kShards = 64;

  using Keys = irs::TrackedFlatHashSet<HashedKey>;

  struct Shard {
    explicit Shard(duckdb::Allocator& allocator)
      : keys{allocator}, heap{allocator} {}

    mutable absl::Mutex mutex;
    Keys keys ABSL_GUARDED_BY(mutex);
    duckdb::StringHeap heap ABSL_GUARDED_BY(mutex);

    bool Insert(const HashedKey& key) ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex);
  };

  explicit ProposedKeys(duckdb::Allocator& allocator)
    : _shards{[&]<size_t... I>(std::index_sequence<I...>) {
        return std::array<Shard, kShards>{((void)I, Shard{allocator})...};
      }(std::make_index_sequence<kShards>{})} {}

  static size_t ShardIndex(const HashedKey& key) noexcept {
    constexpr unsigned kBetweenSlotAndTag = 40;
    return (key.hash >> kBetweenSlotAndTag) % kShards;
  }

  Shard& At(size_t index) noexcept { return _shards[index]; }
  Shard& Of(const HashedKey& key) noexcept { return At(ShardIndex(key)); }
  bool Contains(const HashedKey& key) const;

 private:
  std::array<Shard, kShards> _shards;
};

class ConflictArbiter {
 public:
  struct Scratch {
    static constexpr auto kNone = std::numeric_limits<size_t>::max();

    std::vector<connector::ConstraintKeyEncoder> encoders;
    std::optional<duckdb::Vector> hashes;
    irs::TrackedVector<std::optional<HashedKey>> keys;
    // The arbiter that kept the last row out is asked first about the next one
    size_t rejecting = kNone;
    irs::TrackedVector<std::pair<std::string_view, duckdb::idx_t>> rows;
    irs::TrackedVector<std::string_view> sorted;
    irs::TrackedVector<uint32_t> rest;
    irs::TrackedVector<std::pair<duckdb::idx_t, KeyHolder>> holders;
    irs::TrackedVector<uint16_t> by_shard;
  };

  ConflictArbiter(duckdb::ClientContext& context, const StoreWrites& w,
                  const StoreVersion& reader,
                  std::span<const irs::field_id> fields);

  duckdb::idx_t Admit(duckdb::DataChunk& chunk,
                      std::span<const connector::ColumnId> column_ids,
                      duckdb::SelectionVector& kept, Scratch& scratch);
  void Replace(
    duckdb::DataChunk& chunk, std::span<const connector::ColumnId> column_ids,
    absl::FunctionRef<void(duckdb::idx_t row, const KeyHolder& holder)>
      replaced,
    Scratch& scratch);
  void Propose(duckdb::DataChunk& chunk,
               std::span<const connector::ColumnId> column_ids,
               Scratch& scratch);

  const ProposedKeys* Proposed(irs::field_id field) const;
  bool Probed(uint64_t id) const { return _probed.contains(id); }

 private:
  struct Arbiter {
    irs::field_id field = 0;
    ConstraintKey key;
    KeyProbe held;
    std::unique_ptr<ProposedKeys> proposed;
  };

  struct OwnRows {
    uint32_t index = 0;
    irs::doc_id_t docs = 0;
    const irs::DocumentMask* removed = nullptr;
    uint64_t generation = 0;
  };

  // What the parts of the statement that ran before this one wrote
  struct Written {
    LiveSegments live;
    std::vector<KeyProbe> segments;
    std::vector<ProposedKeys::Keys> buffered;
    duckdb::StringHeap heap;
  };

  void Encode(duckdb::DataChunk& chunk,
              std::span<const connector::ColumnId> column_ids,
              Scratch& scratch) const;
  const Written* WrittenBefore() const;
  // Visits every row whose key is taken, with the row that the statement finds
  // under it, or with none if a part of the statement has written that row.
  void ForEachHolder(
    Scratch& scratch, duckdb::idx_t count,
    absl::FunctionRef<void(duckdb::idx_t row, const KeyHolder* holder)> visit)
    const;
  bool Propose(Scratch& scratch,
               duckdb::idx_t row) ABSL_NO_THREAD_SAFETY_ANALYSIS;
  void ProposeOnce(Scratch& scratch, duckdb::idx_t count);
  void ProposeByShard(
    Scratch& scratch, size_t arbiter,
    const std::bitset<STANDARD_VECTOR_SIZE>& skip, duckdb::idx_t count,
    absl::FunctionRef<void(duckdb::idx_t row, bool inserted)> proposed);

  duckdb::ClientContext& _context;
  const StoreWrites& _w;
  const std::span<const irs::SegmentView> _segments;
  irs::Lazy<std::unique_ptr<const RowsRemovedByStatement>> _removed;
  irs::Lazy<std::unique_ptr<const Written>> _written;
  std::vector<Arbiter> _arbiters;
  irs::TrackedFlatHashSet<uint64_t> _probed;
  std::optional<OwnRows> _own;
};

struct LogSection {
  catalog::Oid relation = 0;
  StoreDelta delta;
};

struct PlacedRows {
  uint64_t segment = 0;
  uint64_t row = 0;
  uint64_t rows = 0;
};

using Stores = absl::InlinedVector<Store*, 4>;

struct NextLayout {
  Store* store = nullptr;
  LayoutPtr layout;
};

using NextLayouts = absl::btree_map<catalog::Oid, NextLayout>;

class Writes {
 public:
  Writes(catalog::Transaction& transaction, const std::atomic<Tick>& snapshot,
         catalog::WalkCounters& walks)
    : _transaction{transaction}, _snapshot{snapshot}, _walks{walks} {}
  ~Writes() { Abort(); }

  void RegisterWriter(const std::shared_ptr<Store>& store,
                      const catalog::Object& table, bool makes_rows = true);
  LayoutPtr LayoutToWrite(const Store& store);

  void Relayout(const std::shared_ptr<Store>& store, LayoutPtr layout);
  void ReplaceRows(const std::shared_ptr<Store>& store);
  void Discard(const Store& store);
  template<typename Each>
  void ForEachWritten(Each&& each) const {
    for (const auto& [oid, _] : _writes) {
      each(oid);
    }
  }

  void RewriteOwn(
    duckdb::ClientContext& context, const std::shared_ptr<Store>& store,
    absl::FunctionRef<void(const irs::SegmentView&, uint64_t begin,
                           uint64_t end, connector::SearchSinkInsertBaseImpl&)>
      feed);
  void TakePatches(duckdb::ClientContext& context, Store& store,
                   absl::FunctionRef<bool(const SegmentPatch&)> take,
                   absl::FunctionRef<void(const StoreVersion&, size_t,
                                          const irs::DocumentMask&)>
                     feed);

  void Rewritten(const std::shared_ptr<Store>& store,
                 std::shared_ptr<const StoreVersion> state);

  void AddOwnSegments(duckdb::ClientContext& context,
                      const std::shared_ptr<Store>& store,
                      std::unique_ptr<irs::SegmentSession> trx,
                      std::span<const irs::WrittenSegment> flushed,
                      const NumbersPtr& holds, bool placed_later);
  void PlaceRows(const std::shared_ptr<Store>& store,
                 std::span<const PlacedRows> rows);

  void AddInlineRows(duckdb::ClientContext& context,
                     const std::shared_ptr<Store>& store,
                     std::span<const connector::ColumnId> column_ids,
                     std::unique_ptr<duckdb::ColumnDataCollection> rows,
                     uint64_t bytes, uint64_t flush_above);

  void AddRemoval(duckdb::ClientContext& context,
                  const std::shared_ptr<Store>& store,
                  irs::DocRemovalBuilder&& positions);

  void AddPatches(const std::shared_ptr<Store>& store,
                  irs::TrackedVector<SegmentPatch>&& patches);
  void CheckConflicts(const Store& store);

  void AddSearchTruncate(duckdb::ClientContext& context,
                         const std::shared_ptr<Store>& store);

  void SetManifest(const std::shared_ptr<Store>& store,
                   std::shared_ptr<const FileManifest> manifest);

  ReadView Read(duckdb::ClientContext& context, Store& store);
  LayoutPtr LayoutToRead(duckdb::ClientContext& context, Store& store);
  const StoreVersion* CommittedVersion(const Store& store);
  const StoreVersion& PinnedVersion(duckdb::ClientContext& context,
                                    Store& store);
  connector::RowPositionDeduplicator& RowsOfStatement(
    duckdb::ClientContext& context, Store& store);
  std::unique_ptr<const RowsRemovedByStatement> RemovedByStatement(
    duckdb::ClientContext& context, Store& store);
  void ResetPins(bool all) noexcept;
  StoreRead LatestView(duckdb::ClientContext& context, Store& store);

  void KeepReferences(duckdb::ClientContext& context,
                      const std::shared_ptr<Store>& store,
                      duckdb::DataChunk& rows,
                      std::span<const connector::ColumnId> column_ids,
                      const duckdb::Vector& row_ids,
                      std::span<const connector::ColumnId> assigned);
  void CheckKeys(duckdb::ClientContext& context, const Store& store,
                 KeyConflict conflict, const ConflictArbiter* arbiter = nullptr,
                 const ConflictTarget* upserted = nullptr);
  void CheckKeysAtEnd(catalog::Oid table);

  std::unique_ptr<ConflictArbiter> ArbitrateConflicts(
    duckdb::ClientContext& context, const std::shared_ptr<Store>& store,
    std::span<const irs::field_id> fields);

  void CheckStatement(duckdb::ClientContext& context);

  void SetConstraints(duckdb::ClientContext& context,
                      std::span<const catalog::Oid> constraints, bool deferred);
  void SetAllConstraints(duckdb::ClientContext& context, bool deferred);

  // Refuses the rows of `table`, the whole table, whose reference key `spec`
  // the referenced table does not hold; the commit checks them again if the
  // referenced table changes before it.
  void VerifyReferences(duckdb::ClientContext& context,
                        const catalog::Object& table, const KeySpec& spec);

  void VerifyUniqueKey(duckdb::ClientContext& context,
                       const catalog::Object& table, const KeySpec& spec);

  void VerifyRules(duckdb::ClientContext& context, const catalog::Object& table,
                   std::vector<catalog::Oid> rules, bool snapshot_checked);

  bool Truncates(const Store& store) const;
  void RequireAlone(const Store& store) {
    FindStoreWrites(store.GetId())->alone = true;
  }
  bool HasChanges() const;
  bool WritesRows(const Store& store) const;
  const StoreWrites* FindDropped() const noexcept;
  [[noreturn]] void Lose(const StoreWrites& w);
  void PrepareCommit(duckdb::ClientContext& context);
  void AddLocked(Stores& stores) const;
  bool Validate(duckdb::ClientContext& context, const NextLayouts& layouts);
  std::vector<LogSection> TakeLog();
  void Apply(duckdb::ClientContext& context, Tick tick);
  void Finish() noexcept;

  Tick Conflict() const noexcept {
    return _conflict.load(std::memory_order_relaxed);
  }
  void Abort() noexcept;

 private:
  StoreWrites& EnsureStoreWrites(const std::shared_ptr<Store>& store);
  void CheckKeys(duckdb::ClientContext& context, StoreWrites& w,
                 KeyConflict conflict, const ConflictArbiter* arbiter,
                 const ConflictTarget* upserted);
  StoreWrites* FindStoreWrites(catalog::Oid store_id) const;
  bool HasOwnWrites(const Store& store);
  const StoreWrites::Pin& EnsurePin(duckdb::ClientContext& context,
                                    StoreWrites& w);
  Tick Snapshot() const noexcept {
    return _snapshot.load(std::memory_order_acquire);
  }
  const catalog::Object* TableOf(const StoreWrites& w) const;
  std::string_view ConstraintOf(const KeySpec& spec) const;
  std::vector<ReferencingKey> Referencing(catalog::Oid table) const;
  StoreWrites* Related(const Store& store, StoreWrites& w);
  void WaitFor(Tick commit) noexcept {
    _conflict.fetch_max(commit, std::memory_order_relaxed);
  }
  LayoutPtr LayoutToPack(const StoreWrites& w);
  void CheckChanged(const StoreWrites& w,
                    std::span<const StoreWrites::ChangedRows> changed);
  void CheckLayout(const StoreWrites& w);
  [[noreturn]] void ThrowDuplicateOrConflict(duckdb::ClientContext& context,
                                             const catalog::RoleAccess& role,
                                             const StoreWrites& w,
                                             const KeySpec& spec,
                                             std::string_view key, bool upsert);
  using KeepsMissing =
    absl::FunctionRef<bool(const duckdb::string_t& key, size_t rows)>;
  void CheckReferences(duckdb::ClientContext& context,
                       const catalog::RoleAccess& role, StoreWrites& w,
                       const KeySpec& spec,
                       std::span<const duckdb::string_t> keys,
                       KeepsMissing keeps);
  bool Defers(catalog::Oid constraint,
              duckdb::ConstraintCheckMode mode) const noexcept;
  void CheckOwnUnique(duckdb::ClientContext& context,
                      const catalog::RoleAccess& role, StoreWrites& w,
                      const KeySpec& spec,
                      std::span<const KeyProbe::Segment> segments,
                      const LiveSegments& live);
  void CheckOwnReferences(duckdb::ClientContext& context,
                          const catalog::RoleAccess& role, StoreWrites& w,
                          const KeySpec& spec, const LiveSegments& live);
  void CheckPostponed(duckdb::ClientContext& context);
  void CheckRemovedKeys(duckdb::ClientContext& context,
                        const catalog::RoleAccess& role, StoreWrites& w,
                        bool commit);
  void CheckTruncated(const catalog::RoleAccess& role, StoreWrites& w);
  void CatchUpKeys(duckdb::ClientContext& context, StoreWrites& w);
  void CheckNewRules(duckdb::ClientContext& context, StoreWrites& w);
  void CatchUpVerified(duckdb::ClientContext& context, StoreWrites& w,
                       bool last);
  void CatchUpKey(duckdb::ClientContext& context, StoreWrites& w,
                  StoreWrites::VerifiedKey& verified, bool last);
  void CatchUpReference(duckdb::ClientContext& context, StoreWrites& w,
                        StoreWrites::VerifiedReference& verified,
                        const catalog::Object* table, bool last);

  catalog::Transaction& _transaction;
  const std::atomic<Tick>& _snapshot;
  catalog::WalkCounters& _walks;
  mutable absl::Mutex _mutex;
  std::atomic<StoreWrites*> _listed{nullptr};
  std::atomic<bool> _statement_checks{false};
  std::atomic<Tick> _conflict{0};
  std::optional<bool> _all_deferred;
  irs::containers::FlatHashMap<catalog::Oid, bool> _own_deferred;
  std::map<catalog::Oid, StoreWrites> _writes;
};

}  // namespace sdb::search
