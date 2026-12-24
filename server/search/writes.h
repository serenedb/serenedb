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
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdint>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/definition.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/role_graph.h"
#include "catalog/walk.h"
#include "connector/column_id.h"
#include "connector/file_manifest.h"
#include "connector/search_sink_writer.hpp"
#include "search/conflict_arbiter.h"
#include "search/layout.h"
#include "search/store.h"
#include "search/store_commit.h"
#include "search/store_version.h"
#include "search/store_writes.h"

namespace sdb::catalog {

class Transaction;

}  // namespace sdb::catalog
namespace sdb::search {

enum class KeyConflict : uint8_t {
  Unique,
  Upsert,
  UpsertUpdate,
};

using StoresByOid = absl::btree_map<catalog::Oid, std::shared_ptr<Store>>;
using LayoutsByOid = absl::btree_map<catalog::Oid, LayoutPtr>;

class Writes {
 public:
  explicit Writes(catalog::Transaction& transaction)
    : _transaction{transaction} {}
  ~Writes() { Abort(); }

  Writes(const Writes&) = delete;
  Writes& operator=(const Writes&) = delete;

  ReadView Read(duckdb::ClientContext& context, Store& store);
  std::shared_ptr<const IndexConfig> ConfigOf(duckdb::ClientContext& context,
                                              Store& store, catalog::Oid index);
  const StoreVersion& PinnedVersion(duckdb::ClientContext& context,
                                    Store& store);
  StoreRead LatestView(duckdb::ClientContext& context, Store& store);
  std::optional<Tick> DataTick(const Store& store);
  std::optional<Tick> SegmentsTick(const Store& store);
  void ResetPins(bool all) noexcept;

  void RegisterWriter(const std::shared_ptr<Store>& store,
                      const catalog::Object& table, bool makes_rows = true);
  LayoutPtr LayoutToWrite(const Store& store) const;
  void AddOwnSegments(const std::shared_ptr<Store>& store,
                      std::unique_ptr<irs::SegmentSession> trx,
                      std::span<const irs::WrittenSegment> flushed,
                      const NumbersPtr& holds);
  void AddInlineRows(duckdb::ClientContext& context,
                     const std::shared_ptr<Store>& store,
                     std::span<const connector::ColumnId> column_ids,
                     std::unique_ptr<duckdb::ColumnDataCollection> rows,
                     uint64_t bytes, uint64_t flush_above);
  void AddRemoval(duckdb::ClientContext& context,
                  const std::shared_ptr<Store>& store,
                  irs::DocRemovalBuilder&& positions);
  void AddPatches(const std::shared_ptr<Store>& store,
                  std::vector<SegmentPatch>&& patches);
  void AddSearchTruncate(duckdb::ClientContext& context,
                         const std::shared_ptr<Store>& store);
  void ReplaceRows(const std::shared_ptr<Store>& store);
  void SetManifest(const std::shared_ptr<Store>& store,
                   std::shared_ptr<const FileManifest> manifest);
  void CheckConflicts(const Store& store);

  void CheckKeys(duckdb::ClientContext& context, const Store& store,
                 KeyConflict conflict,
                 const ConflictArbiter* arbiter = nullptr);
  std::unique_ptr<ConflictArbiter> ArbitrateConflicts(
    duckdb::ClientContext& context, const std::shared_ptr<Store>& store,
    std::span<const irs::field_id> fields);
  void CheckStatement(duckdb::ClientContext& context);

  void VerifyUniqueKey(duckdb::ClientContext& context,
                       const catalog::Object& table, const KeySpec& spec);
  void VerifyReferences(duckdb::ClientContext& context,
                        const catalog::Object& table, const KeySpec& spec);
  void VerifyRules(duckdb::ClientContext& context, const catalog::Object& table,
                   std::vector<catalog::Oid> rules, bool snapshot_checked);

  void Rewritten(const std::shared_ptr<Store>& store,
                 std::shared_ptr<const StoreVersion> state);
  void RewriteOwn(duckdb::ClientContext& context, Store& store,
                  absl::FunctionRef<void(const irs::SegmentView&,
                                         connector::SearchSinkInsertBaseImpl&)>
                    feed);
  void TakePatches(duckdb::ClientContext& context, Store& store,
                   absl::FunctionRef<bool(const SegmentPatch&)> take,
                   absl::FunctionRef<void(const StoreVersion&, size_t,
                                          const irs::DocumentMask&)>
                     feed);
  void Relayout(const std::shared_ptr<Store>& store, LayoutPtr layout);

  void Discard(const Store& store);

  bool Truncates(const Store& store) const;
  void RequireAlone(const Store& store);
  bool HasChanges() const;
  bool WritesRows(const Store& store) const;
  void Prepare(duckdb::ClientContext& context);
  void AddLocked(StoresByOid& stores) const;
  bool Validate(duckdb::ClientContext& context, const LayoutsByOid& layouts);
  std::vector<LogSection> TakeLog();
  void Apply(duckdb::ClientContext& context, Tick tick);
  void Finish() noexcept;

  Tick Conflict() const noexcept {
    return _conflict.load(std::memory_order_relaxed);
  }
  void Abort() noexcept;

 private:
  struct ReferencingKey {
    catalog::ObjectPtr table;
    const catalog::Constraint* constraint = nullptr;
  };
  struct RemovedRowKeys {
    std::vector<StoreWrites::RemovedKeys> keys;
    duckdb::StringHeap heap;
  };

  Tick Snapshot() const noexcept;
  catalog::WalkCounters& Walks() const noexcept;
  void WaitFor(Tick commit) noexcept;
  [[noreturn]] void Lose(const StoreWrites& w);

  StoreWrites& EnsureStoreWrites(const std::shared_ptr<Store>& store);
  StoreWrites* FindStoreWrites(const Store& store) const;
  const StoreWrites::Pin& EnsurePin(duckdb::ClientContext& context,
                                    StoreWrites& w);
  bool HasOwnWrites(const Store& store) const;
  RemovedRowKeys RemovedKeysOf(duckdb::ClientContext& context,
                               const StoreWrites& w, const StoreVersion& reader,
                               const irs::DocRemoval& removal) const;
  void Pack(duckdb::ClientContext& context, StoreWrites& w);
  void CheckLayout(const StoreWrites& w);

  catalog::ObjectPtr TableOf(const StoreWrites& w) const;
  std::string ConstraintOf(const KeySpec& spec) const;
  std::vector<ReferencingKey> Referencing(catalog::Oid table) const;
  StoreWrites* Related(const Store& store, StoreWrites& w);

  void CheckTouched(const StoreWrites& w,
                    std::span<const StoreWrites::TouchedRows> touched);
  [[noreturn]] void ThrowDuplicate(duckdb::ClientContext& context,
                                   const catalog::RoleAccess& role,
                                   const catalog::Object& table,
                                   const KeySpec& spec, std::string_view key);
  [[noreturn]] void ThrowDuplicateOrConflict(
    duckdb::ClientContext& context, const catalog::RoleAccess& role,
    const StoreWrites& w, const KeySpec& spec, std::string_view key,
    bool upsert);
  [[noreturn]] void ThrowNotUnique(duckdb::ClientContext& context,
                                   const catalog::Object& table,
                                   const KeySpec& spec, std::string_view key);
  void CheckReferences(duckdb::ClientContext& context,
                       const catalog::RoleAccess& role, StoreWrites& w,
                       const KeySpec& spec,
                       std::span<const duckdb::string_t> keys);
  void CheckRemovedKeys(duckdb::ClientContext& context,
                        const catalog::RoleAccess& role, StoreWrites& w,
                        bool commit);
  void CheckTruncated(duckdb::ClientContext& context,
                      const catalog::RoleAccess& role, StoreWrites& w);
  void CollectRemovedKeys(duckdb::ClientContext& context, StoreWrites& w,
                          const LiveSegments& live);
  void CatchUpKeys(duckdb::ClientContext& context, StoreWrites& w);
  void CheckNewRules(duckdb::ClientContext& context, StoreWrites& w);
  void CatchUpVerified(duckdb::ClientContext& context, StoreWrites& w,
                       bool last);
  void CatchUpKey(duckdb::ClientContext& context, StoreWrites& w,
                  StoreWrites::VerifiedKey& verified, bool last);
  void CatchUpReference(duckdb::ClientContext& context, StoreWrites& w,
                        StoreWrites::VerifiedReference& verified, bool last);

  catalog::Transaction& _transaction;
  mutable absl::Mutex _mutex;
  std::atomic<StoreWrites*> _listed{nullptr};
  std::atomic<bool> _statement_checks{false};
  std::atomic<Tick> _conflict{0};
  irs::containers::NodeHashMap<const Store*, StoreWrites> _writes;
};

}  // namespace sdb::search
