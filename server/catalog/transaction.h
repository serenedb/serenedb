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

#include <absl/base/thread_annotations.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdint>
#include <deque>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/main/client_context.hpp>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/operation.h"
#include "catalog/progress.h"
#include "catalog/sequence.h"
#include "catalog/source.h"
#include "catalog/transactions.h"
#include "catalog/version.h"
#include "catalog/view.h"
#include "search/layout.h"
#include "search/store.h"
#include "search/writes.h"

namespace sdb::catalog {

class Session;

enum class Isolation : uint8_t {
  ReadCommitted,
  RepeatableRead,
};

[[noreturn]] void ThrowWritesTwoPlaces();

class Transaction final {
 public:
  Transaction(Session& session, Isolation isolation, bool read_only);
  ~Transaction();

  Transaction(const Transaction&) = delete;
  Transaction& operator=(const Transaction&) = delete;

  Tick Id() const noexcept { return _id; }
  Tick Snapshot() const noexcept {
    return _snapshot.load(std::memory_order_acquire);
  }
  duckdb::timestamp_tz_t Start() const noexcept { return _start; }
  Isolation GetIsolation() const noexcept { return _isolation; }
  void SetIsolation(Isolation isolation) noexcept { _isolation = isolation; }
  bool ReadOnly() const noexcept { return _read_only; }
  void SetReadOnly(bool on) noexcept { _read_only = on; }
  bool HadQuery() const noexcept { return _queried; }
  void Queried() noexcept { _queried = true; }
  bool KeepsSnapshot() const noexcept {
    return _keeps_snapshot ||
           (_queried && _isolation == Isolation::RepeatableRead);
  }
  void HoldSnapshot() noexcept { _keeps_snapshot = true; }
  const CatalogView& View() const noexcept {
    return *_view.load(std::memory_order_acquire);
  }
  Session& GetSession() const noexcept { return _session; }

  void BeginStatement(duckdb::ClientContext& context);
  void EndStatement(duckdb::ClientContext& context);

  void Apply(duckdb::ClientContext& context, Operations operations);
  void ClaimLayout(duckdb::ClientContext& context, const Object& relation,
                   const search::LayoutChange& change);
  bool HasClaim(const search::Store& store) const noexcept;
  [[nodiscard]] search::Store::ReindexClaim ClaimReindex(
    duckdb::ClientContext& context, const Object& index);
  void ClaimPlace(const Object& place);
  void ComputedFrom(const Object& object);
  void ReleaseVersions(const search::Store& store);

  void Advance(const ObjectPtr& object, ProgressChange change,
               bool wakes = true);
  void ForgetPosition(Oid object);
  ProgressValue ProgressOf(const Object& object) const;
  void Took(const Object& sequence);

  bool HasMade(Oid oid) const noexcept;
  ObjectPtr Newest(Oid oid) const;
  std::vector<ObjectPtr> NewestReferring(Oid referenced, Kind kind) const;

  search::Writes& Writes() noexcept { return _writes; }
  RemoteSession& Remote(duckdb::ClientContext& context, const ObjectPtr& server)
    ABSL_LOCKS_EXCLUDED(_remotes_mutex);
  RemoteSession& Remote(duckdb::ClientContext& context, const Object& server)
    ABSL_LOCKS_EXCLUDED(_remotes_mutex);
  bool AskRemotesAgain(duckdb::ClientContext& context)
    ABSL_LOCKS_EXCLUDED(_remotes_mutex);
  void ForEachRemote(absl::FunctionRef<void(RemoteSession&)> each)
    ABSL_LOCKS_EXCLUDED(_remotes_mutex);
  void WriteTo(duckdb::ClientContext& context, Oid server);

  void Commit(duckdb::ClientContext& context);
  void Rollback() noexcept;

 private:
  class Commitment;

  struct Changes {
    void Add(Operations added, VersionPtr after);

    VersionPtr base;
    VersionPtr own;
    Operations operations;
  };
  struct Advanced {
    ObjectPtr object;
    ProgressChange change;
    bool wakes = false;
  };
  struct RemotePart {
    ObjectPtr server;
    std::unique_ptr<RemoteSession> session;
  };

  void Refresh();
  void Keep(const VersionPtr& version);
  void SetView();
  VersionPtr NewestFor(const VersionPtr& stored);
  VersionPtr VersionAt(bool session, Tick snapshot) const;
  const CatalogVersion& NewestVersionOf(Oid oid) const noexcept;
  void Apply(duckdb::ClientContext& context, Changes& changes,
             Operations operations);
  bool GiveRunning(duckdb::ClientContext& context, const CatalogVersion& before,
                   const CatalogVersion& after, Operations& operations);
  void Relayout(const CatalogVersion& before, const CatalogVersion& after,
                const Operations& operations);
  [[noreturn]] void Lose(std::string_view name);
  void CommitRemotes(duckdb::ClientContext& context)
    ABSL_LOCKS_EXCLUDED(_remotes_mutex);
  void Release(bool committed) noexcept;

  Session& _session;
  SessionSlot& _slot;
  const Tick _id;
  std::atomic<Tick> _snapshot;
  std::optional<Tick> _held;
  const duckdb::timestamp_tz_t _start;
  Isolation _isolation;
  bool _read_only;
  bool _queried = false;
  bool _keeps_snapshot = false;
  bool _released_versions = false;
  bool _marked = false;
  bool _ended = false;
  std::optional<Oid> _written;
  Tick _lost_to = 0;
  std::vector<VersionPtr> _kept;
  std::deque<CatalogView> _views;
  std::atomic<const CatalogView*> _view{nullptr};
  VersionPtr _newest;
  Tick _newest_commit = 0;
  Changes _stored;
  Changes _temporary;
  VersionPtr _committing;
  VersionPtr _committing_temporary;
  std::vector<Oid> _computed_from;
  std::vector<ObjectPtr> _made;
  std::vector<std::shared_ptr<search::Store>> _claims;
  std::vector<Advanced> _advanced;
  std::vector<std::shared_ptr<Counter>> _counters;
  std::vector<std::shared_ptr<Counter>> _replacing;
  search::Writes _writes;
  absl::Mutex _remotes_mutex;
  std::deque<RemotePart> _remotes ABSL_GUARDED_BY(_remotes_mutex);
};

Oid OidOf(const Operation& operation) noexcept;
std::vector<Oid> ChangedRelations(const CatalogVersion& before,
                                  const CatalogVersion& after,
                                  const Operations& operations);

}  // namespace sdb::catalog
