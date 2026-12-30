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
#include <absl/container/inlined_vector.h>
#include <absl/functional/any_invocable.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdint>
#include <forward_list>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/timestamp.hpp"
#include "server/catalog/instance_directory.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/operation.hpp"
#include "server/catalog/sequence.hpp"
#include "server/catalog/subscription_progress.hpp"
#include "server/catalog/transactions.hpp"
#include "server/catalog/version.hpp"
#include "server/catalog/view.hpp"
#include "server/remote/source.hpp"
#include "server/storage/layout.hpp"
#include "server/storage/store.hpp"
#include "server/storage/writes.hpp"

namespace sdb::catalog {

class Session;

enum class Isolation : uint8_t {
  ReadUncommitted,
  ReadCommitted,
  RepeatableRead,
};

struct TransactionModes {
  Isolation isolation = Isolation::RepeatableRead;
  bool read_only = false;
  bool deferrable = false;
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
  bool Deferrable() const noexcept { return _deferrable; }
  void SetDeferrable(bool on) noexcept { _deferrable = on; }
  TransactionModes Modes() const noexcept {
    return {_isolation, _read_only, _deferrable};
  }
  bool HadQuery() const noexcept { return _queried; }
  void Queried() noexcept { _first_query = !std::exchange(_queried, true); }
  uint64_t Statements() const noexcept { return _statements; }
  void CountStatement() noexcept { ++_statements; }
  bool KeepsSnapshot() const noexcept {
    return _keeps_snapshot ||
           (_queried && _isolation == Isolation::RepeatableRead);
  }
  const CatalogView& View() const noexcept {
    return *_view.load(std::memory_order_acquire);
  }

  void BeginStatement();
  void EndStatement(duckdb::ClientContext& context);

  void Apply(duckdb::ClientContext& context, Operations operations);
  void ClaimLayout(const Object& relation, const search::LayoutChange& change);
  bool HasClaim(const search::Store& store) const;
  void ClaimReindex(duckdb::ClientContext& context, const Object& index);
  void ClaimPlace(const Object& place);
  void ComputedFrom(const Object& object) {
    _computed_from.push_back(object.header.oid);
  }
  void ReleaseVersions(const search::Store& store);
  void AtEnd(absl::AnyInvocable<void(bool committed)> then) {
    _at_end.push_back(std::move(then));
  }

  void Advance(const Object& object, ProgressChange change, bool wakes = true);
  void ForgetPosition(Oid object);
  ProgressValue ProgressOf(const Object& object) const;
  void Took(const Object& sequence, Lsn place);

  bool HasMade(Oid oid) const noexcept {
    return _stored.own && _stored.own->Find(oid) && !_stored.base->Find(oid);
  }
  template<typename Each>
  void ForEachMade(Each&& each) const {
    for (const auto& made : _made) {
      each(made->header.oid);
    }
  }
  VersionPtr SecretsNow() const;
  const Object* Newest(Oid oid) const noexcept {
    return NewestVersionOf(oid).Find(oid).get();
  }
  template<typename Each>
  void ForEachNewestReferring(Oid referenced, Kind kind, Each&& each) const {
    const auto& version = NewestVersionOf(referenced);
    Oid last = 0;
    version.ForEachReference(referenced, kind, [&](const ReferenceKey& key) {
      if (key.object != last) {
        last = key.object;
        each(*version.Find(last));
      }
    });
  }

  search::Writes& Writes() noexcept { return _writes; }
  RemoteSession& Remote(duckdb::ClientContext& context, const Object& server)
    ABSL_LOCKS_EXCLUDED(_remotes_mutex);
  const std::shared_ptr<const InstanceDirectory>& Directory(
    duckdb::ClientContext& context, const Object& server)
    ABSL_LOCKS_EXCLUDED(_remotes_mutex);
  std::shared_ptr<const InstanceDirectory> DirectoryHolding(
    const Object& object) ABSL_LOCKS_EXCLUDED(_remotes_mutex);
  bool AskRemotesAgain() ABSL_LOCKS_EXCLUDED(_remotes_mutex);
  void ForEachRemote(absl::FunctionRef<void(RemoteSession&)> each)
    ABSL_LOCKS_EXCLUDED(_remotes_mutex);
  void WriteTo(Oid server);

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
  struct Drawn {
    std::shared_ptr<const Counter> counter;
    Oid sequence = 0;
  };
  struct Advanced {
    Oid object = 0;
    bool wakes = false;
    ProgressChange change;
  };
  struct RemotePart {
    Oid server = 0;
    std::unique_ptr<RemoteSession> session;
  };
  struct HeldDirectory {
    const Definition* definition = nullptr;
    std::shared_ptr<const InstanceDirectory> directory;
  };

  void Refresh();
  void SetView();
  VersionPtr NewestFor(const VersionPtr& stored);
  const VersionPtr& SeenVersion(bool session) const;
  const CatalogVersion& NewestVersionOf(Oid oid) const noexcept {
    if (IsSession(oid)) {
      return _committing_temporary ? *_committing_temporary : View().Session();
    }
    return _committing ? *_committing : View().Newest();
  }
  void Apply(duckdb::ClientContext& context, Changes& changes,
             Operations operations);
  void GiveRunning(duckdb::ClientContext& context, const CatalogVersion& before,
                   CatalogVersion& after, Operations& operations);
  void Relayout(const CatalogVersion& before, const CatalogVersion& after,
                const Operations& operations);
  [[noreturn]] void Lose(std::string_view name);
  RemoteSession* FindRemote(Oid server) const noexcept
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_remotes_mutex);
  void SyncSequences() const;
  void CommitRemotes(duckdb::ClientContext& context)
    ABSL_LOCKS_EXCLUDED(_remotes_mutex);
  void EndRemotes(absl::FunctionRef<void(RemoteSession&)> end)
    ABSL_LOCKS_EXCLUDED(_remotes_mutex);
  void Release(bool committed) noexcept;

  Session& _session;
  SessionSlot& _slot;
  const Tick _id;
  std::atomic<Tick> _snapshot;
  std::optional<Tick> _held;
  const duckdb::timestamp_tz_t _start;
  uint64_t _statements = 0;
  Isolation _isolation;
  bool _read_only;
  bool _deferrable = false;
  bool _queried = false;
  bool _first_query = false;
  bool _keeps_snapshot = false;
  bool _released_versions = false;
  bool _marked = false;
  bool _ended = false;
  std::optional<Oid> _written;
  Tick _lost_to = 0;
  absl::InlinedVector<VersionPtr, 2> _kept;
  std::optional<CatalogView> _first_view;
  std::forward_list<CatalogView> _views;
  std::atomic<const CatalogView*> _view{nullptr};
  VersionPtr _newest;
  Tick _newest_commit = 0;
  Changes _stored;
  Changes _temporary;
  VersionPtr _committing;
  VersionPtr _committing_temporary;
  std::vector<Oid> _computed_from;
  std::vector<ObjectPtr> _made;
  std::vector<search::Store*> _claims;
  std::vector<search::Store::ReindexClaim> _reindexes;
  std::vector<absl::AnyInvocable<void(bool)>> _at_end;
  std::vector<Advanced> _advanced;
  std::vector<Drawn> _drawn;
  std::vector<Counter*> _replacing;
  Lsn _sequences_place = 0;
  search::Writes _writes;
  absl::Mutex _remotes_mutex;
  std::forward_list<RemotePart> _remotes ABSL_GUARDED_BY(_remotes_mutex);
  std::forward_list<HeldDirectory> _directories ABSL_GUARDED_BY(_remotes_mutex);
};

std::vector<Oid> ChangedRelations(const CatalogVersion& before,
                                  const CatalogVersion& after,
                                  const Operations& operations);

}  // namespace sdb::catalog
