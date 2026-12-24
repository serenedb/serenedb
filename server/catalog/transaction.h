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

#include <atomic>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/main/client_context.hpp>
#include <memory>
#include <optional>
#include <span>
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

namespace sdb::search {

class Store;
class Writes;

}  // namespace sdb::search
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
  bool KeepsSnapshot() const noexcept {
    return _keeps_snapshot || _isolation == Isolation::RepeatableRead;
  }
  const CatalogView& View() const noexcept { return *_view; }
  Session& GetSession() const noexcept { return _session; }

  void BeginStatement(duckdb::ClientContext& context);
  void EndStatement(duckdb::ClientContext& context);
  void HoldSnapshot() noexcept;

  void Apply(duckdb::ClientContext& context, Operations operations);
  void ClaimLayout(duckdb::ClientContext& context, const Object& relation,
                   search::LayoutChange change);
  void ClaimPlace(duckdb::ClientContext& context, const Object& place);
  void ComputedFrom(ObjectPtr object);
  void ReleaseVersions(const std::shared_ptr<search::Store>& store);

  void Advance(const ObjectPtr& object, ProgressChange change);
  void ForgetPosition(Oid object);
  ProgressValue ProgressOf(const Object& object) const;
  void Took(const Object& sequence);

  bool HasClaim(const search::Store& store) const noexcept;
  ObjectPtr Newest(Oid oid) const;
  std::vector<ObjectPtr> NewestReferring(Oid referenced, Kind kind) const;

  search::Writes& Writes() noexcept { return *_writes; }
  RemoteSession& Remote(duckdb::ClientContext& context,
                        const ObjectPtr& server);
  bool AskRemotesAgain(duckdb::ClientContext& context);
  void WriteTo(duckdb::ClientContext& context, Oid server);

  void Commit(duckdb::ClientContext& context);
  void Rollback() noexcept;

 private:
  struct RemotePart {
    ObjectPtr server;
    std::unique_ptr<RemoteSession> session;
    CommitKind kind = CommitKind::None;
    bool written = false;
  };
  struct AdvancedObject {
    ObjectPtr object;
    ProgressChange change;
  };
  struct Claimed {
    std::shared_ptr<search::Store> store;
    Oid relation = 0;
  };

  void Refresh();
  void SetView();
  void KeepSnapshot();
  void ApplyStored(duckdb::ClientContext& context, Operations operations);
  void ApplySession(duckdb::ClientContext& context, Operations operations);
  void GiveRunning(duckdb::ClientContext& context, const CatalogVersion& before,
                   Operations& operations);
  void CommitRemotes(duckdb::ClientContext& context);
  void Release(bool committed) noexcept;

  Session& _session;
  SessionSlot& _slot;
  const Tick _id;
  std::atomic<Tick> _snapshot;
  std::optional<Tick> _held;
  const duckdb::timestamp_tz_t _start;
  Isolation _isolation;
  const bool _read_only;
  bool _keeps_snapshot = false;
  bool _released_versions = false;
  bool _marked = false;
  bool _ended = false;
  Tick _stored_commit = 0;
  Tick _newest_commit = 0;
  Tick _lost_to = 0;
  std::optional<CatalogView> _view;
  VersionPtr _base;
  VersionPtr _own;
  VersionPtr _session_base;
  VersionPtr _session_own;
  Operations _operations;
  Operations _session_operations;
  std::vector<ObjectPtr> _computed_from;
  std::vector<ObjectPtr> _made;
  std::vector<Claimed> _claims;
  std::vector<AdvancedObject> _advanced;
  std::vector<std::shared_ptr<Counter>> _counters;
  std::vector<std::shared_ptr<Counter>> _replacing;
  std::unique_ptr<search::Writes> _writes;
  std::vector<RemotePart> _remotes;
  std::optional<Oid> _written;
};

}  // namespace sdb::catalog
