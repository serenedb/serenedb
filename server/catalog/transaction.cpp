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

#include "server/catalog/transaction.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <ranges>
#include <span>
#include <string>
#include <utility>
#include <variant>

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/directory.hpp"
#include "server/catalog/running.hpp"
#include "server/catalog/session.hpp"

namespace sdb::catalog {
namespace {

VersionPtr Borrowed(const CatalogVersion& version) {
  return {VersionPtr{}, &version};
}

[[noreturn]] void ThrowClaimed(const Object& relation, int32_t process) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
    ERR_MSG(relation.header.kind == Kind::Table ? "table" : "index", " \"",
            relation.header.name, "\" is being changed by another transaction"),
    ERR_DETAIL(process == 0
                 ? std::string{"Background work is changing it."}
                 : absl::StrCat("Process ", process, " is changing it.")),
    ERR_HINT("Retry once that transaction commits or rolls back."));
}

}  // namespace

void ThrowWritesTwoPlaces() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("cannot write to two servers in one transaction"),
    ERR_DETAIL("A transaction writes to the databases of this server or to "
               "one foreign server."));
}

std::vector<Oid> ChangedRelations(const CatalogVersion& before,
                                  const CatalogVersion& after,
                                  const Operations& operations) {
  std::vector<Oid> relations;
  for (const auto& operation : operations) {
    const auto oid = OidOf(operation);
    const auto& was = before.Find(oid);
    const auto& is = after.Find(oid);
    const auto& object = is ? is : was;
    if (!object || (was && is && was->definition == is->definition)) {
      continue;
    }
    if (object->header.kind == Kind::Table) {
      relations.push_back(oid);
    } else if (object->header.kind == Kind::Index) {
      relations.push_back(object->running ? oid : object->header.parent);
    }
  }
  irs::containers::SortUnique(relations);
  return relations;
}

void Transaction::Changes::Add(Operations added, VersionPtr after) {
  operations.append_range(added | std::views::as_rvalue);
  own = std::move(after);
}

Transaction::Transaction(Session& session, Isolation isolation, bool read_only)
  : _session{session},
    _slot{session.Slot()},
    _id{Transactions::Get().NextId()},
    _snapshot{Transactions::Get().Acquire(_slot.snapshot)},
    _start{duckdb::Timestamp::GetCurrentTimestamp()},
    _isolation{isolation},
    _read_only{read_only},
    _writes{*this, _snapshot, _slot.walks} {}

Transaction::~Transaction() { Rollback(); }

void Transaction::BeginStatement() {
  if (!KeepsSnapshot()) {
    Refresh();
  }
  if (!_views.empty()) {
    _views.erase_after(_views.begin(), _views.end());
  }
  SetView();
}

void Transaction::EndStatement(duckdb::ClientContext& context) {
  _writes.CheckStatement(context);
  _writes.ResetPins(!KeepsSnapshot());
}

void Transaction::ReadAs(Transaction& other) {
  _view.store(&other.View(), std::memory_order_release);
  std::forward_list<HeldDirectory> directories;
  {
    absl::MutexLock lock{&other._remotes_mutex};
    directories = other._directories;
  }
  absl::MutexLock lock{&_remotes_mutex};
  _directories = std::move(directories);
}

const VersionPtr& Transaction::SeenVersion(bool session) const {
  return (session ? _session.Objects()->chain.At(Snapshot(), _slot.walks)
                  : Transactions::Get().CatalogAt(Snapshot(), _slot.walks))
    .state;
}

void Transaction::Refresh() {
  auto& transactions = Transactions::Get();
  const auto previous = Snapshot();
  if (transactions.LastCommit() == previous) {
    return;
  }
  if (!_held && _writes.HasChanges()) {
    _held = previous;
    _slot.held.store(previous, std::memory_order_seq_cst);
  }
  irs::containers::ReserveMore(_kept, 2);
  const WalkGuard guard{_slot.walks};
  const auto& stored = SeenVersion(false);
  const auto* temporary = _session.Objects() ? &SeenVersion(true) : nullptr;
  _snapshot.store(transactions.Acquire(_slot.snapshot),
                  std::memory_order_release);
  if (SeenVersion(false) != stored) {
    _kept.push_back(stored);
  }
  if (temporary && SeenVersion(true) != *temporary) {
    _kept.push_back(*temporary);
  }
  transactions.Ended(previous);
}

void Transaction::SetView() {
  static const CatalogVersion kNothing;
  auto stored = _stored.own ? _stored.own : Borrowed(*SeenVersion(false));
  auto temporary = _temporary.own       ? _temporary.own
                   : _session.Objects() ? Borrowed(*SeenVersion(true))
                                        : Borrowed(kNothing);
  if (_session.Objects()) {
    temporary = _session.WithLabelsOf(*stored, std::move(temporary));
  }
  auto newest = NewestFor(stored);
  if (const auto* view = _view.load(std::memory_order_relaxed);
      view && &view->Stored() == stored.get() &&
      &view->Session() == temporary.get() && &view->Newest() == newest.get()) {
    return;
  }
  const auto& view =
    _first_view ? _views.emplace_front(std::move(stored), std::move(temporary),
                                       std::move(newest))
                : _first_view.emplace(std::move(stored), std::move(temporary),
                                      std::move(newest));
  _view.store(&view, std::memory_order_release);
}

VersionPtr Transaction::NewestFor(const VersionPtr& stored) {
  auto& transactions = Transactions::Get();
  const auto commit = transactions.CatalogCommit();
  if (commit <= Snapshot()) {
    return stored;
  }
  if (!_newest || _newest_commit != commit) {
    _newest = transactions.Published();
    if (_stored.own) {
      _newest = _newest->With(_stored.operations, *_stored.base);
    }
    _newest_commit = commit;
  }
  return _newest;
}

VersionPtr Transaction::SecretsNow() const {
  auto published = Transactions::Get().Published();
  const auto changes_secret = [&](const Operation& operation) {
    const auto* put = std::get_if<Put>(&operation);
    const auto& object =
      put ? put->object : _stored.base->Find(OidOf(operation));
    return object && object->header.kind == Kind::Secret;
  };
  if (absl::c_any_of(_stored.operations, changes_secret)) {
    return published->With(_stored.operations, *_stored.base);
  }
  return published;
}

void Transaction::Apply(duckdb::ClientContext& context, Operations operations) {
  Operations stored;
  Operations temporary;
  for (auto& operation : operations) {
    if (const auto* remote = std::get_if<RemoteChange>(&operation)) {
      WriteTo(remote->server);
      ChangeRemote(context, View().Get(remote->server), *remote->statement,
                   remote->target);
      continue;
    }
    (IsSession(OidOf(operation)) ? temporary : stored)
      .push_back(std::move(operation));
  }
  if (!stored.empty()) {
    WriteTo(0);
    _keeps_snapshot = true;
    Apply(context, _stored, std::move(stored));
  }
  if (!temporary.empty()) {
    _session.OwnObjects();
    Apply(context, _temporary, std::move(temporary));
  }
  _newest.reset();
  SetView();
}

void Transaction::Apply(duckdb::ClientContext& context, Changes& changes,
                        Operations operations) {
  if (!changes.base) {
    changes.base = SeenVersion(&changes == &_temporary);
  }
  const auto before = changes.own ? changes.own : changes.base;
  auto after = before->With(operations);
  GiveRunning(context, *before, *after, operations);
  Relayout(*before, *after, operations);
  changes.Add(std::move(operations), std::move(after));
}

void Transaction::GiveRunning(duckdb::ClientContext& context,
                              const CatalogVersion& before,
                              CatalogVersion& after, Operations& operations) {
  for (auto& operation : operations) {
    auto* put = std::get_if<Put>(&operation);
    if (!put) {
      continue;
    }
    if (!put->object->running) {
      auto running = MakeRunning(context, after, *put->object);
      if (!running) {
        continue;
      }
      auto object = std::make_shared<Object>(*put->object);
      object->running = std::move(running);
      put->object = std::move(object);
      after.SetRunning(put->object);
    }
    const auto& object = *put->object;
    const auto& was = before.Find(object.header.oid);
    if (was && was->running == object.running) {
      continue;
    }
    _made.push_back(put->object);
    if (object.header.kind == Kind::Tablespace) {
      object.RunningAs<Location>().Create();
    } else if (object.header.kind == Kind::Sequence && was) {
      _replacing.push_back(&was->RunningAs<Counter>());
      _replacing.back()->Replacing();
    }
  }
}

void Transaction::Relayout(const CatalogVersion& before,
                           const CatalogVersion& after,
                           const Operations& operations) {
  for (const auto oid : ChangedRelations(before, after, operations)) {
    const auto& was = before.Find(oid);
    const auto& is = after.Find(oid);
    if (!was) {
      continue;
    }
    const auto store = std::static_pointer_cast<search::Store>(was->running);
    if (!is) {
      _writes.Discard(*store);
      continue;
    }
    _writes.Relayout(
      store, search::MakeLayout(after, *is, store->CurrentLayout().get()));
  }
}

void Transaction::Lose(std::string_view name) {
  _lost_to = Transactions::Get().LastPlaced();
  ThrowConcurrentUpdate(name);
}

search::LayoutPtr Transaction::ClaimLayout(const Object& relation,
                                           const search::LayoutChange& change) {
  const auto oid = relation.header.oid;
  const bool temporary = IsSession(oid);
  auto& transactions = Transactions::Get();
  if (!temporary) {
    transactions.LogOids();
  }
  auto& store = relation.RunningAs<search::Store>();
  if (!change.AddsNothing()) {
    store.RequireReadable();
  }
  const auto& changes = temporary ? _temporary : _stored;
  const auto& started =
    (changes.base ? changes.base : SeenVersion(temporary))->Find(oid);
  irs::containers::ReserveMore(_claims, 1);
  search::LayoutPtr before;
  {
    absl::MutexLock lock{&store.CommitMutex()};
    if (started) {
      const auto version =
        temporary ? _session.Objects()->chain.Latest(Snapshot(), _slot.walks)
                  : transactions.Installed(Snapshot(), _slot.walks);
      const auto& installed = version->Find(oid);
      if (!installed || installed->definition != started->definition) {
        Lose(relation.header.name);
      }
    }
    const auto claimed = store.Claimed();
    if (claimed.transaction != 0 && claimed.transaction != _id) {
      ThrowClaimed(relation, claimed.process);
    }
    before = store.LockedLayout();
    store.ClaimLayout(
      {.transaction = _id, .process = _session.LoggedIn().process},
      relation.header.kind == Kind::Table
        ? search::WithAdded(before, View().VersionOf(oid), relation, change)
        : before);
    if (claimed.transaction == 0) {
      _claims.push_back(&store);
    }
  }
  SDB_PARK_ONCE_ON_FAILURE("pause_after_layout_claim");
  return before;
}

bool Transaction::HasClaim(const search::Store& store) const {
  absl::MutexLock lock{&store.CommitMutex()};
  return store.Claimed().transaction == _id;
}

void Transaction::ClaimReindex(duckdb::ClientContext& context,
                               const Object& index) {
  auto& store = index.RunningAs<search::Store>();
  store.RequireReadable();
  if (absl::c_any_of(
        _reindexes, [&](const auto& claim) { return claim.get() == &store; })) {
    return;
  }
  irs::containers::ReserveMore(_reindexes, 1);
  auto claim = store.ClaimReindex(context, _reindexes.empty());
  if (!claim) {
    Lose(index.header.name);
  }
  _reindexes.push_back(std::move(claim));
  if (_keeps_snapshot ||
      (!_first_query && _isolation == Isolation::RepeatableRead)) {
    if (store.LastWrite() > Snapshot()) {
      Lose(index.header.name);
    }
    return;
  }
  Refresh();
  SetView();
  if (!View().Find(index.header.oid)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
      ERR_MSG("index \"", index.header.name, "\" does not exist"));
  }
}

void Transaction::ClaimPlace(const Object& place) {
  if (!Transactions::Get().Mark(place.header.oid, _id)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_IN_USE),
                    ERR_MSG("database \"", place.header.name,
                            "\" is being dropped by another session"));
  }
  _marked = true;
}

void Transaction::ReleaseVersions(const search::Store& store) {
  std::vector<Tick> snapshots{Snapshot()};
  if (_held) {
    snapshots.push_back(*_held);
  }
  Transactions::Get().ReleaseVersions(store.GetId(), _slot, snapshots);
  _released_versions = true;
}

void Transaction::Advance(const Object& object, ProgressChange change,
                          bool wakes) {
  const auto oid = object.header.oid;
  auto it = absl::c_find_if(_advanced, [&](const Advanced& advanced) {
    return advanced.object == oid;
  });
  if (it == _advanced.end()) {
    it = _advanced.insert(it, Advanced{.object = oid});
  }
  it->change.Merge(std::move(change));
  it->wakes = it->wakes || wakes;
}

void Transaction::ForgetPosition(Oid object) {
  for (auto& advanced : _advanced) {
    if (advanced.object == object) {
      advanced.change.position.reset();
      advanced.change.assign = false;
    }
  }
}

ProgressValue Transaction::ProgressOf(const Object& object) const {
  auto value = object.RunningAs<Progress>().At(Snapshot());
  for (const auto& advanced : _advanced) {
    if (advanced.object == object.header.oid) {
      value = catalog::Apply(value, Decide(value, advanced.change));
    }
  }
  return value;
}

void Transaction::Took(const Object& sequence, Lsn place) {
  const auto* counter = &sequence.RunningAs<Counter>();
  const auto is_same = [&](const Drawn& drawn) {
    return drawn.counter.get() == counter;
  };
  if ((_drawn.empty() || !is_same(_drawn.back())) &&
      absl::c_none_of(_drawn, is_same)) {
    _drawn.emplace_back(
      std::static_pointer_cast<const Counter>(sequence.running),
      sequence.header.oid);
  }
  _sequences_place = std::max(_sequences_place, place);
}

RemoteSession* Transaction::FindRemote(Oid server) const noexcept {
  const auto it = absl::c_find_if(_remotes, [&](const RemotePart& remote) {
    return remote.server == server && remote.session;
  });
  return it == _remotes.end() ? nullptr : it->session.get();
}

RemoteSession& Transaction::Remote(duckdb::ClientContext& context,
                                   const Object& server) {
  const auto oid = server.header.oid;
  {
    absl::MutexLock lock{&_remotes_mutex};
    if (auto* open = FindRemote(oid)) {
      return *open;
    }
  }
  auto session = BeginRemote(context, server, _read_only);
  auto& open = [&] -> RemoteSession& {
    absl::MutexLock lock{&_remotes_mutex};
    auto* first = FindRemote(oid);
    return first ? *first
                 : *_remotes.emplace_front(oid, std::move(session)).session;
  }();
  if (session) {
    RollbackRemote(*session);
  }
  return open;
}

const std::shared_ptr<const InstanceDirectory>& Transaction::Directory(
  duckdb::ClientContext& context, const Object& server) {
  const auto* definition = server.definition.get();
  const auto same = [&](const HeldDirectory& held) {
    return held.definition == definition;
  };
  {
    absl::MutexLock lock{&_remotes_mutex};
    if (const auto it = absl::c_find_if(_directories, same);
        it != _directories.end()) {
      return it->directory;
    }
  }
  auto directory =
    server.RunningAs<RunningServer>().DirectoryOf(context, server);
  absl::MutexLock lock{&_remotes_mutex};
  const auto it = absl::c_find_if(_directories, same);
  return it == _directories.end()
           ? _directories.emplace_front(definition, std::move(directory))
               .directory
           : it->directory;
}

std::shared_ptr<const InstanceDirectory> Transaction::DirectoryHolding(
  Oid oid) {
  if (!IsSession(oid)) {
    return nullptr;
  }
  absl::MutexLock lock{&_remotes_mutex};
  const auto it = absl::c_find_if(_directories, [&](const HeldDirectory& held) {
    return !!held.directory->Version()->Holding(oid);
  });
  return it == _directories.end() ? nullptr : it->directory;
}

void Transaction::ForEachRemote(absl::FunctionRef<void(RemoteSession&)> each) {
  absl::MutexLock lock{&_remotes_mutex};
  for (auto& remote : _remotes) {
    if (remote.session) {
      each(*remote.session);
    }
  }
}

bool Transaction::AskRemotesAgain() {
  bool again = false;
  ForEachRemote(
    [&](RemoteSession& session) { again = AskRemoteAgain(session) || again; });
  return again;
}

void Transaction::WriteTo(Oid server) {
  if (_written && *_written != server) {
    ThrowWritesTwoPlaces();
  }
  _written = server;
}

void Transaction::EndRemotes(absl::FunctionRef<void(RemoteSession&)> end) {
  const auto next = [&] -> RemotePart* {
    absl::MutexLock lock{&_remotes_mutex};
    RemotePart* open = nullptr;
    for (auto& remote : _remotes) {
      if (remote.session && (!open || remote.server == _written)) {
        open = &remote;
      }
    }
    return open;
  };
  while (auto* remote = next()) {
    end(*remote->session);
    std::unique_ptr<RemoteSession> ended;
    absl::MutexLock lock{&_remotes_mutex};
    ended.swap(remote->session);
  }
}

void Transaction::SyncSequences() const {
  if (_sequences_place != 0) {
    Transactions::Get().GetLog()->Sync(_sequences_place);
  }
}

void Transaction::CommitRemotes(duckdb::ClientContext& context) {
  EndRemotes([&](RemoteSession& session) {
    SyncSequences();
    CommitRemote(context, session);
  });
}

void Transaction::Rollback() noexcept {
  if (std::exchange(_ended, true)) {
    return;
  }
  EndRemotes([](RemoteSession& session) { RollbackRemote(session); });
  const auto lost_to = std::max(_lost_to, _writes.Conflict());
  Release(false);
  Transactions::Get().AwaitPublished(lost_to);
}

void Transaction::Release(bool committed) noexcept {
  auto& transactions = Transactions::Get();
  if (_released_versions) {
    transactions.KeepVersions(_slot);
  }
  for (auto* store : _claims) {
    store->EndClaim(_id);
  }
  if (!committed) {
    _writes.Abort();
    for (auto* counter : _replacing) {
      counter->NotReplaced();
    }
    for (const auto& object : _made) {
      object->running->Dropped();
    }
  }
  _reindexes.clear();
  if (_marked) {
    transactions.Unmark(_id);
  }
  const auto snapshot = _held ? std::min(*_held, Snapshot()) : Snapshot();
  _slot.held.store(kNoSnapshot, std::memory_order_seq_cst);
  _slot.snapshot.store(kNoSnapshot, std::memory_order_seq_cst);
  transactions.Ended(snapshot);
  for (auto& then : _at_end) {
    then(committed);
  }
  _at_end.clear();
}

}  // namespace sdb::catalog
