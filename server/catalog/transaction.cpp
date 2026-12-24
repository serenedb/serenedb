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

#include "catalog/transaction.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iterator>
#include <span>
#include <string>
#include <utility>
#include <variant>

#include "catalog/directory.h"
#include "catalog/running.h"
#include "catalog/session.h"

namespace sdb::catalog {
namespace {

constexpr size_t kStatementBytesMax = 1'024;

VersionPtr Borrowed(const CatalogVersion& version) {
  return {VersionPtr{}, &version};
}

std::shared_ptr<search::Store> StoreOf(const Object& relation) {
  return std::static_pointer_cast<search::Store>(relation.running);
}

std::string StatementOf(duckdb::ClientContext& context) {
  return context.CurrentQueryNumber() == 0
           ? std::string{}
           : context.GetCurrentQuery().substr(0, kStatementBytesMax);
}

[[noreturn]] void ThrowClaimed(const Object& relation,
                               const search::LayoutClaim& claimed) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
    ERR_MSG("could not serialize access due to concurrent update of \"",
            relation.header.name, "\""),
    ERR_DETAIL("Process ", claimed.process,
               " is changing it: ", claimed.statement));
}

}  // namespace

void ThrowWritesTwoPlaces() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("cannot write to two servers in one transaction"),
    ERR_DETAIL("A transaction writes to the databases of this server or to "
               "one foreign server."));
}

Oid OidOf(const Operation& operation) noexcept {
  const auto* put = std::get_if<Put>(&operation);
  return put ? put->object->header.oid : std::get<Drop>(operation).oid;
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
  absl::c_sort(relations);
  relations.erase(std::ranges::unique(relations).begin(), relations.end());
  return relations;
}

void Transaction::Changes::Add(Operations added, VersionPtr after) {
  irs::containers::ReserveMore(operations, added.size());
  absl::c_move(added, std::back_inserter(operations));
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
    _writes{*this} {}

Transaction::~Transaction() { Rollback(); }

void Transaction::BeginStatement(duckdb::ClientContext&) {
  if (!KeepsSnapshot()) {
    Refresh();
  }
  SetView();
}

void Transaction::EndStatement(duckdb::ClientContext& context) {
  _writes.CheckStatement(context);
  _writes.ResetPins(!KeepsSnapshot());
}

void Transaction::Keep(const VersionPtr& version) {
  const auto last = std::span{_kept}.last(std::min<size_t>(_kept.size(), 2));
  if (!absl::c_linear_search(last, version)) {
    _kept.push_back(version);
  }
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
  if (_view.load(std::memory_order_relaxed)) {
    Keep(transactions.CatalogAt(previous, _slot.walks).state);
    if (const auto& objects = _session.Objects()) {
      Keep(objects->chain.At(previous, _slot.walks).state);
    }
  }
  _snapshot.store(transactions.Acquire(_slot.snapshot),
                  std::memory_order_release);
  transactions.Ended(previous);
}

void Transaction::SetView() {
  static const CatalogVersion kNothing;
  const auto snapshot = Snapshot();
  const auto& objects = _session.Objects();
  auto stored =
    _stored.own
      ? _stored.own
      : Borrowed(
          *Transactions::Get().CatalogAt(snapshot, _slot.walks).state);
  auto temporary =
    _temporary.own ? _temporary.own
    : objects ? Borrowed(*objects->chain.At(snapshot, _slot.walks).state)
              : Borrowed(kNothing);
  auto newest = NewestFor(stored);
  if (const auto* view = _view.load(std::memory_order_relaxed);
      view && &view->Stored() == stored.get() &&
      &view->Session() == temporary.get() && &view->Newest() == newest.get()) {
    return;
  }
  _view.store(&_views.emplace_back(std::move(stored), std::move(temporary),
                                   std::move(newest)),
              std::memory_order_release);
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

VersionPtr Transaction::VersionAt(bool session, Tick snapshot) const {
  return session
           ? _session.Objects()->chain.Shared(snapshot, _slot.walks)
           : Transactions::Get().CatalogAt(snapshot, _slot.walks).state;
}

const CatalogVersion& Transaction::NewestVersionOf(Oid oid) const noexcept {
  if (IsSession(oid)) {
    return _committing_temporary ? *_committing_temporary : View().Session();
  }
  return _committing ? *_committing : View().Newest();
}

bool Transaction::HasMade(Oid oid) const noexcept {
  return absl::c_any_of(
    _made, [&](const ObjectPtr& made) { return made->header.oid == oid; });
}

ObjectPtr Transaction::Newest(Oid oid) const {
  return NewestVersionOf(oid).Find(oid);
}

std::vector<ObjectPtr> Transaction::NewestReferring(Oid referenced,
                                                    Kind kind) const {
  std::vector<ObjectPtr> referring;
  const auto& version = NewestVersionOf(referenced);
  version.ForEachReference(referenced, kind, [&](const ReferenceKey& key) {
    if (referring.empty() || referring.back()->header.oid != key.object) {
      referring.push_back(version.Find(key.object));
    }
  });
  return referring;
}

void Transaction::Apply(duckdb::ClientContext& context, Operations operations) {
  Operations stored;
  Operations temporary;
  for (auto& operation : operations) {
    if (const auto* remote = std::get_if<RemoteChange>(&operation)) {
      WriteTo(context, remote->server);
      ChangeRemote(context, View().Find(remote->server), *remote->statement,
                   remote->target);
      continue;
    }
    (IsSession(OidOf(operation)) ? temporary : stored)
      .push_back(std::move(operation));
  }
  if (!stored.empty()) {
    WriteTo(context, 0);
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
    changes.base = VersionAt(&changes == &_temporary, Snapshot());
  }
  const auto before = changes.own ? changes.own : changes.base;
  auto after = before->With(operations);
  if (GiveRunning(context, *before, *after, operations)) {
    after = before->With(operations);
  }
  Relayout(*before, *after, operations);
  changes.Add(std::move(operations), std::move(after));
}

bool Transaction::GiveRunning(duckdb::ClientContext& context,
                              const CatalogVersion& before,
                              const CatalogVersion& after,
                              Operations& operations) {
  bool given = false;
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
      given = true;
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
      _replacing.push_back(std::static_pointer_cast<Counter>(was->running));
      _replacing.back()->Replacing();
    }
  }
  return given;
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
    const auto store = StoreOf(*was);
    if (!is) {
      _writes.Discard(*store);
      continue;
    }
    _writes.Relayout(
      store, search::MakeLayout(after, *is, &*store->CurrentLayout()));
  }
}

void Transaction::Lose(std::string_view name) {
  _lost_to = Transactions::Get().LastPlaced();
  ThrowConcurrentUpdate(name);
}

void Transaction::ClaimLayout(duckdb::ClientContext& context,
                              const Object& relation,
                              const search::LayoutChange& change) {
  const auto oid = relation.header.oid;
  const bool temporary = IsSession(oid);
  auto& transactions = Transactions::Get();
  if (!temporary) {
    transactions.LogOids();
  }
  const auto store = StoreOf(relation);
  if (change.table || !change.indexes.empty() || !change.filled.empty()) {
    store->RequireReadable();
  }
  const auto& changes = temporary ? _temporary : _stored;
  const auto started =
    (changes.base ? changes.base : VersionAt(temporary, Snapshot()))->Find(oid);
  search::LayoutClaim claim{
    .transaction = _id,
    .process = _session.LoggedIn().process,
    .statement = StatementOf(context),
  };
  if (!HasClaim(*store)) {
    _claims.reserve(_claims.size() + 1);
  }
  {
    absl::MutexLock lock{&store->CommitMutex()};
    if (const auto& claimed = store->Claimed();
        claimed.transaction != 0 && claimed.transaction != _id) {
      ThrowClaimed(relation, claimed);
    }
    if (started) {
      const auto installed =
        temporary
          ? _session.Objects()->chain.Latest(_slot.walks)->Find(oid)
          : transactions.Installed()->Find(oid);
      if (!installed || installed->definition != started->definition) {
        Lose(relation.header.name);
      }
    }
    auto layout = store->CurrentLayout();
    if (relation.header.kind == Kind::Table) {
      layout =
        search::WithAdded(layout, View().VersionOf(oid), relation, change);
    }
    store->Claim(std::move(claim), std::move(layout));
  }
  if (!HasClaim(*store)) {
    _claims.push_back(store);
  }
  SDB_PARK_ONCE_ON_FAILURE("pause_after_layout_claim");
  if (temporary) {
    return;
  }
  if (!KeepsSnapshot()) {
    Refresh();
    _keeps_snapshot = true;
    SetView();
  }
  if (const auto& now = View().Find(oid);
      !now || now->definition != relation.definition) {
    Lose(relation.header.name);
  }
}

bool Transaction::HasClaim(const search::Store& store) const noexcept {
  return absl::c_any_of(
    _claims, [&](const auto& claimed) { return claimed.get() == &store; });
}

search::Store::ReindexClaim Transaction::ClaimReindex(
  duckdb::ClientContext& context, const Object& index) {
  const auto oid = index.header.oid;
  const auto store = StoreOf(index);
  store->RequireReadable();
  auto claim = store->ClaimReindex(context);
  if (!KeepsSnapshot()) {
    Refresh();
    SetView();
  }
  if (!View().Find(oid)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
      ERR_MSG("index \"", index.header.name, "\" does not exist"));
  }
  return claim;
}

void Transaction::ClaimPlace(const Object& place) {
  if (!Transactions::Get().Mark(place.header.oid, _id)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_IN_USE),
                    ERR_MSG("database \"", place.header.name,
                            "\" is being dropped by another session"));
  }
  _marked = true;
}

void Transaction::ComputedFrom(const Object& object) {
  _computed_from.push_back(object.header.oid);
}

void Transaction::ReleaseVersions(const search::Store& store) {
  std::vector<Tick> snapshots{Snapshot()};
  if (_held) {
    snapshots.push_back(*_held);
  }
  Transactions::Get().ReleaseVersions(store.GetId(), _slot, snapshots);
  _released_versions = true;
}

void Transaction::Advance(const ObjectPtr& object, ProgressChange change,
                          bool wakes) {
  auto it = absl::c_find_if(_advanced, [&](const Advanced& advanced) {
    return advanced.object->header.oid == object->header.oid;
  });
  if (it == _advanced.end()) {
    it = _advanced.insert(it, Advanced{.object = object});
  }
  it->change.Merge(std::move(change));
  it->wakes = it->wakes || wakes;
}

void Transaction::ForgetPosition(Oid object) {
  for (auto& advanced : _advanced) {
    if (advanced.object->header.oid == object) {
      advanced.change.position.reset();
      advanced.change.assign = false;
    }
  }
}

ProgressValue Transaction::ProgressOf(const Object& object) const {
  auto value = object.RunningAs<Progress>().At(Snapshot());
  for (const auto& advanced : _advanced) {
    if (advanced.object->header.oid == object.header.oid) {
      value = catalog::Apply(value, Decide(value, advanced.change));
    }
  }
  return value;
}

void Transaction::Took(const Object& sequence) {
  const auto is_same = [&](const auto& counter) {
    return counter.get() == sequence.running.get();
  };
  if ((_counters.empty() || !is_same(_counters.back())) &&
      absl::c_none_of(_counters, is_same)) {
    _counters.push_back(std::static_pointer_cast<Counter>(sequence.running));
  }
}

RemoteSession& Transaction::Remote(duckdb::ClientContext& context,
                                   const ObjectPtr& server) {
  absl::MutexLock lock{&_remotes_mutex};
  for (auto& remote : _remotes) {
    if (remote.server->header.oid == server->header.oid) {
      return *remote.session;
    }
  }
  auto session = BeginRemote(context, server, _read_only);
  return *_remotes.emplace_back(server, std::move(session)).session;
}

bool Transaction::AskRemotesAgain(duckdb::ClientContext& context) {
  std::vector<ObjectPtr> servers;
  {
    absl::MutexLock lock{&_remotes_mutex};
    servers.reserve(_remotes.size());
    for (const auto& remote : _remotes) {
      servers.push_back(remote.server);
    }
  }
  bool again = false;
  for (const auto& server : servers) {
    again = AskRemoteAgain(context, server) || again;
  }
  return again;
}

void Transaction::WriteTo(duckdb::ClientContext&, Oid server) {
  if (_written && *_written != server) {
    ThrowWritesTwoPlaces();
  }
  _written = server;
}

void Transaction::CommitRemotes(duckdb::ClientContext& context) {
  std::deque<RemotePart> remotes;
  {
    absl::MutexLock lock{&_remotes_mutex};
    remotes.swap(_remotes);
  }
  absl::c_stable_partition(remotes, [&](const RemotePart& remote) {
    return _written && remote.server->header.oid == *_written;
  });
  absl::Cleanup rollback = [&]() noexcept {
    for (auto& remote : remotes) {
      RollbackRemote(*remote.session);
    }
  };
  while (!remotes.empty()) {
    CommitRemote(context, *remotes.front().session);
    remotes.pop_front();
  }
}

void Transaction::Rollback() noexcept {
  if (std::exchange(_ended, true)) {
    return;
  }
  {
    absl::MutexLock lock{&_remotes_mutex};
    for (auto& remote : _remotes) {
      RollbackRemote(*remote.session);
    }
    _remotes.clear();
  }
  const auto lost_to = std::max(_lost_to, _writes.Conflict());
  Release(/*committed=*/false);
  Transactions::Get().AwaitPublished(lost_to);
}

void Transaction::Release(bool committed) noexcept {
  auto& transactions = Transactions::Get();
  if (_released_versions) {
    transactions.KeepVersions(_slot);
  }
  for (const auto& store : _claims) {
    store->EndClaim(_id);
  }
  if (!committed) {
    _writes.Abort();
    for (const auto& counter : _replacing) {
      counter->NotReplaced();
    }
    for (const auto& object : _made) {
      object->running->Dropped();
    }
  }
  if (_marked) {
    transactions.Unmark(_id);
  }
  const auto snapshot = _held ? std::min(*_held, Snapshot()) : Snapshot();
  _slot.held.store(kNoSnapshot, std::memory_order_seq_cst);
  _slot.snapshot.store(kNoSnapshot, std::memory_order_seq_cst);
  transactions.Ended(snapshot);
}

}  // namespace sdb::catalog
