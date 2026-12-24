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

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/container/btree_map.h>
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <optional>
#include <utility>
#include <variant>

#include "backup/commit_gate.h"
#include "catalog/definition.h"
#include "catalog/directory.h"
#include "catalog/record.h"
#include "catalog/references.h"
#include "catalog/session.h"
#include "catalog/transaction.h"
#include "pg/progress_registry.h"
#include "search/version_chain.tpp"

namespace sdb::catalog {
namespace {

using ConstraintType = Constraint::Type;

class [[nodiscard]] MutexSet final {
 public:
  MutexSet() = default;
  ~MutexSet() ABSL_NO_THREAD_SAFETY_ANALYSIS {
    while (!_held.empty()) {
      _held.back()->Unlock();
      _held.pop_back();
    }
  }
  MutexSet(const MutexSet&) = delete;
  MutexSet& operator=(const MutexSet&) = delete;

  void Lock(absl::Mutex& mutex) ABSL_NO_THREAD_SAFETY_ANALYSIS {
    irs::containers::ReserveMore(_held, 1);
    mutex.Lock();
    _held.push_back(&mutex);
  }

 private:
  absl::InlinedVector<absl::Mutex*, 4> _held;
};

using Oids = irs::containers::FlatHashSet<Oid>;
using ColumnTypes =
  irs::containers::FlatHashMap<Oid, const duckdb::LogicalType*>;

template<typename Each>
void ForEachForeign(const Object* table, Each&& each) {
  const auto* definition = table ? table->If<TableDefinition>() : nullptr;
  if (!definition) {
    return;
  }
  for (const auto& constraint : definition->constraints) {
    if (constraint.type == ConstraintType::Foreign) {
      each(constraint);
    }
  }
}

bool HasConstraint(const Object* table, Oid constraint) {
  const auto* definition = table ? table->If<TableDefinition>() : nullptr;
  return definition &&
         absl::c_any_of(definition->constraints, [&](const Constraint& own) {
           return own.oid == constraint;
         });
}

ColumnTypes ColumnTypesOf(const Object& relation) {
  ColumnTypes types;
  const auto add = [&](const auto& columns) {
    types.reserve(columns.size());
    for (const auto& column : columns) {
      types.try_emplace(column.oid, &column.type);
    }
  };
  if (const auto* table = relation.If<TableDefinition>()) {
    add(table->columns);
  } else if (const auto* view = relation.If<ViewDefinition>()) {
    add(view->columns);
  }
  return types;
}

Oids ChangedColumns(const Object& before, const Object& after) {
  Oids changed;
  const auto now = ColumnTypesOf(after);
  for (const auto& [column, type] : ColumnTypesOf(before)) {
    if (const auto it = now.find(column);
        it == now.end() || *it->second != *type) {
      changed.insert(column);
    }
  }
  return changed;
}

bool SameSignature(const FunctionDefinition& a, const FunctionDefinition& b) {
  return a.type == b.type && a.returns_set == b.returns_set &&
         absl::c_equal(a.parameters, b.parameters,
                       [](const Parameter& left, const Parameter& right) {
                         return left.name == right.name &&
                                left.mode == right.mode &&
                                left.type == right.type &&
                                !left.default_value == !right.default_value;
                       }) &&
         absl::c_equal(a.result, b.result,
                       [](const ResultColumn& left, const ResultColumn& right) {
                         return left.name == right.name &&
                                left.type == right.type;
                       });
}

std::vector<ReferenceKey> ReferencesTo(const CatalogVersion& version, Oid oid) {
  std::vector<ReferenceKey> references;
  version.ForEachReference(
    oid, [&](const ReferenceKey& key) { references.push_back(key); });
  return references;
}

bool HasUnseen(const CatalogVersion& own, const CatalogVersion& after,
               Oid oid) {
  return !absl::c_includes(ReferencesTo(own, oid), ReferencesTo(after, oid));
}

bool LeadsToItself(const CatalogVersion& version, const Object& from) {
  Oids seen;
  std::vector<const Object*> pending{&from};
  while (!pending.empty()) {
    const auto& object = *pending.back();
    pending.pop_back();
    for (const auto& use : UsesOf(object)) {
      const auto& used = version.Holding(use.referenced);
      if (!used || (used->header.kind != Kind::View &&
                    used->header.kind != Kind::Function)) {
        continue;
      }
      if (used->header.oid == from.header.oid) {
        return true;
      }
      if (seen.insert(used->header.oid).second) {
        pending.push_back(&*used);
      }
    }
  }
  return false;
}

void Wake(const Object& object, void (Running::*call)()) noexcept {
  try {
    (*object.running.*call)();
  } catch (const std::exception& e) {
    SDB_WARN(GENERAL, "\"", object.header.name, "\" (oid ", object.header.oid,
             ") was changed, but its work could not go on: ",
             duckdb::ErrorData{e}.RawMessage());
  }
}

}  // namespace

class Transaction::Commitment final {
 public:
  Commitment(Transaction& transaction, duckdb::ClientContext& context)
    : _transaction{transaction},
      _context{context},
      _stored{transaction._stored},
      _temporary{transaction._temporary} {}

  void Run();

 private:
  struct Counted {
    Counter* counter = nullptr;
    CounterValue value;
  };
  struct Moved {
    Progress* progress = nullptr;
    ProgressValue value;
  };

  bool ChangesObjects() const noexcept { return !_stored.operations.empty(); }
  bool ChangesTemporary() const noexcept {
    return !_temporary.operations.empty();
  }
  search::VersionChain<CatalogVersion>& Chain() const noexcept {
    return _transaction._session.Objects()->chain;
  }

  bool Attempt();
  void Merge(const Changes& changes, VersionPtr now, VersionPtr& installed,
             VersionPtr& committing);
  void MergeStored();
  void MergeTemporary();
  void Encode();
  search::Stores Tables() const;
  search::NextLayouts Layouts() const;
  void RequireAlone();
  void CheckCounters() const;
  void CheckObjects(const Changes& changes, const CatalogVersion& installed,
                    const CatalogVersion& after) const;
  void CheckUses(const Changes& changes, const CatalogVersion& after,
                 const Object& object) const;
  void CheckUnseen(const Changes& changes, const CatalogVersion& after,
                   Oid oid) const;
  void CheckPlacement(const CatalogVersion& after, const Object& object) const;
  [[noreturn]] void Lose(const Object& object) const {
    _transaction.Lose(object.header.name);
  }
  std::vector<Counted> NewCounters() const;
  std::optional<RecordBuffer> MakeRecord(
    std::span<const Counted> counters, std::span<const ProgressState> progress);
  void Finish(const Transactions::Placed& placed,
              std::optional<RecordBuffer>& record);
  void WakeRunning(const Changes& changes, const CatalogVersion& before,
                   const CatalogVersion& after) const noexcept;

  Transaction& _transaction;
  duckdb::ClientContext& _context;
  Changes& _stored;
  Changes& _temporary;
  bool _remotes_done = false;
  bool _wrote_rows = false;
  VersionPtr _installed;
  VersionPtr _installed_temporary;
  const CatalogVersion* _encoded = nullptr;
  std::vector<const Object*> _objects;
  std::vector<Oid> _drops;
  std::optional<RecordWriter> _writer;
};

void Transaction::Commit(duckdb::ClientContext& context) {
  SDB_ASSERT(!_ended);
  absl::Cleanup lost = [this] {
    _lost_to = Transactions::Get().LastPlaced();
    Rollback();
  };
  if (_writes.HasChanges() || !_stored.operations.empty() ||
      !_temporary.operations.empty() || !_advanced.empty()) {
    Commitment{*this, context}.Run();
  } else {
    SyncSequences();
    CommitRemotes(context);
  }
  std::move(lost).Cancel();
  _ended = true;
  Release(true);
}

void Transaction::Commitment::Run() {
  const auto pass = backup::CommitGate().Enter(_context);
  SDB_PARK_ONCE_ON_FAILURE("pause_commit_in_gate");
  SDB_IF_FAILURE("crash_before_commit") { SDB_IMMEDIATE_ABORT(); }
  while (!Attempt()) {
    _context.InterruptCheck();
  }
}

void Transaction::Commitment::Merge(const Changes& changes, VersionPtr now,
                                    VersionPtr& installed,
                                    VersionPtr& committing) {
  if (now == installed) {
    return;
  }
  auto merged = changes.operations.empty()
                  ? now
                  : now->With(changes.operations, *changes.base);
  if (installed) {
    irs::containers::ReserveMore(_transaction._kept, 2);
    _transaction._kept.push_back(std::move(installed));
    _transaction._kept.push_back(std::move(committing));
  }
  installed = std::move(now);
  committing = std::move(merged);
}

void Transaction::Commitment::MergeStored() {
  Merge(_stored,
        Transactions::Get().Installed(_transaction.Snapshot(),
                                      _transaction._slot.walks),
        _installed, _transaction._committing);
}

void Transaction::Commitment::MergeTemporary() {
  if (ChangesTemporary()) {
    Merge(_temporary,
          Chain().Latest(_transaction.Snapshot(), _transaction._slot.walks),
          _installed_temporary, _transaction._committing_temporary);
  }
}

void Transaction::Commitment::Encode() {
  const auto* committing = _transaction._committing.get();
  if (!ChangesObjects() || committing == _encoded ||
      !Transactions::Get().GetLog()) {
    return;
  }
  _encoded = committing;
  absl::btree_map<Oid, const Object*> last;
  for (const auto& operation : _stored.operations) {
    const auto oid = OidOf(operation);
    last.try_emplace(oid, committing->Find(oid).get());
  }
  std::vector<const Object*> objects;
  std::vector<Oid> drops;
  for (const auto& [oid, object] : last) {
    if (object) {
      objects.push_back(object);
    } else if (_installed->Find(oid)) {
      drops.push_back(oid);
    }
  }
  if (_writer && objects == _objects && drops == _drops) {
    return;
  }
  _objects = std::move(objects);
  _drops = std::move(drops);
  _writer.emplace();
  _writer->Objects(_objects, _drops);
  _writer->Oids(Transactions::Get().PeekOid());
}

search::Stores Transaction::Commitment::Tables() const {
  search::Stores stores{_transaction._claims.begin(),
                        _transaction._claims.end()};
  _transaction._writes.AddLocked(stores);
  const auto add_changed = [&](const Changes& changes,
                               const CatalogVersion& installed,
                               const CatalogVersion& after) {
    const auto add = [&](Oid oid) {
      const auto& was = installed.Find(oid);
      const auto& relation = was ? was : after.Find(oid);
      if (relation && relation->running) {
        stores.push_back(&relation->RunningAs<search::Store>());
      }
    };
    for (const auto oid :
         ChangedRelations(installed, after, changes.operations)) {
      const auto* was = installed.Find(oid).get();
      const auto* is = after.Find(oid).get();
      add(oid);
      ForEachForeign(was, [&](const Constraint& key) {
        if (!HasConstraint(is, key.oid)) {
          add(key.referenced_table);
        }
      });
      ForEachForeign(is, [&](const Constraint& key) {
        if (!HasConstraint(was, key.oid)) {
          add(key.referenced_table);
        }
      });
    }
  };
  if (ChangesObjects()) {
    add_changed(_stored, *_installed, *_transaction._committing);
  }
  if (ChangesTemporary()) {
    add_changed(_temporary, *_installed_temporary,
                *_transaction._committing_temporary);
  }
  absl::c_sort(stores, [](const search::Store* a, const search::Store* b) {
    return a->GetId() < b->GetId();
  });
  stores.erase(std::ranges::unique(stores).begin(), stores.end());
  return stores;
}

search::NextLayouts Transaction::Commitment::Layouts() const {
  search::NextLayouts layouts;
  const auto add = [&](const Changes& changes, const CatalogVersion& installed,
                       const CatalogVersion& after) {
    for (const auto oid :
         ChangedRelations(installed, after, changes.operations)) {
      const auto& relation = after.Find(oid);
      if (!relation) {
        continue;
      }
      auto& store = relation->RunningAs<search::Store>();
      const auto& current = *store.LockedLayout();
      auto next = search::MakeLayout(after, *relation, &current);
      if (!_transaction.HasClaim(store)) {
        next = search::WithAddedOf(std::move(next), current);
      }
      layouts.try_emplace(oid, &store, std::move(next));
    }
  };
  if (ChangesObjects()) {
    add(_stored, *_installed, *_transaction._committing);
  }
  if (ChangesTemporary()) {
    add(_temporary, *_installed_temporary, *_transaction._committing_temporary);
  }
  return layouts;
}

void Transaction::Commitment::RequireAlone() {
  auto& writes = _transaction._writes;
  for (const auto& made : _transaction._made) {
    const auto* sequence = made->If<SequenceDefinition>();
    if (!sequence || sequence->table == 0) {
      continue;
    }
    const auto* table = _transaction.Newest(sequence->table);
    if (table && writes.Truncates(table->RunningAs<search::Store>())) {
      writes.RequireAlone(table->RunningAs<search::Store>());
    }
  }
}

void Transaction::Commitment::CheckCounters() const {
  if (!_transaction._writes.HasChanges()) {
    return;
  }
  for (const auto* counter : _transaction._counters) {
    const auto own = absl::c_count(_transaction._replacing, counter);
    if (counter->Replacements() != static_cast<uint32_t>(own)) {
      _transaction.Lose({});
    }
  }
}

void Transaction::Commitment::CheckUses(const Changes& changes,
                                        const CatalogVersion& after,
                                        const Object& object) const {
  Oids compared;
  irs::containers::FlatHashMap<Oid, const Object*> relation_of_changed;
  const auto fits = [&](const Object& seen, const Object& now) {
    if (seen.header.kind != now.header.kind) {
      return false;
    }
    switch (now.header.kind) {
      case Kind::Type:
        return false;
      case Kind::Function:
        return SameSignature(seen.As<FunctionDefinition>(),
                             now.As<FunctionDefinition>());
      case Kind::Table:
      case Kind::View:
        if (compared.insert(now.header.oid).second) {
          for (const auto column : ChangedColumns(seen, now)) {
            relation_of_changed.emplace(column, &seen);
          }
        }
        return true;
      default:
        return true;
    }
  };
  const auto uses = UsesOf(object);
  for (const auto& use : uses) {
    if (IsSession(use.referenced) != IsSession(object.header.oid)) {
      continue;
    }
    const auto& seen = changes.own->Holding(use.referenced);
    const auto& now = after.Holding(use.referenced);
    if (!seen && !now) {
      continue;
    }
    if (!now ||
        (seen && seen->definition != now->definition && !fits(*seen, *now))) {
      Lose(seen ? *seen : object);
    }
  }
  for (const auto& use : uses) {
    if (const auto it = relation_of_changed.find(use.referenced);
        it != relation_of_changed.end()) {
      Lose(*it->second);
    }
  }
}

void Transaction::Commitment::CheckUnseen(const Changes& changes,
                                          const CatalogVersion& after,
                                          Oid oid) const {
  if (HasUnseen(*changes.own, after, oid)) {
    const auto& object = changes.base->Holding(oid);
    _transaction.Lose(object ? std::string_view{object->header.name}
                             : std::string_view{});
  }
}

void Transaction::Commitment::CheckPlacement(const CatalogVersion& after,
                                             const Object& object) const {
  const auto check = [&](const Object& sequence, const Object& table) {
    if (sequence.header.parent != table.header.parent) {
      Lose(table);
    }
  };
  if (const auto* sequence = object.If<SequenceDefinition>()) {
    if (sequence->table != 0) {
      check(object, *after.Find(sequence->table));
    }
  } else if (object.header.kind == Kind::Table) {
    after.ForEachReference(
      object.header.oid, Kind::Sequence, [&](const ReferenceKey& key) {
        const auto& owned = *after.Find(key.object);
        if (owned.As<SequenceDefinition>().table == object.header.oid) {
          check(owned, object);
        }
      });
  } else if (const auto* membership = object.If<MembershipDefinition>()) {
    const auto* role = after.Roles().Find(membership->role);
    if (role && role->BelongsTo(membership->member)) {
      Lose(object);
    }
  } else if (object.header.kind == Kind::View ||
             object.header.kind == Kind::Function) {
    if (LeadsToItself(after, object)) {
      Lose(object);
    }
  }
}

void Transaction::Commitment::CheckObjects(const Changes& changes,
                                           const CatalogVersion& installed,
                                           const CatalogVersion& after) const {
  if (installed.Number() == changes.base->Number()) {
    return;
  }
  for (const auto oid : _transaction._computed_from) {
    if (IsSession(oid)) {
      continue;
    }
    const auto& was = changes.base->Find(oid);
    const auto& now = installed.Find(oid);
    if (was && &changes == &_stored &&
        (!now || now->definition != was->definition)) {
      Lose(*was);
    }
  }
  for (const auto& operation : changes.operations) {
    const auto oid = OidOf(operation);
    const auto& was = changes.base->Find(oid);
    const auto& own = changes.own->Find(oid);
    if (!own) {
      CheckUnseen(changes, after, oid);
      continue;
    }
    const auto& object = *after.Find(oid);
    CheckUses(changes, after, object);
    CheckPlacement(after, object);
    if (!was || was->definition == own->definition) {
      continue;
    }
    if (own->header.kind == Kind::Function || own->header.kind == Kind::Type) {
      CheckUnseen(changes, after, oid);
      continue;
    }
    for (const auto part : PartsOf(*was)) {
      if (changes.own->ObjectOfPart(part) == 0) {
        CheckUnseen(changes, after, part);
      }
    }
    for (const auto column : ChangedColumns(*was, *own)) {
      CheckUnseen(changes, after, column);
    }
  }
}

std::vector<Transaction::Commitment::Counted>
Transaction::Commitment::NewCounters() const {
  std::vector<Counted> counters;
  for (const auto& made : _transaction._made) {
    if (made->header.kind != Kind::Sequence) {
      continue;
    }
    const auto* now = _transaction.Newest(made->header.oid);
    if (now && now->running == made->running) {
      auto& counter = made->RunningAs<Counter>();
      counters.emplace_back(&counter, counter.Value());
    }
  }
  return counters;
}

std::optional<RecordBuffer> Transaction::Commitment::MakeRecord(
  std::span<const Counted> counters, std::span<const ProgressState> progress) {
  const auto sections = _transaction._writes.TakeLog();
  if (!Transactions::Get().GetLog()) {
    return std::nullopt;
  }
  std::vector<CounterState> states;
  for (const auto& [counter, value] : counters) {
    if (!IsSession(counter->GetOid())) {
      states.emplace_back(counter->GetOid(), value);
    }
  }
  if (!_writer && progress.empty() && sections.empty()) {
    return std::nullopt;
  }
  if (!_writer) {
    _writer.emplace();
  }
  _writer->Counters(states);
  _writer->Progress(progress);
  _writer->Rows(sections.size(), [&](size_t i) {
    return RelationRows{.relation = sections[i].relation,
                        .delta = &sections[i].delta};
  });
  auto record = std::move(*_writer).Finish();
  _writer.reset();
  return record;
}

bool Transaction::Commitment::Attempt() {
  auto& writes = _transaction._writes;
  auto& transactions = Transactions::Get();
  MergeStored();
  MergeTemporary();
  writes.PrepareCommit(_context);
  Encode();
  if (!std::exchange(_remotes_done, true)) {
    _transaction.CommitRemotes(_context);
  }

  Transactions::Placed placed;
  std::optional<RecordBuffer> record;
  const auto tables = Tables();
  {
    MutexSet locks;
    for (const auto* store : tables) {
      locks.Lock(store->CommitMutex());
    }
    MergeStored();
    MergeTemporary();
    if (Tables() != tables) {
      return false;
    }
    const auto layouts = Layouts();
    RequireAlone();
    if (!writes.Validate(_context, layouts)) {
      return false;
    }
    CheckCounters();

    if (ChangesTemporary()) {
      locks.Lock(_transaction._session.Objects()->commit_mutex);
      MergeTemporary();
      CheckObjects(_temporary, *_installed_temporary,
                   *_transaction._committing_temporary);
    }
    if (ChangesObjects()) {
      locks.Lock(transactions.ObjectsMutex());
      MergeStored();
      CheckObjects(_stored, *_installed, *_transaction._committing);
      Encode();
    }

    std::vector<Moved> moved;
    std::vector<ProgressState> progress;
    absl::c_sort(_transaction._advanced,
                 [](const Advanced& a, const Advanced& b) {
                   return a.object->header.oid < b.object->header.oid;
                 });
    for (const auto& advanced : _transaction._advanced) {
      const auto* now = _transaction.Newest(advanced.object->header.oid);
      if (!now) {
        continue;
      }
      auto& running = now->RunningAs<Progress>();
      locks.Lock(running.Mutex());
      running.Mutex().AssertHeld();
      const auto& head = running.Head();
      auto change = Decide(head, advanced.change);
      moved.emplace_back(&running, catalog::Apply(head, change));
      progress.emplace_back(now->header.oid, std::move(change));
    }

    const auto counters = NewCounters();
    record = MakeRecord(counters, progress);
    if (record) {
      SDB_IF_FAILURE("crash_before_catalog_commit") { SDB_IMMEDIATE_ABORT(); }
      SDB_IF_FAILURE("catalog_append_fails") {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_IO_ERROR),
          ERR_MSG("catalog WAL: could not append the transaction"));
      }
    }
    placed = transactions.Place(record);
    PastPlace(placed.commit, [&] {
      for (const auto& [_, next] : layouts) {
        next.store->SetLayout(next.layout);
      }
      writes.Apply(_context, placed.commit);
      for (const auto& [_, next] : layouts) {
        next.store->PublishLayout(placed.commit);
      }
      for (auto* store : tables) {
        _wrote_rows = _wrote_rows || writes.WritesRows(*store);
        if (!_transaction.Newest(store->GetId())) {
          store->Dropped();
        }
        store->ClaimInstalled(_transaction._id);
      }
      for (const auto oid : _drops) {
        if (const auto& dropped = _installed->Find(oid);
            dropped->header.kind == Kind::Tablespace) {
          dropped->RunningAs<Location>().AwaitRelease();
        }
      }
      if (ChangesObjects()) {
        transactions.ObjectsMutex().AssertHeld();
        transactions.Install(_transaction._committing, placed.commit);
      }
      if (ChangesTemporary()) {
        Chain().Publish(_transaction._committing_temporary, placed.commit);
      }
      for (const auto& [counter, _] : counters) {
        counter->Commit(placed.end);
      }
      for (auto& [running, value] : moved) {
        running->Mutex().AssertHeld();
        running->Install(placed.commit, std::move(value));
      }
    });
  }
  PastPlace(placed.commit, [&] { Finish(placed, record); });
  return true;
}

void Transaction::Commitment::Finish(const Transactions::Placed& placed,
                                     std::optional<RecordBuffer>& record) {
  auto& writes = _transaction._writes;
  auto& transactions = Transactions::Get();
  transactions.Write(placed, record);
  if (_wrote_rows) {
    SDB_PARK_ONCE_ON_FAILURE("pause_search_commit_before_irs");
  }
  if (!_transaction._advanced.empty()) {
    SDB_PARK_ONCE_ON_FAILURE("pause_lsn_commit_before_publish");
  }
  SDB_PARK_ONCE_ON_FAILURE("pause_commit_before_publish");
  if (ChangesTemporary()) {
    transactions.GarbageQueued();
  }
  transactions.Publish(placed.commit, ChangesObjects(), true);
  writes.Finish();
  SDB_PARK_ONCE_ON_FAILURE("pause_commit_before_on_commit");
  if (ChangesObjects()) {
    WakeRunning(_stored, *_installed, *_transaction._committing);
  }
  if (ChangesTemporary()) {
    WakeRunning(_temporary, *_installed_temporary,
                *_transaction._committing_temporary);
  }
  for (const auto& advanced : _transaction._advanced) {
    if (advanced.wakes) {
      Wake(*advanced.object, &Running::Changed);
    }
  }
  SDB_IF_FAILURE("crash_after_commit") { SDB_IMMEDIATE_ABORT(); }
}

void Transaction::Commitment::WakeRunning(
  const Changes& changes, const CatalogVersion& before,
  const CatalogVersion& after) const noexcept {
  for (const auto& made : _transaction._made) {
    const auto oid = made->header.oid;
    if (IsSession(oid) != (&changes == &_temporary)) {
      continue;
    }
    if (const auto& now = after.Find(oid);
        now && now->running == made->running) {
      Wake(*made, &Running::Start);
    } else {
      made->running->Dropped();
    }
  }
  Oids seen;
  for (const auto& operation : changes.operations) {
    const auto oid = OidOf(operation);
    const auto& was = before.Find(oid);
    if (!was || !seen.insert(oid).second) {
      continue;
    }
    const auto& now = after.Find(oid);
    if (was->running && (!now || now->running != was->running)) {
      was->running->Dropped();
    } else if (was->running) {
      Wake(*now, &Running::Changed);
    }
    if (was->header.kind == Kind::Role) {
      after.ForEachReference(oid, Kind::Subscription,
                             [&](const ReferenceKey& key) {
                               Wake(*after.Find(key.object), &Running::Changed);
                             });
    } else if (!now && was->header.kind == Kind::Database) {
      sdb::pg::ProgressRegistry::Instance().ForgetDatabase(oid);
    }
  }
}

}  // namespace sdb::catalog
