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

#include <algorithm>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iterator>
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
#include "connector/table_columns.h"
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
    _held.reserve(_held.size() + 1);
    mutex.Lock();
    _held.push_back(&mutex);
  }

 private:
  std::vector<absl::Mutex*> _held;
};

std::shared_ptr<search::Store> StoreOf(const Object& relation) {
  return std::static_pointer_cast<search::Store>(relation.running);
}

const ObjectPtr& Holding(const CatalogVersion& version, Oid oid) noexcept {
  const auto& object = version.Find(oid);
  return object ? object : version.Find(version.ObjectOfPart(oid));
}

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

const duckdb::LogicalType* TypeOfColumn(const Object& relation, Oid column) {
  if (const auto* table = relation.If<TableDefinition>()) {
    const auto* own = connector::ColumnOf(*table, column);
    return own ? &own->type : nullptr;
  }
  if (const auto* view = relation.If<ViewDefinition>()) {
    const auto own =
      absl::c_find_if(view->columns, [&](const ViewColumn& candidate) {
        return candidate.oid == column;
      });
    return own == view->columns.end() ? nullptr : &own->type;
  }
  return nullptr;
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

bool StillFits(const Object& seen, const Object& now, Oid used) {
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
    case Kind::View: {
      const auto* before = TypeOfColumn(seen, used);
      const auto* after = TypeOfColumn(now, used);
      return before && after ? *before == *after : !before == !after;
    }
    default:
      return true;
  }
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
  irs::containers::FlatHashSet<Oid> seen;
  std::vector<const Object*> pending{&from};
  while (!pending.empty()) {
    const auto& object = *pending.back();
    pending.pop_back();
    for (const auto& use : UsesOf(object)) {
      const auto& used = Holding(version, use.referenced);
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
    std::shared_ptr<Counter> counter;
    CounterValue value;
  };
  struct Moved {
    std::shared_ptr<Progress> progress;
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
  void MergeStored();
  void MergeTemporary();
  void Encode();
  search::StoresByOid Tables() const;
  search::LayoutsByOid Layouts() const;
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
  void Finish(Transactions::Placed placed, std::optional<RecordBuffer> record);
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
  std::vector<ObjectPtr> _objects;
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
    CommitRemotes(context);
  }
  std::move(lost).Cancel();
  _ended = true;
  Release(/*committed=*/true);
}

void Transaction::Commitment::Run() {
  const auto pass = backup::CommitGate().Enter(_context);
  SDB_PARK_ONCE_ON_FAILURE("pause_commit_in_gate");
  SDB_IF_FAILURE("crash_before_commit") { SDB_IMMEDIATE_ABORT(); }
  while (!Attempt()) {
    _context.InterruptCheck();
  }
}

void Transaction::Commitment::MergeStored() {
  auto installed = Transactions::Get().Installed();
  if (installed == _installed) {
    return;
  }
  _transaction._committing =
    ChangesObjects() ? installed->With(_stored.operations, *_stored.base)
                     : installed;
  _installed = std::move(installed);
}

void Transaction::Commitment::MergeTemporary() {
  if (!ChangesTemporary()) {
    return;
  }
  auto installed = Chain().Latest(_transaction._slot.walks);
  if (installed == _installed_temporary) {
    return;
  }
  _transaction._committing_temporary =
    installed->With(_temporary.operations, *_temporary.base);
  _installed_temporary = std::move(installed);
}

void Transaction::Commitment::Encode() {
  if (!ChangesObjects() || !Transactions::Get().GetLog()) {
    return;
  }
  absl::btree_map<Oid, ObjectPtr> last;
  for (const auto& operation : _stored.operations) {
    const auto oid = OidOf(operation);
    last.try_emplace(oid, _transaction._committing->Find(oid));
  }
  std::vector<ObjectPtr> objects;
  std::vector<Oid> drops;
  for (auto& [oid, object] : last) {
    if (object) {
      objects.push_back(std::move(object));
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

search::StoresByOid Transaction::Commitment::Tables() const {
  search::StoresByOid stores;
  _transaction._writes.AddLocked(stores);
  for (const auto& store : _transaction._claims) {
    stores.try_emplace(store->GetId(), store);
  }
  const auto add_changed = [&](const Changes& changes,
                               const VersionPtr& installed,
                               const VersionPtr& after) {
    const auto add = [&](Oid oid) {
      const auto& relation =
        installed->Find(oid) ? installed->Find(oid) : after->Find(oid);
      if (relation && relation->running) {
        stores.try_emplace(oid, StoreOf(*relation));
      }
    };
    for (const auto oid :
         ChangedRelations(*installed, *after, changes.operations)) {
      const auto* was = installed->Find(oid).get();
      const auto* is = after->Find(oid).get();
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
    add_changed(_stored, _installed, _transaction._committing);
  }
  if (ChangesTemporary()) {
    add_changed(_temporary, _installed_temporary,
                _transaction._committing_temporary);
  }
  return stores;
}

search::LayoutsByOid Transaction::Commitment::Layouts() const {
  search::LayoutsByOid layouts;
  const auto add = [&](const Changes& changes, const VersionPtr& installed,
                       const VersionPtr& after) {
    for (const auto oid :
         ChangedRelations(*installed, *after, changes.operations)) {
      const auto& relation = after->Find(oid);
      if (!relation) {
        continue;
      }
      const auto& store = relation->RunningAs<search::Store>();
      const auto current = store.CurrentLayout();
      auto next = search::MakeLayout(*after, *relation, &*current);
      if (!_transaction.HasClaim(store)) {
        next = search::WithAddedOf(std::move(next), *current);
      }
      layouts.emplace(oid, std::move(next));
    }
  };
  if (ChangesObjects()) {
    add(_stored, _installed, _transaction._committing);
  }
  if (ChangesTemporary()) {
    add(_temporary, _installed_temporary, _transaction._committing_temporary);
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
    const auto table = _transaction.Newest(sequence->table);
    if (table && writes.Truncates(table->RunningAs<search::Store>())) {
      writes.RequireAlone(table->RunningAs<search::Store>());
    }
  }
}

void Transaction::Commitment::CheckCounters() const {
  if (!_transaction._writes.HasChanges()) {
    return;
  }
  for (const auto& counter : _transaction._counters) {
    const auto own = absl::c_count(_transaction._replacing, counter);
    if (counter->Replacements() != static_cast<uint32_t>(own)) {
      _transaction.Lose({});
    }
  }
}

void Transaction::Commitment::CheckUses(const Changes& changes,
                                        const CatalogVersion& after,
                                        const Object& object) const {
  for (const auto& use : UsesOf(object)) {
    if (IsSession(use.referenced) != IsSession(object.header.oid)) {
      continue;
    }
    const auto& seen = Holding(*changes.own, use.referenced);
    const auto& now = Holding(after, use.referenced);
    if (!now || (seen && seen->definition != now->definition &&
                 !StillFits(*seen, *now, use.referenced))) {
      Lose(seen ? *seen : object);
    }
  }
}

void Transaction::Commitment::CheckUnseen(const Changes& changes,
                                          const CatalogVersion& after,
                                          Oid oid) const {
  if (HasUnseen(*changes.own, after, oid)) {
    const auto& object = Holding(*changes.base, oid);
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
    const auto check_column = [&](Oid column, const duckdb::LogicalType& type) {
      const auto* now = TypeOfColumn(*own, column);
      if (!now || *now != type) {
        CheckUnseen(changes, after, column);
      }
    };
    if (const auto* table = was->If<TableDefinition>()) {
      for (const auto& column : table->columns) {
        check_column(column.oid, column.type);
      }
    } else if (const auto* view = was->If<ViewDefinition>()) {
      for (const auto& column : view->columns) {
        check_column(column.oid, column.type);
      }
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
    const auto now = _transaction.Newest(made->header.oid);
    if (now && now->running == made->running) {
      auto counter = std::static_pointer_cast<Counter>(made->running);
      const auto value = counter->Value();
      counters.emplace_back(std::move(counter), value);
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
  std::vector<RelationRows> rows;
  rows.reserve(sections.size());
  for (const auto& section : sections) {
    rows.emplace_back(section.relation, &section.delta);
  }
  if (!_writer && progress.empty() && rows.empty()) {
    return std::nullopt;
  }
  if (!_writer) {
    _writer.emplace();
  }
  _writer->Counters(states);
  _writer->Progress(progress);
  _writer->Rows(rows);
  auto record = std::move(*_writer).Finish();
  _writer.reset();
  return record;
}

bool Transaction::Commitment::Attempt() {
  auto& writes = _transaction._writes;
  auto& transactions = Transactions::Get();
  MergeStored();
  MergeTemporary();
  writes.Prepare(_context);
  Encode();
  if (!std::exchange(_remotes_done, true)) {
    _transaction.CommitRemotes(_context);
  }

  Transactions::Placed placed;
  std::optional<RecordBuffer> record;
  const auto tables = Tables();
  {
    MutexSet locks;
    for (const auto& [_, store] : tables) {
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
      const auto now = _transaction.Newest(advanced.object->header.oid);
      if (!now) {
        continue;
      }
      auto running = std::static_pointer_cast<Progress>(now->running);
      locks.Lock(running->Mutex());
      running->Mutex().AssertHeld();
      const auto& head = running->Head();
      auto change = Decide(head, advanced.change);
      moved.emplace_back(running, catalog::Apply(head, change));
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
      for (const auto& [oid, layout] : layouts) {
        tables.at(oid)->SetLayout(layout);
      }
      writes.Apply(_context, placed.commit);
      for (const auto& [oid, _] : layouts) {
        if (const auto& store = tables.at(oid); !writes.WritesRows(*store)) {
          store->PublishLayout(placed.commit);
        }
      }
      for (const auto& [oid, store] : tables) {
        _wrote_rows = _wrote_rows || writes.WritesRows(*store);
        if (!_transaction.Newest(oid)) {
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
  Finish(std::move(placed), std::move(record));
  return true;
}

void Transaction::Commitment::Finish(Transactions::Placed placed,
                                     std::optional<RecordBuffer> record) {
  auto& writes = _transaction._writes;
  auto& transactions = Transactions::Get();
  PastPlace(placed.commit, [&] { transactions.Write(placed, record); });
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
  transactions.Publish(placed.commit, ChangesObjects(), /*wait=*/true);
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
  irs::containers::FlatHashSet<Oid> seen;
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
    if (!now && was->header.kind == Kind::Database) {
      sdb::pg::ProgressRegistry::Instance().ForgetDatabase(oid);
    }
  }
}

}  // namespace sdb::catalog
