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

#include "catalog/entry_set.h"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <iresearch/catalog/catalog_entry/index_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/role_entry.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/view_catalog_entry.hpp>
#include <iresearch/catalog/catalog_versions.hpp>
#include <iresearch/catalog/permissions.hpp>
#include <iresearch/catalog/schema_info.hpp>
#include <iresearch/catalog/standard_entry.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <ranges>
#include <vector>

#include "catalog/base_catalog.h"
#include "catalog/catalog.h"
#include "catalog/cluster.h"
#include "catalog/entry/search_table.h"
#include "catalog/transaction.h"
#include "pg/connection_context.h"

namespace sdb::catalog {
namespace {

const duckdb::CatalogEntry* SkipOthersPending(duckdb::CatalogEntry* head,
                                              duckdb::transaction_t own) {
  while (head && head->timestamp >= duckdb::TRANSACTION_ID_START &&
         head->timestamp != own) {
    head = head->HasChild() ? &head->Child() : nullptr;
  }
  return head;
}

void ThrowIfDeleted(const duckdb::CatalogEntry* head,
                    const duckdb::Identifier& name) {
  if (!head || head->deleted) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
      ERR_MSG("Failed to commit: Could not commit creation of dependency, "
              "subject \"",
              name.GetIdentifierName(), "\" has been deleted"));
  }
}

bool Dropped(duckdb::AttachedDatabase& database) {
  auto& catalog = database.GetCatalog();
  return IsSereneDB(catalog) && catalog.Cast<SereneDBCatalog>().IsDropped();
}

duckdb::CatalogEntry* Visible(const duckdb::SnapshotView& view,
                              duckdb::CatalogEntry& head) {
  for (auto* entry = &head;; entry = &entry->Child()) {
    if (view.Sees(entry->timestamp)) {
      return entry;
    }
    if (!entry->HasChild()) {
      return nullptr;
    }
  }
}

bool Holds(duckdb::CatalogEntry* chain, duckdb::idx_t oid) {
  for (auto* version = chain; version;
       version = version->HasChild() ? &version->Child() : nullptr) {
    if (version->oid == oid) {
      return true;
    }
  }
  return false;
}

duckdb::CatalogEntry* Committed(duckdb::CatalogEntry& head) {
  for (auto* entry = &head;; entry = &entry->Child()) {
    if (entry->timestamp < duckdb::TRANSACTION_ID_START) {
      return entry;
    }
    if (!entry->HasChild()) {
      return nullptr;
    }
  }
}

void CheckWritable(duckdb::CatalogTransaction& transaction,
                   const duckdb::CatalogEntry& head) {
  const auto& view = transaction.view;
  const duckdb::transaction_t timestamp = head.timestamp;
  if (timestamp == view.transaction_id ||
      (timestamp < duckdb::TRANSACTION_ID_START && view.Sees(timestamp))) {
    return;
  }
  if (transaction.context) {
    ConnectionContext::Get(*transaction.context).SetLostTo(timestamp);
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
    ERR_MSG("could not serialize access due to concurrent update of \"",
            head.name.GetIdentifierName(), "\""));
}

void ForEachObjectSubject(
  const duckdb::CatalogEntry& version,
  absl::FunctionRef<void(duckdb::idx_t, const duckdb::LogicalDependency*)>
    visit) {
  if (version.deleted || !version.oid) {
    return;
  }
  const auto subject = [&](duckdb::idx_t oid,
                           const duckdb::LogicalDependency* dependency) {
    if (oid && oid != version.oid) {
      visit(oid, dependency);
    }
  };
  subject(version.ParentSchemaOid(), nullptr);
  if (version.type == duckdb::CatalogType::INDEX_ENTRY) {
    subject(version.Cast<duckdb::IndexCatalogEntry>().table_oid, nullptr);
  }
  for (const auto& dependency :
       version.Cast<duckdb::InCatalogEntry>().dependencies.Set()) {
    subject(dependency.oid, &dependency);
  }
  if (IsSearchTable(version)) {
    for (const auto& spec : version.Cast<SearchTableEntry>().KeySpecs()) {
      if (spec.kind == search::KeyKind::Reference && !spec.self_reference) {
        subject(spec.referenced_field, nullptr);
      }
    }
  }
}

void ForEachRoleSubject(const duckdb::CatalogEntry& version,
                        absl::FunctionRef<void(duckdb::idx_t)> visit) {
  if (version.deleted || !version.oid) {
    return;
  }
  const auto subject = [&](duckdb::idx_t role) {
    if (role && role != version.oid) {
      visit(role);
    }
  };
  ForEachRoleReference(version, subject);
  if (version.type == duckdb::CatalogType::ROLE_ENTRY) {
    for (const auto& membership :
         version.Cast<duckdb::RoleEntry>().MemberOf()) {
      subject(membership.role);
    }
  }
}

void ForEachSubject(
  const duckdb::CatalogEntry& version,
  absl::FunctionRef<void(duckdb::idx_t, const duckdb::LogicalDependency*)>
    visit) {
  ForEachObjectSubject(version, visit);
  ForEachRoleSubject(version,
                     [&](duckdb::idx_t role) { visit(role, nullptr); });
}

DependentIndex::Subject ObjectSubject(
  const OidIndex& index, duckdb::idx_t oid,
  const duckdb::LogicalDependency* dependency) {
  if (dependency && !dependency->catalog.empty()) {
    return {.oid = oid, .catalog = dependency->catalog.GetIdentifierName()};
  }
  return {.oid = oid, .home = &index};
}

bool DependsOn(const duckdb::CatalogEntry& member, duckdb::idx_t subject,
               const duckdb::Identifier& catalog, bool local) {
  bool depends = false;
  ForEachSubject(member, [&](duckdb::idx_t oid,
                             const duckdb::LogicalDependency* dependency) {
    if (oid != subject) {
      return;
    }
    if (!dependency) {
      depends |= local;
      return;
    }
    depends |=
      dependency->catalog.GetIdentifierName() == catalog.GetIdentifierName() ||
      (local && dependency->catalog.empty());
  });
  return depends;
}

const duckdb::Constraint* FindConstraint(const duckdb::CatalogEntry& table,
                                         duckdb::idx_t oid) {
  const auto& constraints =
    table.Cast<duckdb::TableCatalogEntry>().GetConstraints();
  const auto it = absl::c_find_if(constraints, [&](const auto& constraint) {
    return constraint->oid == oid;
  });
  return it == constraints.end() ? nullptr : it->get();
}

bool Redefined(const duckdb::Constraint& before,
               const duckdb::Constraint* after) {
  return !after || !before.Equals(*after);
}

bool ReadsColumns(const duckdb::CatalogEntry& dependent) {
  switch (dependent.type) {
    case duckdb::CatalogType::VIEW_ENTRY:
    case duckdb::CatalogType::MACRO_ENTRY:
    case duckdb::CatalogType::TABLE_MACRO_ENTRY:
    case duckdb::CatalogType::INDEX_ENTRY:
    case duckdb::CatalogType::TRIGGER_ENTRY:
      return true;
    default:
      return false;
  }
}

bool ColumnsChanged(const duckdb::CatalogEntry& before,
                    const duckdb::CatalogEntry& after) {
  if (before.type != duckdb::CatalogType::TABLE_ENTRY ||
      after.type != duckdb::CatalogType::TABLE_ENTRY) {
    return false;
  }
  const duckdb::IdentifierEquality equals{
    before.ParentCatalog().IsCaseSensitive()};
  const auto& columns = after.Cast<duckdb::TableCatalogEntry>().GetColumns();
  for (const auto& column :
       before.Cast<duckdb::TableCatalogEntry>().GetColumns().Logical()) {
    bool kept = false;
    for (const auto& now : columns.Logical()) {
      if (column.CatalogOid() ? now.CatalogOid() == column.CatalogOid()
                              : equals(now.Name(), column.Name())) {
        kept = equals(now.Name(), column.Name());
        break;
      }
    }
    if (!kept) {
      return true;
    }
  }
  return false;
}

}  // namespace

void ForEachSubject(const duckdb::CatalogEntry& version,
                    absl::FunctionRef<void(duckdb::idx_t)> visit) {
  ForEachSubject(
    version,
    [&](duckdb::idx_t oid, const duckdb::LogicalDependency*) { visit(oid); });
}

void ForEachRoleReference(const duckdb::CatalogEntry& entry,
                          absl::FunctionRef<void(duckdb::idx_t)> visit) {
  duckdb::AnyRoleReference(entry, [&](const duckdb::RoleReference& reference) {
    if (reference.role != duckdb::ACL_ID_PUBLIC) {
      visit(reference.role);
    }
    return false;
  });
}

DependentIndex::Dependents* DependentIndex::Find(const Subject& subject) {
  if (subject.catalog.empty()) {
    const auto it = _dependents.find(std::pair{subject.oid, subject.home});
    return it == _dependents.end() ? nullptr : &it->second;
  }
  const auto catalog = _named.find(subject.catalog);
  if (catalog == _named.end()) {
    return nullptr;
  }
  const auto it = catalog->second.find(subject.oid);
  return it == catalog->second.end() ? nullptr : &it->second;
}

void DependentIndex::Add(const Subject& subject, duckdb::idx_t dependent,
                         OidIndex& index) {
  auto database = index.Database();
  absl::MutexLock lock{&_mutex};
  auto& dependents = subject.catalog.empty()
                       ? _dependents[std::pair{subject.oid, subject.home}]
                       : _named[subject.catalog][subject.oid];
  auto& versions = dependents[{dependent, &index}];
  if (versions.count++ == 0) {
    versions.database = std::move(database);
  }
}

void DependentIndex::Remove(const Subject& subject, duckdb::idx_t dependent,
                            OidIndex& index) {
  absl::MutexLock lock{&_mutex};
  auto* dependents = Find(subject);
  SDB_ASSERT(dependents);
  const auto versions = dependents->find(std::pair{dependent, &index});
  SDB_ASSERT(versions != dependents->end());
  if (--versions->second.count != 0) {
    return;
  }
  dependents->erase(versions);
  if (!dependents->empty()) {
    return;
  }
  if (subject.catalog.empty()) {
    _dependents.erase(std::pair{subject.oid, subject.home});
    return;
  }
  const auto catalog = _named.find(subject.catalog);
  catalog->second.erase(subject.oid);
  if (catalog->second.empty()) {
    _named.erase(catalog);
  }
}

absl::InlinedVector<Dependent, 8> DependentIndex::Of(duckdb::idx_t subject,
                                                     const OidIndex& home,
                                                     std::string_view catalog) {
  absl::InlinedVector<Dependent, 8> dependents;
  absl::ReaderMutexLock lock{&_mutex};
  const std::array<const Dependents*, 3> found{
    Find({.oid = subject, .home = &home}), Find({.oid = subject}),
    Find({.oid = subject, .catalog = catalog})};
  for (size_t i = 0; i < found.size(); ++i) {
    if (!found[i]) {
      continue;
    }
    for (const auto& [key, versions] : *found[i]) {
      if (std::any_of(found.begin(), found.begin() + i,
                      [&](const Dependents* earlier) {
                        return earlier && earlier->contains(key);
                      })) {
        continue;
      }
      dependents.push_back(
        {.oid = key.first, .index = key.second, .database = versions.database});
    }
  }
  return dependents;
}

absl::InlinedVector<Dependent, 8> DependentIndex::NamedOf(
  std::string_view catalog, duckdb::idx_t subject) {
  SDB_ASSERT(!catalog.empty());
  absl::InlinedVector<Dependent, 8> dependents;
  absl::ReaderMutexLock lock{&_mutex};
  if (const auto* found = Find({.oid = subject, .catalog = catalog})) {
    dependents.reserve(found->size());
    for (const auto& [key, versions] : *found) {
      dependents.push_back(
        {.oid = key.first, .index = key.second, .database = versions.database});
    }
  }
  return dependents;
}

void DependentIndex::Forget(const OidIndex& index) {
  absl::MutexLock lock{&_mutex};
  const auto forget = [&](Dependents& dependents) {
    absl::erase_if(dependents, [&](const auto& dependent) {
      return dependent.first.second == &index;
    });
    return dependents.empty();
  };
  absl::erase_if(_dependents, [&](auto& subject) {
    return subject.first.second == &index || forget(subject.second);
  });
  absl::erase_if(_named, [&](auto& catalog) {
    absl::erase_if(catalog.second,
                   [&](auto& subject) { return forget(subject.second); });
    return catalog.second.empty();
  });
}

std::weak_ptr<duckdb::AttachedDatabase> OidIndex::Database() const {
  return _database.weak_from_this();
}

void OidIndex::Add(duckdb::idx_t oid, EntrySet& set,
                   const duckdb::Identifier& name) {
  absl::MutexLock lock{&_mutex};
  _slots[oid].push_back({&set, name});
}

void OidIndex::Erase(duckdb::idx_t oid, const EntrySet& set,
                     const duckdb::Identifier& name) {
  const auto it = _slots.find(oid);
  if (it == _slots.end()) {
    return;
  }
  std::erase_if(it->second, [&](const Slot& slot) {
    return slot.set == &set && set.SameName(slot.name, name);
  });
  if (it->second.empty()) {
    _slots.erase(it);
  }
}

void OidIndex::Remove(duckdb::idx_t oid, const EntrySet& set,
                      const duckdb::Identifier& name) {
  absl::MutexLock lock{&_mutex};
  const auto it = _slots.find(oid);
  if (it == _slots.end()) {
    return;
  }
  auto& slots = it->second;
  for (auto slot = slots.rbegin(); slot != slots.rend(); ++slot) {
    if (slot->set == &set && set.SameName(slot->name, name)) {
      slots.erase(std::next(slot).base());
      break;
    }
  }
  if (slots.empty()) {
    _slots.erase(it);
  }
}

void OidIndex::Forget(const EntrySet& set,
                      std::span<duckdb::CatalogEntry* const> versions) {
  absl::MutexLock lock{&_mutex};
  for (const auto* version : versions) {
    Erase(version->oid, set, version->name);
  }
}

void OidIndex::Alias(std::span<const duckdb::idx_t> oids, duckdb::idx_t owner) {
  absl::MutexLock lock{&_owners_mutex};
  for (const auto oid : oids) {
    auto& owners = _owners[oid];
    if (!absl::c_linear_search(owners, owner)) {
      owners.push_back(owner);
    }
  }
}

OidIndex::Owners OidIndex::OwnersOf(duckdb::idx_t oid) {
  absl::ReaderMutexLock lock{&_owners_mutex};
  const auto it = _owners.find(oid);
  return it == _owners.end() ? Owners{} : it->second;
}

duckdb::optional_ptr<duckdb::CatalogEntry> OidIndex::Find(
  duckdb::CatalogTransaction transaction, duckdb::idx_t oid) {
  duckdb::optional_ptr<duckdb::CatalogEntry> entry;
  duckdb::idx_t owner = 0;
  {
    absl::ReaderMutexLock lock{&_mutex};
    const auto it = _slots.find(oid);
    if (it == _slots.end()) {
      return nullptr;
    }
    for (auto slot = it->second.rbegin(); slot != it->second.rend(); ++slot) {
      entry = slot->set->GetByOid(transaction, slot->name, oid);
      if (entry) {
        owner = slot->set->Owner();
        break;
      }
    }
  }
  if (entry && owner && !Find(transaction, owner)) {
    return nullptr;
  }
  return entry;
}

duckdb::idx_t OidIndex::SetOwner(duckdb::idx_t oid) {
  duckdb::idx_t owner = 0;
  VisitNewest(oid, [&](EntrySet& set, const duckdb::Identifier&) {
    owner = set.Owner();
  });
  return owner;
}

void OidIndex::AddDependents(const duckdb::CatalogEntry& version,
                             duckdb::idx_t dependent) {
  ForEachObjectSubject(
    version,
    [&](duckdb::idx_t subject, const duckdb::LogicalDependency* dependency) {
      _dependents->Add(ObjectSubject(*this, subject, dependency), dependent,
                       *this);
    });
  ForEachRoleSubject(version, [&](duckdb::idx_t role) {
    _dependents->Add({.oid = role}, dependent, *this);
  });
}

void OidIndex::RemoveDependents(const duckdb::CatalogEntry& version,
                                duckdb::idx_t dependent) {
  ForEachObjectSubject(
    version,
    [&](duckdb::idx_t subject, const duckdb::LogicalDependency* dependency) {
      _dependents->Remove(ObjectSubject(*this, subject, dependency), dependent,
                          *this);
    });
  ForEachRoleSubject(version, [&](duckdb::idx_t role) {
    _dependents->Remove({.oid = role}, dependent, *this);
  });
}

void OidIndex::ForEachDependent(
  duckdb::CatalogTransaction transaction, duckdb::idx_t subject,
  absl::FunctionRef<void(duckdb::CatalogEntry&)> callback) {
  for (const auto& dependent : _dependents->Of(
         subject, *this, _database.GetName().GetIdentifierName())) {
    duckdb::DatabasePin pinned;
    if (dependent.index != this) {
      pinned = duckdb::AttachedDatabase::TryPin(dependent.database);
      if (!pinned || Dropped(*pinned)) {
        continue;
      }
    }
    const bool local = dependent.index == this;
    if (auto member = dependent.index->Find(transaction, dependent.oid);
        member && DependsOn(*member, subject, _database.GetName(), local)) {
      callback(*member);
    }
  }
}

void OidIndex::ForEachForeignDependent(
  duckdb::CatalogTransaction transaction,
  absl::FunctionRef<void(duckdb::CatalogEntry&)> callback) {
  std::vector<duckdb::idx_t> oids;
  {
    absl::ReaderMutexLock lock{&_mutex};
    oids.reserve(_slots.size());
    for (const auto& [oid, slots] : _slots) {
      oids.push_back(oid);
    }
  }
  const auto& catalog = _database.GetName().GetIdentifierName();
  for (const auto oid : oids) {
    for (const auto& dependent : _dependents->NamedOf(catalog, oid)) {
      if (dependent.index == this) {
        continue;
      }
      const auto pinned = duckdb::AttachedDatabase::TryPin(dependent.database);
      if (!pinned || Dropped(*pinned)) {
        continue;
      }
      if (auto member = dependent.index->Find(transaction, dependent.oid);
          member && DependsOn(*member, oid, _database.GetName(), false)) {
        callback(*member);
      }
    }
  }
}

void OidIndex::VisitNewest(
  duckdb::idx_t oid,
  absl::FunctionRef<void(EntrySet&, const duckdb::Identifier&)> visit) {
  absl::ReaderMutexLock lock{&_mutex};
  if (const auto it = _slots.find(oid); it != _slots.end()) {
    visit(*it->second.back().set, it->second.back().name);
  }
}

void OidIndex::VisitSettled(
  duckdb::transaction_t own, duckdb::idx_t oid,
  absl::FunctionRef<void(EntrySet&, const duckdb::Identifier&)> visit) {
  absl::ReaderMutexLock lock{&_mutex};
  const auto it = _slots.find(oid);
  if (it == _slots.end()) {
    return;
  }
  for (const auto& slot : it->second | std::views::reverse) {
    if (slot.set->Settles(own, slot.name, oid)) {
      visit(*slot.set, slot.name);
      return;
    }
  }
  visit(*it->second.back().set, it->second.back().name);
}

void OidIndex::CheckCreated(const duckdb::SnapshotView& view,
                            const duckdb::CatalogEntry& version) {
  const bool columns = ReadsColumns(version);
  ForEachSubject(version, [&](duckdb::idx_t subject,
                              const duckdb::LogicalDependency* dependency) {
    auto* index = this;
    std::shared_ptr<duckdb::AttachedDatabase> database;
    if (auto& cluster = ClusterOf();
        dependency && dependency->catalog.GetIdentifierName() ==
                        cluster.GetName().GetIdentifierName()) {
      index = &cluster.Oids();
    } else if (dependency && !dependency->catalog.empty() &&
               dependency->catalog.GetIdentifierName() !=
                 _database.GetName().GetIdentifierName()) {
      database = duckdb::DatabaseManager::Get(_database.GetDatabase())
                   .GetDatabase(dependency->catalog);
      if (!database) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
          ERR_MSG("Failed to commit: Could not commit creation of dependency, "
                  "subject \"",
                  dependency->entry.name.GetIdentifierName(),
                  "\" has been deleted"));
      }
      index = &database->GetCatalog().Cast<BaseCatalog>().Oids();
    }
    index->CheckLive(view, subject, columns);
    if (!dependency) {
      return;
    }
    duckdb::idx_t schema = 0;
    index->VisitNewest(subject,
                       [&](EntrySet& set, const duckdb::Identifier& name) {
                         if (const auto entry = set.GetCommitted(name)) {
                           schema = entry->ParentSchemaOid();
                         }
                       });
    if (schema && schema != subject) {
      index->CheckLive(view, schema, false);
    }
  });
  if (version.deleted || version.type == duckdb::CatalogType::ROLE_ENTRY) {
    return;
  }
  auto& roles = ClusterOf().Oids();
  const auto check_role = [&](duckdb::idx_t role) {
    if (role) {
      roles.CheckLive(view, role, false);
    }
  };
  ForEachRoleReference(version, check_role);
}

void OidIndex::CheckLive(const duckdb::SnapshotView& view, duckdb::idx_t oid,
                         bool columns) {
  bool indexed = false;
  VisitSettled(view.transaction_id, oid,
               [&](EntrySet& set, const duckdb::Identifier& name) {
                 indexed = true;
                 set.CheckSubjectLive(view, name, oid, 0, columns);
               });
  if (indexed) {
    return;
  }
  if (const auto owners = OwnersOf(oid); !owners.empty()) {
    const auto owner = owners.back();
    VisitSettled(view.transaction_id, owner,
                 [&](EntrySet& set, const duckdb::Identifier& name) {
                   set.CheckSubjectLive(view, name, owner, oid, false);
                 });
  }
}

void OidIndex::CheckExists(duckdb::transaction_t own, duckdb::idx_t oid) {
  VisitSettled(own, oid, [&](EntrySet& set, const duckdb::Identifier& name) {
    set.CheckSubjectExists(own, name, oid);
  });
}

void OidIndex::CheckChangedParts(const duckdb::SnapshotView& view,
                                 duckdb::CatalogEntry& version) {
  if (!version.HasChild() || version.Child().oid != version.oid) {
    return;
  }
  if (ColumnsChanged(version.Child(), version)) {
    CheckDropped(view, {
                         .oid = version.oid,
                         .name = version.name.GetIdentifierName(),
                         .change = "ALTER",
                         .columns = true,
                       });
  }
  if (version.type != duckdb::CatalogType::TABLE_ENTRY ||
      version.Child().type != duckdb::CatalogType::TABLE_ENTRY) {
    return;
  }
  for (const auto& constraint :
       version.Child().Cast<duckdb::TableCatalogEntry>().GetConstraints()) {
    if (Redefined(*constraint, FindConstraint(version, constraint->oid))) {
      CheckDropped(
        view, {.oid = constraint->oid, .name = constraint->constraint_name});
    }
  }
}

void OidIndex::CheckDropped(const duckdb::SnapshotView& view,
                            const DroppedSubject& dropped) {
  for (const auto& dependent : _dependents->Of(
         dropped.oid, *this, _database.GetName().GetIdentifierName())) {
    duckdb::DatabasePin pinned;
    if (dependent.index != this) {
      pinned = duckdb::AttachedDatabase::TryPin(dependent.database);
      if (!pinned) {
        continue;
      }
    }
    const bool local = dependent.index == this;
    dependent.index->VisitNewest(
      dependent.oid, [&](EntrySet& set, const duckdb::Identifier& name) {
        set.CheckNoLaterDependent(view, name, dependent.oid, dropped,
                                  _database.GetName(), local);
      });
  }
}

EntrySet::~EntrySet() {
  std::vector<duckdb::CatalogEntry*> indexed;
  {
    absl::ReaderMutexLock lock{&_mutex};
    for (const auto& [name, head] : _entries) {
      for (auto* version = head.get(); version;
           version = version->HasChild() ? &version->Child() : nullptr) {
        UnindexDependents(*version);
        if (version->oid) {
          indexed.push_back(version);
        }
      }
    }
  }
  _oids.Forget(*this, indexed);
}

bool EntrySet::Settles(duckdb::transaction_t own,
                       const duckdb::Identifier& name, duckdb::idx_t oid) {
  absl::ReaderMutexLock lock{&_mutex};
  const auto it = _entries.find(name);
  const auto* head =
    it == _entries.end() ? nullptr : SkipOthersPending(it->second.get(), own);
  return head && head->oid == oid;
}

void EntrySet::CheckSubjectExists(duckdb::transaction_t own,
                                  const duckdb::Identifier& name,
                                  duckdb::idx_t oid) {
  absl::ReaderMutexLock lock{&_mutex};
  const auto it = _entries.find(name);
  const auto* head =
    it == _entries.end() ? nullptr : SkipOthersPending(it->second.get(), own);
  if (head && head->timestamp >= duckdb::TRANSACTION_ID_START) {
    return;
  }
  ThrowIfDeleted(head && head->oid == oid ? head : nullptr, name);
}

void EntrySet::CheckSubjectLive(const duckdb::SnapshotView& view,
                                const duckdb::Identifier& name,
                                duckdb::idx_t oid, duckdb::idx_t part,
                                bool columns) {
  absl::ReaderMutexLock lock{&_mutex};
  const auto it = _entries.find(name);
  const auto* head =
    it == _entries.end()
      ? nullptr
      : SkipOthersPending(it->second.get(), view.transaction_id);
  if (head && head->timestamp >= duckdb::TRANSACTION_ID_START) {
    return;
  }
  ThrowIfDeleted(head, name);
  if (head->oid != oid) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
      ERR_MSG("Failed to commit: Could not commit creation of dependency, "
              "subject \"",
              name.GetIdentifierName(),
              "\" was dropped and re-created by another transaction"));
  }
  const auto* seen = Visible(view, *it->second);
  if (!part) {
    if (head->type == duckdb::CatalogType::ROLE_ENTRY) {
      return;
    }
    if (!seen || seen->deleted || seen->oid != oid) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
        ERR_MSG("Failed to commit: Could not commit creation of dependency, "
                "a subject was renamed to \"",
                name.GetIdentifierName(), "\" by another transaction"));
    }
    if (columns && seen != head && ColumnsChanged(*seen, *head)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
        ERR_MSG("Failed to commit: Could not commit creation of dependency, "
                "columns of \"",
                name.GetIdentifierName(),
                "\" were changed by another transaction"));
    }
    return;
  }
  const auto* constraint = seen ? FindConstraint(*seen, part) : nullptr;
  if (constraint && Redefined(*constraint, FindConstraint(*head, part))) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
      ERR_MSG("Failed to commit: Could not commit creation of dependency, "
              "constraint \"",
              constraint->constraint_name, "\" of \"", name.GetIdentifierName(),
              "\" was changed by another transaction"));
  }
}

void EntrySet::CheckNoLaterDependent(const duckdb::SnapshotView& view,
                                     const duckdb::Identifier& name,
                                     duckdb::idx_t oid,
                                     const DroppedSubject& dropped,
                                     const duckdb::Identifier& catalog,
                                     bool local) {
  absl::ReaderMutexLock lock{&_mutex};
  const auto it = _entries.find(name);
  if (it == _entries.end()) {
    return;
  }
  for (auto* version = it->second.get(); version;
       version = version->HasChild() ? &version->Child() : nullptr) {
    if (version->timestamp >= duckdb::TRANSACTION_ID_START) {
      continue;
    }
    if (view.Sees(version->timestamp)) {
      return;
    }
    bool depends = false;
    if (version->oid == oid && (!dropped.columns || ReadsColumns(*version))) {
      if (dropped.role) {
        ForEachSubject(*version, [&](duckdb::idx_t subject) {
          depends |= subject == dropped.oid;
        });
      } else {
        depends = DependsOn(*version, dropped.oid, catalog, local);
      }
    }
    if (depends) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
        ERR_MSG("Failed to commit: Could not commit ", dropped.change, " of \"",
                dropped.name,
                "\" because a dependency was created after the transaction "
                "started"));
    }
  }
}

void EntrySet::Index(const duckdb::CatalogEntry& entry) {
  if (entry.oid) {
    _oids.Add(entry.oid, *this, entry.name);
  }
}

void EntrySet::IndexDependents(const duckdb::CatalogEntry& version) {
  if (_members) {
    _oids.AddDependents(version, version.oid);
  }
}

void EntrySet::UnindexDependents(const duckdb::CatalogEntry& version) {
  if (_members) {
    _oids.RemoveDependents(version, version.oid);
  }
}

duckdb::optional_ptr<duckdb::CatalogEntry> EntrySet::Get(
  duckdb::CatalogTransaction transaction, const duckdb::Identifier& name) {
  {
    absl::ReaderMutexLock lock{&_mutex};
    const auto it = _entries.find(name);
    if (it != _entries.end()) {
      auto* entry = Visible(transaction.view, *it->second);
      if (!entry || entry->deleted) {
        return nullptr;
      }
      return entry;
    }
  }
  return CreateDefault(transaction, name);
}

duckdb::optional_ptr<duckdb::CatalogEntry> EntrySet::GetByOid(
  duckdb::CatalogTransaction transaction, const duckdb::Identifier& name,
  duckdb::idx_t oid) {
  absl::ReaderMutexLock lock{&_mutex};
  const auto it = _entries.find(name);
  if (it == _entries.end()) {
    return nullptr;
  }
  auto* entry = Visible(transaction.view, *it->second);
  if (!entry || entry->deleted || entry->oid != oid) {
    return nullptr;
  }
  return entry;
}

duckdb::optional_ptr<duckdb::CatalogEntry> EntrySet::CreateDefault(
  duckdb::CatalogTransaction transaction, const duckdb::Identifier& name) {
  if (!_defaults || _defaults->created_all_entries) {
    return nullptr;
  }
  auto entry = _defaults->CreateDefaultEntry(transaction, name);
  if (!entry) {
    return nullptr;
  }
  duckdb::CatalogEntry* created = nullptr;
  duckdb::optional_ptr<duckdb::CatalogEntry> found;
  {
    absl::MutexLock lock{&_mutex};
    auto& head = _entries[name];
    if (!head) {
      entry->timestamp = 0;
      head = std::move(entry);
      created = head.get();
      IndexDependents(*head);
    }
    if (auto* visible = Visible(transaction.view, *head);
        visible && !visible->deleted) {
      found = visible;
    }
  }
  if (created) {
    Index(*created);
  }
  return found;
}

void EntrySet::CreateDefaults(duckdb::CatalogTransaction transaction) {
  if (!_defaults || _defaults->created_all_entries) {
    return;
  }
  for (const auto& name : _defaults->GetDefaultEntries()) {
    {
      absl::ReaderMutexLock lock{&_mutex};
      if (_entries.contains(name)) {
        continue;
      }
    }
    auto entry = _defaults->CreateDefaultEntry(transaction, name);
    SDB_ENSURE(entry, "failed to create the default entry ",
               name.GetIdentifierName());
    duckdb::CatalogEntry* created = nullptr;
    {
      absl::MutexLock lock{&_mutex};
      auto& head = _entries[name];
      if (!head) {
        entry->timestamp = 0;
        head = std::move(entry);
        created = head.get();
        IndexDependents(*head);
      }
    }
    if (created) {
      Index(*created);
    }
  }
  _defaults->created_all_entries = true;
}

duckdb::optional_ptr<duckdb::CatalogEntry> EntrySet::GetCommitted(
  const duckdb::Identifier& name) {
  absl::ReaderMutexLock lock{&_mutex};
  const auto it = _entries.find(name);
  if (it == _entries.end()) {
    return nullptr;
  }
  auto* entry = Committed(*it->second);
  if (!entry || entry->deleted) {
    return nullptr;
  }
  return entry;
}

duckdb::CatalogEntry& EntrySet::Push(
  duckdb::CatalogTransaction transaction,
  std::unique_ptr<duckdb::CatalogEntry> entry, ChangeKind kind,
  std::string alter) {
  auto& head = _entries.find(entry->name)->second;
  entry->timestamp = transaction.view.transaction_id;
  entry->SetChild(std::move(head));
  head = std::move(entry);
  IndexDependents(*head);
  if (head->type == duckdb::CatalogType::SCHEMA_ENTRY) {
    head->Cast<duckdb::SchemaCatalogEntry>().GetSchemaInfo()->versions->Install(
      *head);
  } else if (const auto oids = head->GetSubObjectOids(); !oids.empty()) {
    _oids.Alias(oids, head->oid);
  }
  PushChange(transaction, Change{.set = this,
                                 .version = head.get(),
                                 .kind = kind,
                                 .alter = std::move(alter)});
  return *head;
}

duckdb::CatalogEntry* EntrySet::PushNew(
  duckdb::CatalogTransaction transaction,
  std::unique_ptr<duckdb::CatalogEntry>& entry, ChangeKind kind,
  std::string alter) {
  auto& head = _entries[entry->name];
  if (!head) {
    head = std::make_unique<duckdb::CatalogEntry>(duckdb::CatalogType::INVALID,
                                                  entry->name, 0);
    head->timestamp = 0;
    head->deleted = true;
  } else {
    CheckWritable(transaction, *head);
    if (!head->deleted) {
      return nullptr;
    }
  }
  return &Push(transaction, std::move(entry), kind, std::move(alter));
}

bool EntrySet::PushTombstone(duckdb::CatalogTransaction transaction,
                             const duckdb::Identifier& name, ChangeKind kind) {
  const auto it = _entries.find(name);
  if (it == _entries.end()) {
    return false;
  }
  CheckWritable(transaction, *it->second);
  if (it->second->deleted) {
    return false;
  }
  auto tombstone = std::make_unique<duckdb::CatalogEntry>(
    duckdb::CatalogType::DELETED_ENTRY, name, 0);
  tombstone->deleted = true;
  Push(transaction, std::move(tombstone), kind, {});
  return true;
}

void EntrySet::CheckNameWritable(duckdb::CatalogTransaction transaction,
                                 const duckdb::Identifier& name) {
  absl::MutexLock lock{&_mutex};
  if (const auto it = _entries.find(name); it != _entries.end()) {
    CheckWritable(transaction, *it->second);
  }
}

bool EntrySet::Create(duckdb::CatalogTransaction transaction,
                      std::unique_ptr<duckdb::CatalogEntry> entry) {
  duckdb::CatalogEntry* created = nullptr;
  {
    absl::MutexLock lock{&_mutex};
    created = PushNew(transaction, entry, ChangeKind::Create, {});
  }
  if (!created) {
    return false;
  }
  Index(*created);
  return true;
}

void EntrySet::Alter(duckdb::CatalogTransaction transaction,
                     std::unique_ptr<duckdb::CatalogEntry> entry,
                     std::string alter) {
  absl::MutexLock lock{&_mutex};
  const auto it = _entries.find(entry->name);
  SDB_ASSERT(it != _entries.end());
  CheckWritable(transaction, *it->second);
  SDB_ASSERT(!it->second->deleted);
  Push(transaction, std::move(entry), ChangeKind::Alter, std::move(alter));
}

bool EntrySet::Rename(duckdb::CatalogTransaction transaction,
                      const duckdb::Identifier& name,
                      std::unique_ptr<duckdb::CatalogEntry> entry,
                      std::string alter) {
  duckdb::CatalogEntry* renamed = nullptr;
  {
    absl::MutexLock lock{&_mutex};
    const auto it = _entries.find(entry->name);
    if (it != _entries.end()) {
      CheckWritable(transaction, *it->second);
      if (!it->second->deleted) {
        return false;
      }
    }
    PushTombstone(transaction, name, ChangeKind::Rename);
    renamed = PushNew(transaction, entry, ChangeKind::Alter, std::move(alter));
  }
  if (!renamed) {
    return false;
  }
  Index(*renamed);
  return true;
}

bool EntrySet::Move(duckdb::CatalogTransaction transaction,
                    const duckdb::Identifier& name, EntrySet& target,
                    std::unique_ptr<duckdb::CatalogEntry> entry,
                    std::string alter) {
  SDB_ASSERT(&target != this);
  duckdb::CatalogEntry* moved = nullptr;
  {
    const bool ours_first = this < &target;
    absl::MutexLock first{ours_first ? &_mutex : &target._mutex};
    absl::MutexLock second{ours_first ? &target._mutex : &_mutex};
    const auto it = target._entries.find(entry->name);
    if (it != target._entries.end()) {
      CheckWritable(transaction, *it->second);
      if (!it->second->deleted) {
        return false;
      }
    }
    PushTombstone(transaction, name, ChangeKind::Rename);
    moved =
      target.PushNew(transaction, entry, ChangeKind::Alter, std::move(alter));
  }
  if (!moved) {
    return false;
  }
  target.Index(*moved);
  return true;
}

bool EntrySet::Drop(duckdb::CatalogTransaction transaction,
                    const duckdb::Identifier& name) {
  absl::MutexLock lock{&_mutex};
  return PushTombstone(transaction, name, ChangeKind::Drop);
}

void EntrySet::Scan(duckdb::CatalogTransaction transaction,
                    absl::FunctionRef<void(duckdb::CatalogEntry&)> callback) {
  CreateDefaults(transaction);
  std::vector<duckdb::CatalogEntry*> entries;
  {
    absl::ReaderMutexLock lock{&_mutex};
    entries.reserve(_entries.size());
    for (const auto& [name, head] : _entries) {
      auto* entry = Visible(transaction.view, *head);
      if (entry && !entry->deleted) {
        entries.push_back(entry);
      }
    }
  }
  for (auto* entry : entries) {
    callback(*entry);
  }
}

void EntrySet::ScanCommitted(
  absl::FunctionRef<void(duckdb::CatalogEntry&)> callback) {
  const CommittedView committed;
  const auto view = committed.View();
  std::vector<duckdb::CatalogEntry*> entries;
  {
    absl::ReaderMutexLock lock{&_mutex};
    entries.reserve(_entries.size());
    for (const auto& [name, head] : _entries) {
      auto* entry = Visible(view, *head);
      if (entry && !entry->deleted) {
        entries.push_back(entry);
      }
    }
  }
  for (auto* entry : entries) {
    callback(*entry);
  }
}

void EntrySet::Commit(duckdb::CatalogEntry& version) {
  if (version.type == duckdb::CatalogType::SCHEMA_ENTRY) {
    version.Cast<duckdb::SchemaCatalogEntry>()
      .GetSchemaInfo()
      ->versions->Commit(version);
  }
}

std::unique_ptr<duckdb::CatalogEntry> EntrySet::Trim(
  duckdb::CatalogEntry& version) {
  std::unique_ptr<duckdb::CatalogEntry> trimmed;
  std::vector<duckdb::idx_t> gone;
  {
    absl::MutexLock lock{&_mutex};
    version.previous_version.store(nullptr, std::memory_order_release);
    const auto it = _entries.find(version.name);
    duckdb::CatalogEntry* kept =
      it == _entries.end() ? nullptr : it->second.get();
    if (version.deleted && !_defaults && kept == &version) {
      trimmed = std::move(it->second);
      _entries.erase(it);
      kept = nullptr;
    }
    if (!trimmed) {
      trimmed = version.TakeChild();
    }
    for (auto* old = trimmed.get(); old;
         old = old->HasChild() ? &old->Child() : nullptr) {
      UnindexDependents(*old);
      if (old->oid && !absl::c_linear_search(gone, old->oid) &&
          !Holds(kept, old->oid)) {
        gone.push_back(old->oid);
      }
    }
  }
  for (const auto oid : gone) {
    _oids.Remove(oid, *this, version.name);
  }
  return trimmed;
}

void EntrySet::Undo(duckdb::CatalogEntry& version, ChangeKind kind) {
  if (version.type == duckdb::CatalogType::SCHEMA_ENTRY) {
    version.Cast<duckdb::SchemaCatalogEntry>()
      .GetSchemaInfo()
      ->versions->Rollback(version);
  }
  if (kind == ChangeKind::Create &&
      version.type == duckdb::CatalogType::DATABASE_ENTRY) {
    version.ParentCatalog().Cast<ClusterCatalog>().DropDatabaseStorage(
      version.oid);
  }
  if (kind != ChangeKind::Alter ||
      !duckdb::CatalogEntry::CreatedObject(version.Child())) {
    version.Rollback(version.Child());
  }
  std::unique_ptr<duckdb::CatalogEntry> removed;
  bool unindex = false;
  {
    absl::MutexLock lock{&_mutex};
    const auto it = _entries.find(version.name);
    SDB_ASSERT(it != _entries.end() && it->second.get() == &version);
    removed = std::move(it->second);
    it->second = removed->TakeChild();
    UnindexDependents(*removed);
    unindex = removed->oid && it->second->deleted;
    if (!it->second->deleted &&
        it->second->type != duckdb::CatalogType::INVALID) {
      it->second->SetAsRoot(nullptr, nullptr);
    }
    if (it->second->type == duckdb::CatalogType::INVALID) {
      _entries.erase(it);
    }
  }
  if (unindex) {
    _oids.Remove(removed->oid, *this, removed->name);
  }
}

}  // namespace sdb::catalog
