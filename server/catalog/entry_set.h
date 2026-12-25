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
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <iresearch/catalog/catalog_entry.hpp>
#include <iresearch/catalog/catalog_transaction.hpp>
#include <iresearch/catalog/default/default_generator.hpp>
#include <iresearch/common/identifier.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace sdb::catalog {

enum class ChangeKind : uint8_t {
  Create,
  Alter,
  Drop,
  Rename,
};

class EntrySet;
class OidIndex;

void ForEachSubject(const duckdb::CatalogEntry& version,
                    absl::FunctionRef<void(duckdb::idx_t)> visit);

void ForEachRoleReference(const duckdb::CatalogEntry& entry,
                          absl::FunctionRef<void(duckdb::idx_t)> visit);

struct DroppedSubject {
  duckdb::idx_t oid = 0;
  std::string_view name;
  bool role = false;
  std::string_view change = "DROP";
  bool columns = false;
};

struct Dependent {
  duckdb::idx_t oid = 0;
  OidIndex* index = nullptr;
  std::weak_ptr<duckdb::AttachedDatabase> database;
};

class DependencyPins {
 public:
  bool Pin(const Dependent& dependent);

 private:
  irs::containers::FlatHashMap<OidIndex*, duckdb::DatabasePin> _pins;
};

class DependentIndex final {
 public:
  struct Subject {
    duckdb::idx_t oid = 0;
    const OidIndex* home = nullptr;
    std::string_view catalog;
  };

  void Add(const Subject& subject, duckdb::idx_t dependent, OidIndex& index);

  void Remove(const Subject& subject, duckdb::idx_t dependent, OidIndex& index);

  absl::InlinedVector<Dependent, 8> Of(duckdb::idx_t subject,
                                       const OidIndex& home,
                                       std::string_view catalog);

  absl::InlinedVector<Dependent, 8> NamedOf(std::string_view catalog,
                                            duckdb::idx_t subject);

  void Forget(const OidIndex& index);

 private:
  struct Versions {
    std::weak_ptr<duckdb::AttachedDatabase> database;
    uint32_t count = 0;
  };

  using Dependents =
    irs::containers::FlatHashMap<std::pair<duckdb::idx_t, OidIndex*>, Versions>;

  Dependents* Find(const Subject& subject) ABSL_SHARED_LOCKS_REQUIRED(_mutex);

  absl::Mutex _mutex;
  irs::containers::FlatHashMap<std::pair<duckdb::idx_t, const OidIndex*>,
                               Dependents>
    _dependents ABSL_GUARDED_BY(_mutex);
  irs::containers::FlatHashMap<
    std::string, irs::containers::FlatHashMap<duckdb::idx_t, Dependents>>
    _named ABSL_GUARDED_BY(_mutex);
};

class OidIndex {
 public:
  OidIndex(duckdb::AttachedDatabase& database,
           std::shared_ptr<DependentIndex> dependents)
    : _database{database}, _dependents{std::move(dependents)} {}

  ~OidIndex() { _dependents->Forget(*this); }

  std::weak_ptr<duckdb::AttachedDatabase> Database() const;

  const std::shared_ptr<DependentIndex>& SharedDependents() const noexcept {
    return _dependents;
  }

  void Add(duckdb::idx_t oid, EntrySet& set, const duckdb::Identifier& name);

  void Remove(duckdb::idx_t oid, const EntrySet& set,
              const duckdb::Identifier& name);

  void Forget(const EntrySet& set,
              std::span<duckdb::CatalogEntry* const> versions);

  using Owners = absl::InlinedVector<duckdb::idx_t, 1>;

  void Alias(std::span<const duckdb::idx_t> oids, duckdb::idx_t owner);

  Owners OwnersOf(duckdb::idx_t oid);

  duckdb::optional_ptr<duckdb::CatalogEntry> Find(
    duckdb::CatalogTransaction transaction, duckdb::idx_t oid);

  duckdb::idx_t SetOwner(duckdb::idx_t oid);

  void AddDependents(const duckdb::CatalogEntry& version,
                     duckdb::idx_t dependent);

  void RemoveDependents(const duckdb::CatalogEntry& version,
                        duckdb::idx_t dependent);

  void ForEachDependent(
    duckdb::CatalogTransaction transaction, duckdb::idx_t subject,
    DependencyPins& pins,
    absl::FunctionRef<void(duckdb::CatalogEntry&)> callback);

  void ForEachForeignDependent(
    duckdb::CatalogTransaction transaction, DependencyPins& pins,
    absl::FunctionRef<void(duckdb::CatalogEntry&)> callback);

  void CheckCreated(const duckdb::SnapshotView& view,
                    const duckdb::CatalogEntry& version);

  void CheckChangedParts(const duckdb::SnapshotView& view,
                         duckdb::CatalogEntry& version);

  void CheckLive(const duckdb::SnapshotView& view, duckdb::idx_t oid,
                 bool columns);

  void CheckExists(duckdb::transaction_t own, duckdb::idx_t oid);

  void CheckDropped(const duckdb::SnapshotView& view,
                    const DroppedSubject& dropped);

 private:
  struct Slot {
    EntrySet* set;
    duckdb::Identifier name;
  };

  void VisitNewest(
    duckdb::idx_t oid,
    absl::FunctionRef<void(EntrySet&, const duckdb::Identifier&)> visit);

  void VisitSettled(
    duckdb::transaction_t own, duckdb::idx_t oid,
    absl::FunctionRef<void(EntrySet&, const duckdb::Identifier&)> visit);

  void Erase(duckdb::idx_t oid, const EntrySet& set,
             const duckdb::Identifier& name)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  absl::Mutex _mutex;
  irs::containers::FlatHashMap<duckdb::idx_t, std::vector<Slot>> _slots
    ABSL_GUARDED_BY(_mutex);
  absl::Mutex _owners_mutex;
  irs::containers::FlatHashMap<duckdb::idx_t, Owners> _owners
    ABSL_GUARDED_BY(_owners_mutex);
  duckdb::AttachedDatabase& _database;
  std::shared_ptr<DependentIndex> _dependents;
};

class EntrySet {
 public:
  EntrySet(bool case_sensitive, OidIndex& oids, duckdb::idx_t owner = 0,
           bool members = false)
    : _less{case_sensitive},
      _oids{oids},
      _owner{owner},
      _members{members},
      _entries{_less} {}
  ~EntrySet();

  duckdb::idx_t Owner() const noexcept { return _owner; }

  void SetDefaults(std::unique_ptr<duckdb::DefaultGenerator> defaults) {
    _defaults = std::move(defaults);
  }

  bool SameName(const duckdb::Identifier& a,
                const duckdb::Identifier& b) const {
    return !_less(a, b) && !_less(b, a);
  }

  duckdb::optional_ptr<duckdb::CatalogEntry> Get(
    duckdb::CatalogTransaction transaction, const duckdb::Identifier& name);

  duckdb::optional_ptr<duckdb::CatalogEntry> GetByOid(
    duckdb::CatalogTransaction transaction, const duckdb::Identifier& name,
    duckdb::idx_t oid);

  duckdb::optional_ptr<duckdb::CatalogEntry> GetCommitted(
    const duckdb::Identifier& name);

  void CheckNameWritable(duckdb::CatalogTransaction transaction,
                         const duckdb::Identifier& name);

  bool Create(duckdb::CatalogTransaction transaction,
              std::unique_ptr<duckdb::CatalogEntry> entry);

  void Alter(duckdb::CatalogTransaction transaction,
             std::unique_ptr<duckdb::CatalogEntry> entry, std::string alter);

  bool Rename(duckdb::CatalogTransaction transaction,
              const duckdb::Identifier& name,
              std::unique_ptr<duckdb::CatalogEntry> entry, std::string alter);
  bool Move(duckdb::CatalogTransaction transaction,
            const duckdb::Identifier& name, EntrySet& target,
            std::unique_ptr<duckdb::CatalogEntry> entry,
            std::string alter) ABSL_NO_THREAD_SAFETY_ANALYSIS;

  bool Drop(duckdb::CatalogTransaction transaction,
            const duckdb::Identifier& name);

  void Scan(duckdb::CatalogTransaction transaction,
            absl::FunctionRef<void(duckdb::CatalogEntry&)> callback);

  void ScanCommitted(absl::FunctionRef<void(duckdb::CatalogEntry&)> callback);

  void Commit(duckdb::CatalogEntry& version);

  void Undo(duckdb::CatalogEntry& version, ChangeKind kind);

  std::unique_ptr<duckdb::CatalogEntry> Trim(duckdb::CatalogEntry& version);

  void CreateDefaults(duckdb::CatalogTransaction transaction);

  bool Members() const noexcept { return _members; }

  OidIndex& Oids() noexcept { return _oids; }

  void CheckSubjectLive(const duckdb::SnapshotView& view,
                        const duckdb::Identifier& name, duckdb::idx_t oid,
                        duckdb::idx_t part, bool columns);

  bool Settles(duckdb::transaction_t own, const duckdb::Identifier& name,
               duckdb::idx_t oid);

  void CheckSubjectExists(duckdb::transaction_t own,
                          const duckdb::Identifier& name, duckdb::idx_t oid);

  void CheckNoLaterDependent(const duckdb::SnapshotView& view,
                             const duckdb::Identifier& name, duckdb::idx_t oid,
                             const DroppedSubject& dropped,
                             const duckdb::Identifier& catalog, bool local);

 private:
  duckdb::CatalogEntry& Push(duckdb::CatalogTransaction transaction,
                             std::unique_ptr<duckdb::CatalogEntry> entry,
                             ChangeKind kind, std::string alter)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  duckdb::CatalogEntry* PushNew(duckdb::CatalogTransaction transaction,
                                std::unique_ptr<duckdb::CatalogEntry>& entry,
                                ChangeKind kind, std::string alter)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  bool PushTombstone(duckdb::CatalogTransaction transaction,
                     const duckdb::Identifier& name, ChangeKind kind)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  duckdb::optional_ptr<duckdb::CatalogEntry> CreateDefault(
    duckdb::CatalogTransaction transaction, const duckdb::Identifier& name);

  void Index(const duckdb::CatalogEntry& entry) ABSL_LOCKS_EXCLUDED(_mutex);

  void IndexDependents(const duckdb::CatalogEntry& version);

  void UnindexDependents(const duckdb::CatalogEntry& version);

  const duckdb::IdentifierCompare _less;
  OidIndex& _oids;
  const duckdb::idx_t _owner;
  const bool _members;
  std::unique_ptr<duckdb::DefaultGenerator> _defaults;
  absl::Mutex _mutex;
  duckdb::identifier_tree_t<std::unique_ptr<duckdb::CatalogEntry>> _entries
    ABSL_GUARDED_BY(_mutex);
};

}  // namespace sdb::catalog
