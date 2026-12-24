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
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <iresearch/common/enums/trigger_type.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iterator>
#include <limits>

#include "catalog/rights.h"
#include "catalog/transaction.h"
#include "catalog/version.h"
#include "connector/constraint_keys.h"
#include "query/config.h"
#include "search/row_rules.h"
#include "search/table_keys.h"
#include "search/writes.h"

namespace sdb::search {
namespace {

constexpr catalog::RoleAccess kNobody;

const catalog::RoleAccess& WriterAccess(duckdb::ClientContext& context,
                                        std::optional<catalog::Oid> writer) {
  const auto& role = context.Role();
  if (!writer || *writer == role.role) {
    return role;
  }
  return *writer == catalog::kPublic ? kNobody : context.Role(*writer);
}

bool AppliesReplicatedChanges(duckdb::ClientContext& context) {
  return GetReplicationRole(context) == duckdb::ReplicationRole::REPLICA;
}

const KeySpec* UniqueSpec(const StoreWrites& w, irs::field_id field) {
  const auto keys = w.Keys();
  const auto it = absl::c_find_if(keys, [&](const KeySpec& spec) {
    return spec.kind == KeyKind::Unique && spec.key.field == field;
  });
  return it == keys.end() ? nullptr : &*it;
}

void ForEachRowKey(duckdb::ClientContext& context, const KeySpec& spec,
                   const irs::SegmentView& segment,
                   const irs::DocumentMask& docs,
                   absl::FunctionRef<void(std::string_view key)> visit) {
  if (docs.Empty()) {
    return;
  }
  connector::ConstraintKeyEncoder encoder{context,
                                          {.field = spec.key.field,
                                           .columns = spec.key.columns,
                                           .expressions =
                                             spec.key.expressions}};
  std::vector<connector::ColumnId> columns;
  std::vector<duckdb::LogicalType> types;
  for (size_t i = 0; i != spec.key.columns.size(); ++i) {
    if (i >= spec.key.expressions.size() || spec.key.expressions[i].empty()) {
      columns.push_back(spec.key.columns[i]);
      types.push_back(spec.types[i]);
    }
  }
  for (auto& read : encoder.ExpressionReads()) {
    if (!absl::c_linear_search(columns, read.column)) {
      columns.push_back(read.column);
      types.push_back(std::move(read.type));
    }
  }
  ScanRows(context,
           {.segment = segment,
            .rows = {std::shared_ptr<const irs::DocumentMask>{}, &docs}},
           columns, types, [&](duckdb::DataChunk& chunk) {
             auto values =
               encoder.Encode(chunk, columns).Values<duckdb::string_t>();
             for (duckdb::idx_t row = 0; row != chunk.size(); ++row) {
               if (const auto entry = values[row]; entry.IsValid()) {
                 const auto& value = entry.GetValue();
                 visit(value.AsView());
               }
             }
           });
}

void ForEachChunkKey(
  duckdb::DataChunk& chunk, std::span<const connector::ColumnId> column_ids,
  connector::ConstraintKeyEncoder& key, irs::doc_id_t first,
  absl::FunctionRef<void(std::string_view key, irs::doc_id_t doc)> visit) {
  const auto count = chunk.size();
  auto values = key.Encode(chunk, column_ids).Values<duckdb::string_t>();
  for (uint32_t row = 0; row != count; ++row) {
    const auto entry = values[row];
    if (!entry.IsValid()) {
      continue;
    }
    const auto& value = entry.GetValue();
    visit(value.AsView(), first + row);
  }
}

struct KeyedRow {
  irs::field_id field = 0;
  duckdb::string_t key;
  irs::doc_id_t doc = 0;
};

struct Duplicate {
  std::string key;
  bool repeated = false;
};

struct ArbitratedProbe {
  const KeyProbe& existing;
  const KeyProbe& unseen;
  const ProposedKeys& proposed;

  bool Exists(std::string_view key) const {
    return (proposed.Contains(MakeHashedKey(key)) ? unseen : existing)
      .Exists(key);
  }
};

template<typename Probe>
std::optional<Duplicate> FindDuplicateIn(
  const KeySpec& spec, std::span<const KeyProbe::Segment> segments,
  std::span<const duckdb::string_t> keys, const Probe& existing,
  KeyRange range) {
  std::optional<Duplicate> found;
  size_t next = 0;
  const auto settle = [&](std::string_view key, size_t rows) {
    if (rows > 1 || existing.Exists(key)) {
      found.emplace(Duplicate{.key = std::string{key}, .repeated = rows > 1});
      return false;
    }
    return true;
  };
  const auto take_run = [&] {
    size_t rows = 1;
    while (next + rows != keys.size() && keys[next + rows] == keys[next]) {
      ++rows;
    }
    return rows;
  };
  ForEachSegmentKey(
    segments, spec.key.field,
    [&](std::string_view key, size_t rows) {
      while (next != keys.size() && keys[next].AsView() < key) {
        const auto run = take_run();
        if (!settle(keys[next].AsView(), run)) {
          return false;
        }
        next += run;
      }
      while (next != keys.size() && keys[next].AsView() == key) {
        ++rows;
        ++next;
      }
      return settle(key, rows);
    },
    range);
  while (!found && next != keys.size()) {
    const auto run = take_run();
    if (settle(keys[next].AsView(), run)) {
      next += run;
    }
  }
  return found;
}

template<typename Probe>
std::optional<Duplicate> FindDuplicate(
  duckdb::ClientContext& context, const KeySpec& spec,
  std::span<const KeyProbe::Segment> segments,
  std::span<const duckdb::string_t> keys, const Probe& existing) {
  constexpr uint64_t kMinKeysPerCheck = 1 << 16;
  constexpr uint64_t kChecksPerThread = 4;
  const auto total = SegmentKeyCount(segments, spec.key.field) + keys.size();
  const auto parts = std::min<uint64_t>(
    kChecksPerThread *
      static_cast<uint64_t>(duckdb::TaskScheduler::QueryThreads(context)),
    total / kMinKeysPerCheck);
  if (parts < 2) {
    return FindDuplicateIn(spec, segments, keys, existing, {});
  }
  const auto bounds = SplitSegmentKeys(segments, spec.key.field, keys, parts);
  std::vector<std::optional<Duplicate>> found(bounds.size() + 1);
  const auto below = [](const duckdb::string_t& key, std::string_view bound) {
    return key.AsView() < bound;
  };
  irs::ParallelFor(irs::QueryWorkers(context), found.size(), [&](size_t part) {
    const KeyRange range{
      .from = part == 0 ? std::string_view{} : bounds[part - 1],
      .to = part == bounds.size() ? std::string_view{} : bounds[part]};
    const auto begin = range.from.empty()
                         ? keys.begin()
                         : absl::c_lower_bound(keys, range.from, below);
    const auto end = range.to.empty()
                       ? keys.end()
                       : absl::c_lower_bound(keys, range.to, below);
    found[part] =
      FindDuplicateIn(spec, segments, std::span{begin, end}, existing, range);
  });
  for (auto& duplicate : found) {
    if (duplicate) {
      return std::move(duplicate);
    }
  }
  return std::nullopt;
}

KeyProbe::Segment OwnSegmentSource(const HeldSegment& segment,
                                   const LiveSegments& live) {
  const auto id = segment.written.segment->Id();
  return {
    .id = id, .sub = segment.written.View(), .removed = live.Removed(id)};
}

std::vector<KeyProbe::Segment> OwnSegments(const StoreWrites& w,
                                           const LiveSegments& live) {
  std::vector<KeyProbe::Segment> segments;
  segments.reserve(w.own_segments.size() + 1);
  for (const auto& segment : w.own_segments) {
    segments.push_back(OwnSegmentSource(segment, live));
  }
  if (w.piece.written.segment) {
    segments.push_back(OwnSegmentSource(w.piece, live));
  }
  return segments;
}

void AddOwnRows(KeyProbe& probe, const StoreWrites& w,
                const LiveSegments& live) {
  for (const auto& segment : OwnSegments(w, live)) {
    probe.Add(segment);
  }
  if (!w.prepared && w.keyed_rows != 0 &&
      w.keyed_generation == w.rows_generation) {
    const auto rows_id = OwnRowsId(w.rows_generation);
    probe.Add(KeyProbe::Hot{.id = rows_id,
                            .keys = &w.buffered_keys,
                            .docs = static_cast<irs::doc_id_t>(w.keyed_rows),
                            .removed = live.Removed(rows_id)});
  }
}

class LockedWrites {
 public:
  LockedWrites(irs::containers::NodeHashMap<const Store*, StoreWrites>& writes,
               const StoreWrites& own) ABSL_NO_THREAD_SAFETY_ANALYSIS
    : _own{&own} {
    _locked.reserve(writes.size());
    for (auto& [_, w] : writes) {
      _locked.push_back(&w);
    }
    absl::c_sort(_locked, [](const StoreWrites* lhs, const StoreWrites* rhs) {
      return lhs->store->GetId() < rhs->store->GetId();
    });
    for (auto* w : _locked) {
      if (w == _own) {
        w->mutex.Lock();
      } else {
        w->mutex.ReaderLock();
      }
    }
  }

  ~LockedWrites() ABSL_NO_THREAD_SAFETY_ANALYSIS {
    for (auto it = _locked.rbegin(); it != _locked.rend(); ++it) {
      if (*it == _own) {
        (*it)->mutex.Unlock();
      } else {
        (*it)->mutex.ReaderUnlock();
      }
    }
  }

  LockedWrites(const LockedWrites&) = delete;
  LockedWrites& operator=(const LockedWrites&) = delete;

 private:
  const StoreWrites* _own;
  std::vector<StoreWrites*> _locked;
};

class TableRows {
 public:
  TableRows(const Store& store, const StoreWrites* own)
    : _own{own},
      _live{
        store.State(),
        own
          ? std::span<const std::shared_ptr<const irs::DocRemoval>>{own->changes
                                                                      .removals}
          : std::span<const std::shared_ptr<const irs::DocRemoval>>{}} {}

  const LiveSegments& Live() const noexcept { return _live; }

  KeyProbe Probe(irs::field_id field) const {
    KeyProbe probe{field};
    probe.AddLive(_live);
    if (_own) {
      AddOwnRows(probe, *_own, _live);
    }
    return probe;
  }

 private:
  const StoreWrites* _own;
  LiveSegments _live;
};

std::vector<duckdb::string_t> KeysOfSegments(
  std::span<const KeyProbe::Segment> segments, irs::field_id field,
  duckdb::StringHeap& heap) {
  std::vector<duckdb::string_t> keys;
  ForEachSegmentKey(segments, field, [&](std::string_view key, size_t) {
    keys.push_back(heap.AddBlob(key.data(), key.size()));
    return true;
  });
  return keys;
}

bool KeepsRows(const StoreVersion& now, const StoreVersion& seen) {
  irs::containers::FlatHashMap<uint64_t, const irs::DocumentMask*> deleted;
  deleted.reserve(now.entries.size());
  for (const auto& entry : now.entries) {
    deleted.emplace(entry->Id(), entry->deleted.get());
  }
  return absl::c_all_of(seen.entries, [&](const auto& entry) {
    const auto it = deleted.find(entry->Id());
    return it != deleted.end() && it->second == entry->deleted.get();
  });
}

struct NewRows {
  NewRows(const std::vector<RowsToCheck>& rows, const LiveSegments& live) {
    parts.reserve(rows.size());
    for (const auto& part : rows) {
      const auto id = part.segment.Id();
      const auto* removed = live.Removed(id);
      if (!part.rows) {
        whole.insert(id);
        parts.push_back({.id = id, .sub = part.segment, .removed = removed});
        continue;
      }
      irs::DocumentMaskBuilder others;
      others.AddRange(irs::doc_limits::kMin, part.segment.Docs());
      others.Subtract(*part.rows);
      irs::DocumentMaskBuilder seen{*part.rows};
      if (removed) {
        others.Merge(*removed);
        seen.Merge(*removed);
      }
      parts.push_back(
        {.id = id,
         .sub = part.segment,
         .removed =
           &masks.emplace_back(std::move(others).Finish())});
      older.emplace(id, &masks.emplace_back(std::move(seen).Finish()));
    }
  }

  std::vector<KeyProbe::Segment> parts;
  irs::containers::FlatHashSet<uint64_t> whole;
  irs::containers::FlatHashMap<uint64_t, const irs::DocumentMask*> older;
  std::deque<irs::DocumentMask> masks;
};

template<typename Check>
void CatchUp(const Store& store, uint64_t group_rows,
             std::shared_ptr<const StoreVersion>& seen, bool last,
             Check&& check) {
  for (auto before = std::numeric_limits<uint64_t>::max();;) {
    auto now = store.State();
    if (now == seen) {
      return;
    }
    const auto rows = RowsSince(*now, *seen);
    const auto count = CountRows(rows);
    if (!last && (count < group_rows || count >= before)) {
      return;
    }
    if (count != 0) {
      now->Open();
      check(now, rows);
    }
    seen = std::move(now);
    if (last) {
      return;
    }
    before = count;
  }
}

[[noreturn]] void ThrowMissingReference(duckdb::ClientContext& context,
                                        const catalog::CatalogView& view,
                                        const catalog::RoleAccess& role,
                                        const catalog::Object& table,
                                        const catalog::Object* parent,
                                        const KeySpec& spec,
                                        std::string_view key) {
  const auto text =
    connector::ConstraintKeyText(context, role, table, spec, key);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FOREIGN_KEY_VIOLATION),
    ERR_MSG("insert or update on table \"", table.header.name,
            "\" violates foreign key constraint \"", spec.constraint, "\""),
    ERR_DETAIL("Key ", text ? absl::StrCat(*text, " ") : std::string{},
               "is not present in ",
               parent && catalog::Sees(view, role, *parent)
                 ? absl::StrCat("table \"", parent->header.name, "\"")
                 : std::string{"another table"},
               "."));
}

[[noreturn]] void ThrowStillReferenced(
  duckdb::ClientContext& context, const catalog::CatalogView& view,
  const catalog::RoleAccess& role, const catalog::Object& table,
  const KeySpec& unique, const catalog::Object& child,
  std::string_view constraint, std::string_view key) {
  const auto text =
    connector::ConstraintKeyText(context, role, table, unique, key);
  const auto key_text = text ? absl::StrCat(*text, " ") : std::string{};
  if (!catalog::Sees(view, role, child)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FOREIGN_KEY_VIOLATION),
      ERR_MSG("update or delete on table \"", table.header.name,
              "\" violates a foreign key constraint of another table"),
      ERR_DETAIL("Key ", key_text, "is still referenced from another table."));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FOREIGN_KEY_VIOLATION),
    ERR_MSG("update or delete on table \"", table.header.name,
            "\" violates foreign key constraint \"", constraint,
            "\" on table \"", child.header.name, "\""),
    ERR_DETAIL("Key ", key_text, "is still referenced from table \"",
               child.header.name, "\"."));
}

}  // namespace

std::string Writes::ConstraintOf(const KeySpec& spec) const {
  const auto index = _transaction.Newest(spec.oid);
  return index ? index->header.name : spec.constraint;
}

std::vector<Writes::ReferencingKey> Writes::Referencing(
  catalog::Oid table) const {
  std::vector<ReferencingKey> keys;
  const auto add = [&](const catalog::ObjectPtr& child) {
    for (const auto& constraint :
         child->As<catalog::TableDefinition>().constraints) {
      if (constraint.type == catalog::Constraint::Type::Foreign &&
          constraint.referenced_table == table) {
        keys.push_back({.table = child, .constraint = &constraint});
      }
    }
  };
  for (const auto& child :
       _transaction.NewestReferring(table, catalog::Kind::Table)) {
    add(child);
  }
  if (const auto self = _transaction.Newest(table);
      self && self->header.kind == catalog::Kind::Table) {
    add(self);
  }
  return keys;
}

StoreWrites* Writes::Related(const Store& store, StoreWrites& w) {
  if (w.store.get() == &store) {
    return &w;
  }
  const auto it = _writes.find(&store);
  return it == _writes.end() ? nullptr : &it->second;
}

void Writes::ThrowDuplicate(duckdb::ClientContext& context,
                            const catalog::RoleAccess& role,
                            const catalog::Object& table, const KeySpec& spec,
                            std::string_view key) {
  const auto text =
    connector::ConstraintKeyText(context, role, table, spec, key);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNIQUE_VIOLATION),
    ERR_MSG("duplicate key value violates unique constraint \"",
            ConstraintOf(spec), "\""),
    ERR_DETAIL(text ? absl::StrCat("Key ", *text, " already exists.")
                    : std::string{}));
}

void Writes::ThrowNotUnique(duckdb::ClientContext& context,
                            const catalog::Object& table, const KeySpec& spec,
                            std::string_view key) {
  const auto text =
    connector::ConstraintKeyText(context, context.Role(), table, spec, key);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNIQUE_VIOLATION),
    ERR_MSG("could not create unique index \"", ConstraintOf(spec), "\""),
    ERR_DETAIL(text ? absl::StrCat("Key ", *text, " is duplicated.")
                    : std::string{"Duplicate keys exist."}));
}

void Writes::ThrowDuplicateOrConflict(duckdb::ClientContext& context,
                                      const catalog::RoleAccess& role,
                                      const StoreWrites& w, const KeySpec& spec,
                                      std::string_view key, bool upsert) {
  CheckTouched(w, w.touched);
  if (upsert) {
    const auto committed = [&](std::shared_ptr<const StoreVersion> state) {
      const LiveSegments live{std::move(state), w.changes.removals};
      KeyProbe probe{spec.key.field};
      probe.AddLive(live);
      return probe.Exists(key);
    };
    auto newest = w.store->State();
    const auto commit = newest->tick;
    if (committed(std::move(newest)) &&
        !committed(w.store->SharedVersionAt(Snapshot(), Walks()))) {
      WaitFor(commit);
      catalog::ThrowConcurrentUpdate();
    }
  }
  ThrowDuplicate(context, role, *TableOf(w), spec, key);
}

Writes::RemovedRowKeys Writes::RemovedKeysOf(
  duckdb::ClientContext& context, const StoreWrites& w,
  const StoreVersion& reader, const irs::DocRemoval& removal) const {
  RemovedRowKeys removed;
  const auto referencing = Referencing(w.store->GetId());
  if (referencing.empty()) {
    return removed;
  }
  std::vector<KeySpec> specs;
  {
    absl::ReaderMutexLock lock{&w.mutex};
    for (const auto& reference : referencing) {
      const auto* spec = UniqueSpec(w, reference.constraint->referenced_key);
      if (spec && absl::c_none_of(specs, [&](const KeySpec& taken) {
            return taken.key.field == spec->key.field;
          })) {
        specs.push_back(*spec);
      }
    }
  }
  irs::containers::FlatHashMap<uint64_t, const irs::SegmentView*> segments;
  for (const auto& segment : reader.Segments()) {
    segments.emplace(segment.Id(), &segment);
  }
  for (const auto& spec : specs) {
    auto& keys = removed.keys.emplace_back(
      StoreWrites::RemovedKeys{.field = spec.key.field});
    for (const auto& group : removal.groups) {
      if (const auto it = segments.find(group.segment); it != segments.end()) {
        ForEachRowKey(context, spec, *it->second, group.docs,
                      [&](std::string_view key) {
                        keys.keys.push_back(
                          removed.heap.AddBlob(key.data(), key.size()));
                      });
      }
    }
  }
  return removed;
}

void Writes::CheckReferences(duckdb::ClientContext& context,
                             const catalog::RoleAccess& role, StoreWrites& w,
                             const KeySpec& spec,
                             std::span<const duckdb::string_t> keys) {
  const auto parent = _transaction.Newest(spec.referenced_table);
  if (!parent) {
    ThrowMissingReference(context, _transaction.View(), role, *TableOf(w),
                          nullptr, spec, keys.front().AsView());
  }
  const auto& store = parent->RunningAs<Store>();
  const TableRows rows{store, Related(store, w)};
  const auto probe = rows.Probe(spec.referenced_field);
  for (const auto& key : keys) {
    if (!probe.Exists(key.AsView())) {
      ThrowMissingReference(context, _transaction.View(), role, *TableOf(w),
                            parent.get(), spec, key.AsView());
    }
  }
  w.related_checked.try_emplace(&store, rows.Live().State());
}

void Writes::CheckRemovedKeys(duckdb::ClientContext& context,
                              const catalog::RoleAccess& role, StoreWrites& w,
                              bool commit) {
  if (w.removed_keys.empty()) {
    return;
  }
  const auto referencing = Referencing(w.store->GetId());
  std::optional<TableRows> own;
  for (auto& removed : w.removed_keys) {
    const auto* unique = UniqueSpec(w, removed.field);
    if (!unique) {
      removed.checked = removed.keys.size();
      continue;
    }
    std::vector<duckdb::string_t> keys;
    for (const auto& [child, constraint] : referencing) {
      if (constraint->referenced_key != removed.field) {
        continue;
      }
      const auto& store = child->RunningAs<Store>();
      const auto changed = [&] {
        const auto it = w.related_checked.find(&store);
        return it == w.related_checked.end() || it->second != store.State();
      };
      const size_t begin = commit && changed() ? 0 : removed.checked;
      if (begin == removed.keys.size()) {
        continue;
      }
      keys.assign(removed.keys.begin() + begin, removed.keys.end());
      absl::c_sort(keys);
      keys.erase(std::ranges::unique(keys).begin(), keys.end());
      const TableRows rows{store, Related(store, w)};
      const auto probe = rows.Probe(constraint->oid);
      std::optional<KeyProbe> held;
      for (const auto& key : keys) {
        if (!probe.Exists(key.AsView())) {
          continue;
        }
        if (!own) {
          own.emplace(*w.store, &w);
        }
        if (!held) {
          held.emplace(own->Probe(removed.field));
        }
        if (!held->Exists(key.AsView())) {
          ThrowStillReferenced(context, _transaction.View(), role, *TableOf(w),
                               *unique, *child, constraint->name, key.AsView());
        }
      }
      w.related_checked.insert_or_assign(&store, rows.Live().State());
    }
    removed.checked = removed.keys.size();
  }
}

void Writes::CheckTruncated(duckdb::ClientContext&,
                            const catalog::RoleAccess& role, StoreWrites& w) {
  for (const auto& [child, constraint] : Referencing(w.store->GetId())) {
    const auto* related = Related(child->RunningAs<Store>(), w);
    if (related == &w || (related && related->changes.truncate)) {
      continue;
    }
    const auto table = TableOf(w);
    const auto& name = table->header.name;
    if (!catalog::Sees(_transaction.View(), role, *child)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("cannot truncate a table referenced in a foreign key "
                "constraint"),
        ERR_DETAIL("Another table references \"", name, "\"."));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("cannot truncate a table referenced in a foreign key "
              "constraint"),
      ERR_DETAIL("Table \"", child->header.name, "\" references \"", name,
                 "\"."),
      ERR_HINT("Truncate table \"", child->header.name,
               "\" at the same time, or use TRUNCATE ... CASCADE."));
  }
}

void Writes::CheckKeys(duckdb::ClientContext& context, const Store& store,
                       KeyConflict conflict, const ConflictArbiter* arbiter) {
  absl::MutexLock all{&_mutex};
  const auto found = _writes.find(&store);
  if (found == _writes.end()) {
    return;
  }
  auto& w = found->second;
  {
    absl::ReaderMutexLock lock{&w.mutex};
    if (w.Keys().empty() && w.removed_keys.empty()) {
      return;
    }
  }
  const LockedWrites locked{_writes, w};
  const auto specs = w.Keys();
  const auto& role = context.Role();
  w.writer =
    !w.writer || *w.writer == role.role ? role.role : catalog::kPublic;
  if (w.keyed_generation != w.rows_generation) {
    w.buffered_keys.Clear();
    w.keyed_rows = 0;
    w.keyed_generation = w.rows_generation;
  }
  const bool checks_all = w.keyed_rows == 0 && w.checked_segments == 0;
  const bool replica = AppliesReplicatedChanges(context);
  duckdb::StringHeap heap;
  std::vector<std::vector<duckdb::string_t>> fresh(specs.size());
  std::vector<KeyedRow> keyed;
  const duckdb::idx_t rows =
    w.changes.HasBufferedRows() ? w.changes.collection->Count() : 0;
  if (conflict != KeyConflict::Unique &&
      (rows > w.keyed_rows || w.own_segments.size() > w.checked_segments)) {
    w.merge_inserted = true;
  }
  if (rows > w.keyed_rows) {
    const auto& collection = *w.changes.collection;
    std::vector<connector::ConstraintKeyEncoder> encoders;
    encoders.reserve(specs.size());
    for (const auto& spec : specs) {
      encoders.emplace_back(context, spec.key);
    }
    duckdb::ColumnDataScanState scan;
    collection.InitializeScan(scan);
    duckdb::DataChunk chunk;
    collection.InitializeScanChunk(scan, chunk);
    for (bool more = collection.Seek(w.keyed_rows, scan, chunk); more;
         more = collection.Scan(scan, chunk)) {
      const auto first = scan.current_row_index;
      for (size_t spec = 0; spec != specs.size(); ++spec) {
        auto& keys = specs[spec].kind == KeyKind::Reference && !replica
                       ? w.statement_heap
                       : heap;
        ForEachChunkKey(
          chunk, w.changes.column_ids, encoders[spec], first,
          [&](std::string_view key, irs::doc_id_t doc) {
            if (static_cast<uint32_t>(doc) < w.keyed_rows) {
              return;
            }
            const auto stored = keys.AddBlob(key.data(), key.size());
            fresh[spec].push_back(stored);
            keyed.push_back(
              {.field = specs[spec].key.field, .key = stored, .doc = doc});
          });
      }
    }
  }
  LiveSegments live{store.State(), w.changes.removals};
  const auto rows_id = OwnRowsId(w.rows_generation);
  std::vector<KeyProbe::Segment> segments;
  segments.reserve(w.own_segments.size() - w.checked_segments);
  for (size_t i = w.checked_segments; i < w.own_segments.size(); ++i) {
    segments.push_back(OwnSegmentSource(w.own_segments[i], live));
  }
  for (size_t spec = 0; spec != specs.size(); ++spec) {
    const auto& key_spec = specs[spec];
    if (key_spec.kind != KeyKind::Unique || key_spec.deferred) {
      continue;
    }
    auto& keys = fresh[spec];
    if (keys.empty() && segments.empty()) {
      continue;
    }
    const auto add_own = [&](KeyProbe& probe) {
      for (size_t i = 0; i < w.checked_segments; ++i) {
        probe.Add(OwnSegmentSource(w.own_segments[i], live));
      }
      if (w.keyed_rows != 0) {
        probe.Add(KeyProbe::Hot{
          .id = rows_id,
          .keys = &w.buffered_keys,
          .docs = static_cast<irs::doc_id_t>(w.keyed_rows),
          .removed = live.Removed(rows_id),
        });
      }
    };
    KeyProbe existing{key_spec.key.field};
    existing.AddLive(live);
    add_own(existing);
    absl::c_sort(keys);
    std::optional<Duplicate> duplicate;
    if (const auto* proposed =
          arbiter ? arbiter->Proposed(key_spec.key.field) : nullptr) {
      KeyProbe unseen{key_spec.key.field};
      unseen.AddLive(live, [&](uint64_t id) { return arbiter->Probed(id); });
      add_own(unseen);
      duplicate = FindDuplicate(context, key_spec, segments, keys,
                                ArbitratedProbe{
                                  .existing = existing,
                                  .unseen = unseen,
                                  .proposed = *proposed,
                                });
    } else {
      duplicate = FindDuplicate(context, key_spec, segments, keys, existing);
    }
    if (duplicate) {
      if (duplicate->repeated && conflict == KeyConflict::UpsertUpdate) {
        ThrowProposedTwice();
      }
      ThrowDuplicateOrConflict(context, role, w, key_spec, duplicate->key,
                               conflict != KeyConflict::Unique);
    }
  }
  for (const auto& row : keyed) {
    w.buffered_keys.Add(row.field, row.key.AsView(), row.doc);
  }
  w.keyed_rows = rows;
  w.checked_segments = w.own_segments.size();
  if (replica) {
    w.removed_keys.clear();
    if (checks_all) {
      w.checked.emplace(std::move(live));
    }
    return;
  }
  bool deferred = !w.removed_keys.empty();
  if (w.statement_references.size() < specs.size()) {
    w.statement_references.resize(specs.size());
  }
  for (size_t spec = 0; spec != specs.size(); ++spec) {
    const auto& key_spec = specs[spec];
    if (key_spec.kind != KeyKind::Reference) {
      continue;
    }
    auto& keys = w.statement_references[spec];
    absl::c_copy(fresh[spec], std::back_inserter(keys));
    ForEachSegmentKey(
      segments, key_spec.key.field, [&](std::string_view key, size_t) {
        keys.push_back(w.statement_heap.AddBlob(key.data(), key.size()));
        return true;
      });
    deferred = deferred || !keys.empty();
  }
  if (deferred) {
    _statement_checks.store(true, std::memory_order_relaxed);
  }
  if (checks_all) {
    w.checked.emplace(std::move(live));
  }
}

void Writes::CheckStatement(duckdb::ClientContext& context) {
  if (!_statement_checks.exchange(false, std::memory_order_relaxed)) {
    return;
  }
  absl::MutexLock all{&_mutex};
  for (auto& [_, w] : _writes) {
    const LockedWrites locked{_writes, w};
    const auto& role = context.Role();
    for (size_t spec = 0; spec != w.statement_references.size(); ++spec) {
      auto& keys = w.statement_references[spec];
      if (keys.empty()) {
        continue;
      }
      absl::c_sort(keys);
      keys.erase(std::ranges::unique(keys).begin(), keys.end());
      CheckReferences(context, role, w, w.Keys()[spec], keys);
      keys.clear();
    }
    w.statement_heap.Destroy();
    CheckRemovedKeys(context, role, w, false);
  }
}

std::unique_ptr<ConflictArbiter> Writes::ArbitrateConflicts(
  duckdb::ClientContext& context, const std::shared_ptr<Store>& store,
  std::span<const irs::field_id> fields) {
  auto& w = EnsureStoreWrites(store);
  const auto& reader = EnsurePin(context, w).Version();
  absl::ReaderMutexLock lock{&w.mutex};
  return std::make_unique<ConflictArbiter>(context, w, reader, fields);
}

void Writes::VerifyUniqueKey(duckdb::ClientContext& context,
                             const catalog::Object& table,
                             const KeySpec& spec) {
  const auto store = std::static_pointer_cast<Store>(table.running);
  auto read = LatestView(context, *store);
  std::vector<KeyProbe::Segment> segments;
  segments.reserve(read.Version().Segments().size());
  for (const auto& segment : read.Version().Segments()) {
    segments.push_back({.id = segment.Id(), .sub = segment});
  }
  read.Version().Open();
  if (const auto duplicate = FindDuplicate(context, spec, segments, {},
                                           KeyProbe{spec.key.field})) {
    ThrowNotUnique(context, table, spec, duplicate->key);
  }
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  w.verified_keys.push_back({.spec = spec, .seen = std::move(read.state)});
}

void Writes::VerifyReferences(duckdb::ClientContext& context,
                              const catalog::Object& table,
                              const KeySpec& spec) {
  const auto store = std::static_pointer_cast<Store>(table.running);
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock all{&_mutex};
  const LockedWrites locked{_writes, w};
  auto& verified = w.verified_references.emplace_back(
    StoreWrites::VerifiedReference{.spec = spec, .role = context.Role().role});
  CatchUpReference(context, w, verified, /*last=*/true);
}

void Writes::VerifyRules(duckdb::ClientContext& context,
                         const catalog::Object& table,
                         std::vector<catalog::Oid> rules,
                         bool snapshot_checked) {
  const auto store = std::static_pointer_cast<Store>(table.running);
  auto& w = EnsureStoreWrites(store);
  if (!snapshot_checked) {
    const auto read = LatestView(context, *store);
    read.Version().Open();
    CheckRules(context, table, rules, RowsSince(read.Version(), StoreVersion{}),
               RuleCheck::AlteredTable);
    absl::MutexLock lock{&w.mutex};
    w.verified_rules.push_back(
      {.rules = std::move(rules), .seen = read.state});
    return;
  }
  absl::MutexLock lock{&w.mutex};
  auto& verified = w.verified_rules.emplace_back(StoreWrites::VerifiedRules{
    .rules = std::move(rules),
    .seen = w.rewritten ? w.rewritten
                        : store->SharedVersionAt(Snapshot(), Walks()),
  });
  CatchUp(*store, w.layout->Options().row_group_size, verified.seen,
          /*last=*/false,
          [&](const std::shared_ptr<const StoreVersion>&,
              const std::vector<RowsToCheck>& rows) {
            CheckRules(context, table, verified.rules, rows,
                       RuleCheck::AlteredTable);
          });
}

void Writes::CatchUpKey(duckdb::ClientContext& context, StoreWrites& w,
                        StoreWrites::VerifiedKey& verified, bool last) {
  const auto& spec = verified.spec;
  if (absl::c_none_of(w.Keys(), [&](const KeySpec& key) {
        return key.key.field == spec.key.field;
      })) {
    return;
  }
  CatchUp(*w.store, w.layout->Options().row_group_size, verified.seen, last,
          [&](const std::shared_ptr<const StoreVersion>& now,
              const std::vector<RowsToCheck>& rows) {
            const LiveSegments live{now, w.changes.removals};
            const NewRows added{rows, live};
            KeyProbe existing{spec.key.field};
            for (const auto& segment : live.Segments()) {
              const auto id = segment.segment->Id();
              if (added.whole.contains(id)) {
                continue;
              }
              const auto older = added.older.find(id);
              existing.Add(KeyProbe::Segment{
                .id = id,
                .sub = *segment.segment,
                .removed =
                  older == added.older.end() ? segment.removed : older->second,
              });
            }
            AddOwnRows(existing, w, live);
            if (const auto duplicate =
                  FindDuplicate(context, spec, added.parts, {}, existing)) {
              ThrowNotUnique(context, *TableOf(w), spec, duplicate->key);
            }
          });
}

void Writes::CatchUpReference(duckdb::ClientContext& context, StoreWrites& w,
                              StoreWrites::VerifiedReference& verified,
                              bool last) {
  const auto& spec = verified.spec;
  const auto table = TableOf(w);
  const auto parent = _transaction.Newest(spec.referenced_table);
  if (!table || !parent) {
    Lose(w);
  }
  const auto& role = WriterAccess(context, verified.role);
  const auto& store = parent->RunningAs<Store>();
  const TableRows referenced{store, Related(store, w)};
  const auto probe = referenced.Probe(spec.referenced_field);
  const auto check = [&](std::span<const KeyProbe::Segment> segments) {
    ForEachSegmentKey(
      segments, spec.key.field, [&](std::string_view key, size_t) {
        if (!probe.Exists(key)) {
          ThrowMissingReference(context, _transaction.View(), role, *table,
                                parent.get(), spec, key);
        }
        return true;
      });
  };
  const auto& parent_state = referenced.Live().State();
  if (!verified.seen || !KeepsRows(*parent_state, *verified.referenced)) {
    auto read = w.store->Read(w.Own());
    read.Version().Open();
    std::vector<KeyProbe::Segment> segments;
    segments.reserve(read.Version().Segments().size());
    for (const auto& segment : read.Version().Segments()) {
      segments.push_back({.id = segment.Id(), .sub = segment});
    }
    check(segments);
    verified.seen = std::move(read.state);
    verified.referenced = parent_state;
    return;
  }
  CatchUp(*w.store, w.layout->Options().row_group_size, verified.seen, last,
          [&](const std::shared_ptr<const StoreVersion>& now,
              const std::vector<RowsToCheck>& rows) {
            const LiveSegments live{now, w.changes.removals};
            check(NewRows{rows, live}.parts);
          });
}

void Writes::CatchUpVerified(duckdb::ClientContext& context, StoreWrites& w,
                             bool last) {
  for (auto& verified : w.verified_keys) {
    CatchUpKey(context, w, verified, last);
  }
  for (auto& verified : w.verified_references) {
    CatchUpReference(context, w, verified, last);
  }
  if (w.verified_rules.empty()) {
    return;
  }
  const auto table = TableOf(w);
  if (!table) {
    return;
  }
  for (auto& verified : w.verified_rules) {
    CatchUp(*w.store, w.layout->Options().row_group_size, verified.seen, last,
            [&](const std::shared_ptr<const StoreVersion>&,
                const std::vector<RowsToCheck>& rows) {
              CheckRules(context, *table, verified.rules, rows,
                         RuleCheck::AlteredTable);
            });
  }
}

void Writes::CollectRemovedKeys(duckdb::ClientContext& context, StoreWrites& w,
                                const LiveSegments& live) {
  for (const auto& [_, constraint] : Referencing(w.store->GetId())) {
    const auto field = constraint->referenced_key;
    auto it = absl::c_find_if(w.removed_keys, [&](const auto& removed) {
      return removed.field == field;
    });
    if (it != w.removed_keys.end() && it->complete) {
      continue;
    }
    const auto* spec = UniqueSpec(w, field);
    if (!spec) {
      continue;
    }
    if (it == w.removed_keys.end()) {
      it = w.removed_keys.insert(w.removed_keys.end(),
                                 StoreWrites::RemovedKeys{.field = field});
    }
    it->keys.clear();
    it->checked = 0;
    it->complete = true;
    const auto collect = [&](const irs::SegmentView& reader,
                             const irs::DocumentMask* removed) {
      if (removed) {
        ForEachRowKey(context, *spec, reader, *removed,
                      [&](std::string_view key) {
                        it->keys.push_back(
                          w.removed_heap.AddBlob(key.data(), key.size()));
                      });
      }
    };
    for (const auto& segment : live.Segments()) {
      collect(*segment.segment, segment.removed);
    }
    for (const auto& segment : w.own_segments) {
      collect(segment.written.View(),
              live.Removed(segment.written.segment->Id()));
    }
    w.related_checked.clear();
  }
}

void Writes::CatchUpKeys(duckdb::ClientContext& context, StoreWrites& w) {
  const auto specs = w.Keys();
  if (specs.empty() && !w.removed_rows && !w.changes.truncate) {
    return;
  }
  const auto& role = WriterAccess(context, w.writer);
  std::optional<LiveSegments> live;
  const auto now = [&]() -> const LiveSegments& {
    if (!live) {
      live.emplace(w.store->State(), w.changes.removals);
    }
    return *live;
  };
  if (!w.own_segments.empty() || w.piece.written.segment) {
    for (const auto& spec : specs) {
      if (spec.kind != KeyKind::Unique) {
        continue;
      }
      const auto* since = w.checked && !spec.deferred ? &*w.checked : nullptr;
      KeyProbe fresh{spec.key.field};
      fresh.AddLive(now(), since);
      if (fresh.Empty() && since) {
        continue;
      }
      if (const auto duplicate = FindDuplicate(
            context, spec, OwnSegments(w, now()), {}, fresh)) {
        ThrowDuplicateOrConflict(context, role, w, spec, duplicate->key,
                                 w.merge_inserted);
      }
    }
  }
  const bool replica = AppliesReplicatedChanges(context);
  for (const auto& spec : specs) {
    if (replica || spec.kind != KeyKind::Reference) {
      continue;
    }
    if (const auto parent = _transaction.Newest(spec.referenced_table)) {
      const auto& store = parent->RunningAs<Store>();
      if (const auto it = w.related_checked.find(&store);
          it != w.related_checked.end()) {
        if (const auto state = store.State();
            it->second == state || KeepsRows(*state, *it->second)) {
          continue;
        }
        w.related_checked.erase(it);
      }
    }
    duckdb::StringHeap heap;
    if (const auto keys =
          KeysOfSegments(OwnSegments(w, now()), spec.key.field, heap);
        !keys.empty()) {
      CheckReferences(context, role, w, spec, keys);
    }
  }
  if (w.changes.truncate) {
    CheckTruncated(context, role, w);
  } else if (w.removed_rows && !replica) {
    CollectRemovedKeys(context, w, now());
    CheckRemovedKeys(context, role, w, true);
  }
  if (live) {
    w.checked.emplace(std::move(*live));
  }
}

}  // namespace sdb::search
