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

#include "search/writes.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>
#include <absl/hash/hash.h>

#include <bitset>
#include <iresearch/catalog/catalog_entry/trigger_catalog_entry.hpp>
#include <iresearch/catalog/permissions.hpp>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/sql_identifier.hpp>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "catalog/base_catalog.h"
#include "catalog/transaction.h"
#include "connector/constraint_keys.h"
#include "connector/full_scanner.h"
#include "connector/search_sink_writer.hpp"
#include "search/log_entry.h"
#include "search/task.h"

namespace sdb::search {
namespace {

[[noreturn]] void ThrowDuplicate(duckdb::ClientContext& context,
                                 const duckdb::RoleAccess& role,
                                 const catalog::SearchTableEntry& table,
                                 const KeySpec& spec, std::string_view key) {
  const auto text =
    connector::ConstraintKeyText(context, role, table, spec, key);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNIQUE_VIOLATION),
    ERR_MSG("duplicate key value violates unique constraint \"",
            spec.constraint, "\""),
    ERR_DETAIL(text ? absl::StrCat("Key ", *text, " already exists.")
                    : std::string{}));
}

[[noreturn]] void ThrowProposedTwice() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_CARDINALITY_VIOLATION),
    ERR_MSG("ON CONFLICT DO UPDATE command cannot affect row a second time"),
    ERR_HINT("Ensure that no rows proposed for insertion within the same "
             "command have duplicate constrained values."));
}

[[noreturn]] void ThrowNotUnique(duckdb::ClientContext& context,
                                 const catalog::SearchTableEntry& table,
                                 const KeySpec& spec, std::string_view key) {
  const auto text = connector::ConstraintKeyText(context, duckdb::Role(context),
                                                 table, spec, key);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNIQUE_VIOLATION),
    ERR_MSG("could not create unique index \"", spec.constraint, "\""),
    ERR_DETAIL(text ? absl::StrCat("Key ", *text, " is duplicated.")
                    : std::string{"Duplicate keys exist."}));
}

void AddChanged(StoreWrites& w, Tick snapshot,
                std::shared_ptr<const irs::DocRemoval> rows) {
  if (w.changed.empty() || w.changed.back().snapshot != snapshot) {
    w.changed.push_back({.snapshot = snapshot});
  }
  w.changed.back().rows.push_back(std::move(rows));
}

[[noreturn]] void ThrowMissingReference(duckdb::ClientContext& context,
                                        const duckdb::RoleAccess& role,
                                        const catalog::SearchTableEntry& table,
                                        const catalog::SearchTableEntry* parent,
                                        const KeySpec& spec,
                                        std::string_view key) {
  const auto text =
    connector::ConstraintKeyText(context, role, table, spec, key);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FOREIGN_KEY_VIOLATION),
    ERR_MSG("insert or update on table \"", table.name.GetIdentifierName(),
            "\" violates foreign key constraint \"", spec.constraint, "\""),
    ERR_DETAIL(
      "Key ", text ? absl::StrCat(*text, " ") : std::string{},
      "is not present in ",
      !parent || duckdb::Check<duckdb::AclMode::See>(context, role, *parent)
        ? absl::StrCat("table \"", spec.referenced.GetIdentifierName(), "\"")
        : std::string{"another table"},
      "."));
}

[[noreturn]] void ThrowStillReferenced(duckdb::ClientContext& context,
                                       const duckdb::RoleAccess& role,
                                       const catalog::SearchTableEntry& table,
                                       const KeySpec& unique,
                                       const ReferencingKey& referencing,
                                       std::string_view key) {
  const auto text =
    connector::ConstraintKeyText(context, role, table, unique, key);
  const auto key_text = text ? absl::StrCat(*text, " ") : std::string{};
  if (!duckdb::Check<duckdb::AclMode::See>(context, role, *referencing.table)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FOREIGN_KEY_VIOLATION),
      ERR_MSG("update or delete on table \"", table.name.GetIdentifierName(),
              "\" violates a foreign key constraint of another table"),
      ERR_DETAIL("Key ", key_text, "is still referenced from another table."));
  }
  const auto& child = referencing.table->name.GetIdentifierName();
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FOREIGN_KEY_VIOLATION),
    ERR_MSG("update or delete on table \"", table.name.GetIdentifierName(),
            "\" violates foreign key constraint \"",
            referencing.spec->constraint, "\" on table \"", child, "\""),
    ERR_DETAIL("Key ", key_text, "is still referenced from table \"", child,
               "\"."));
}

const duckdb::RoleAccess& WriterAccess(duckdb::ClientContext& context,
                                       std::optional<duckdb::idx_t> writer) {
  if (!writer || *writer == context.security.current_role_id) {
    return duckdb::Role(context);
  }
  return duckdb::Role(context, *writer);
}

bool HasUniqueKeys(const StoreWrites& w) noexcept {
  return absl::c_any_of(
    w.keys, [](const KeySpec& spec) { return spec.kind == KeyKind::Unique; });
}

const KeySpec* UniqueSpec(const StoreWrites& w, irs::field_id field) {
  const auto it = absl::c_find_if(w.keys, [&](const KeySpec& spec) {
    return spec.kind == KeyKind::Unique && spec.key.field == field;
  });
  return it == w.keys.end() ? nullptr : &*it;
}

// Visits the keys under unique key `spec` of rows `docs` of `segment`.
void ForEachRowKey(duckdb::ClientContext& context, duckdb::idx_t table_id,
                   const KeySpec& spec, const irs::SegmentView& segment,
                   const irs::DocumentMask& docs,
                   absl::FunctionRef<void(std::string_view key)> visit) {
  if (docs.Empty()) {
    return;
  }
  connector::ConstraintKeyEncoder encoder{
    context,
    table_id,
    {.field = spec.key.field,
     .columns = spec.key.columns,
     .expressions = spec.key.expressions}};
  std::vector<connector::ColumnId> column_ids;
  std::vector<duckdb::LogicalType> types;
  for (size_t i = 0; i != spec.key.columns.size(); ++i) {
    if (i >= spec.key.expressions.size() || spec.key.expressions[i].empty()) {
      column_ids.push_back(spec.key.columns[i]);
      types.push_back(spec.types[i]);
    }
  }
  for (auto& read : encoder.ExpressionReads()) {
    if (!absl::c_linear_search(column_ids, read.column)) {
      column_ids.push_back(read.column);
      types.push_back(std::move(read.type));
    }
  }
  std::vector<irs::ColumnstoreProjection> projections;
  projections.reserve(column_ids.size());
  for (size_t i = 0; i != column_ids.size(); ++i) {
    projections.push_back({.output_slot = i, .column_id = column_ids[i]});
  }
  irs::ColFilterStateCache filter_states;
  connector::FullScanner scanner{segment,  projections,   {},   {},
                                 &context, filter_states, false};
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::Get(context), types);
  duckdb::SelectionVector rows{STANDARD_VECTOR_SIZE};
  const uint64_t docs_count = segment.Docs();
  uint64_t window = 0;
  duckdb::idx_t count = 0;
  const auto flush = [&] {
    if (count == 0) {
      return;
    }
    chunk.Reset();
    const auto scanned = scanner.Scan(
      window, std::min<uint64_t>(STANDARD_VECTOR_SIZE, docs_count - window),
      chunk, &rows, count);
    chunk.SetChildCardinality(scanned);
    auto values = encoder.Encode(chunk, column_ids).Values<duckdb::string_t>();
    for (duckdb::idx_t row = 0; row != scanned; ++row) {
      if (const auto entry = values[row]; entry.IsValid()) {
        const auto& value = entry.GetValue();
        visit(value.AsView());
      }
    }
    count = 0;
  };
  irs::DocumentMask::Cursor cursor{docs};
  std::array<irs::doc_id_t, STANDARD_VECTOR_SIZE> batch;
  while (const auto read = cursor.Read(batch)) {
    for (const auto doc : std::span{batch}.first(read)) {
      const uint64_t row = doc;
      const auto start = row - row % STANDARD_VECTOR_SIZE;
      if (count != 0 && start != window) {
        flush();
      }
      window = start;
      rows.set_index(count++, row - start);
    }
  }
  flush();
}

// Feeds `visit` the key under `key` of every row of `chunk` holding one, with
// the document each row is: `first` for the first row.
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

// Every key the rows of `w` hold more than once, or that a live row of
// `existing` holds, for unique key `spec`: the rows are `segments`, read
// through their term dictionaries, and `keys`, sorted.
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

void TakeRemovals(std::vector<std::shared_ptr<const irs::DocRemoval>>& removals,
                  absl::FunctionRef<bool(uint64_t segment)> taken,
                  absl::FunctionRef<void(const irs::DocumentMask& docs)> take) {
  for (auto& removal : removals) {
    if (absl::c_none_of(removal->groups, [&](const auto& group) {
          return taken(group.segment);
        })) {
      continue;
    }
    auto rest = std::make_shared<irs::DocRemoval>();
    for (const auto& group : removal->groups) {
      if (taken(group.segment)) {
        take(group.docs);
        continue;
      }
      rest->groups.push_back(
        {.segment = group.segment,
         .docs = irs::DocumentMaskBuilder{group.docs}.Finish(
           irs::DocumentMaskBuilder::kCanonical)});
    }
    removal = std::move(rest);
  }
  std::erase_if(removals,
                [](const auto& removal) { return removal->groups.empty(); });
}

std::shared_ptr<const irs::DocumentMask> TakeRowRemovals(
  std::vector<std::shared_ptr<const irs::DocRemoval>>& removals,
  uint64_t rows_id) {
  irs::DocumentMaskBuilder taken;
  TakeRemovals(
    removals, [&](uint64_t segment) { return segment == rows_id; },
    [&](const irs::DocumentMask& docs) { taken.Merge(docs); });
  if (taken.Empty()) {
    return nullptr;
  }
  return std::make_shared<const irs::DocumentMask>(std::move(taken).Finish());
}

void ForEachLiveChunk(duckdb::ColumnDataCollection& rows,
                      const irs::DocumentMask* removed, const auto& visit) {
  duckdb::SelectionVector live{STANDARD_VECTOR_SIZE};
  std::array<uint64_t, STANDARD_VECTOR_SIZE / 64 + 1> words;
  auto doc = irs::doc_limits::kMin;
  for (auto& chunk : rows.Chunks()) {
    const auto count = chunk.size();
    const uint32_t first = doc;
    doc += count;
    if (removed) {
      SDB_ASSERT(0 < count && count <= STANDARD_VECTOR_SIZE);
      const uint32_t first_word = first / 64;
      removed->Words(first_word, std::span{words}.first(
                                   (first + count - 1) / 64 - first_word + 1));
      duckdb::idx_t kept = 0;
      for (duckdb::idx_t i = 0; i < count; ++i) {
        const auto bit = first + i - uint64_t{first_word} * 64;
        if (((words[bit / 64] >> (bit % 64)) & 1) == 0) {
          live.set_index(kept++, i);
        }
      }
      if (kept == 0) {
        continue;
      }
      if (kept != count) {
        chunk.Slice(live, kept);
      }
    }
    visit(chunk);
  }
}

bool HasChangesToCommit(const StoreWrites& w) {
  return w.owner &&
         !(w.changes.Empty() && w.own_segments.empty() && !w.manifest);
}

bool Logged(const StoreWrites& w) {
  return w.owner->ParentCatalog().Cast<catalog::BaseCatalog>().Durable();
}

OwnWrites OwnOf(const StoreWrites& w) {
  return {.rows = w.changes.collection.get(),
          .rows_id = OwnRowsId(w.rows_generation),
          .row_columns = w.changes.column_ids,
          .segments = w.own_segments,
          .removals = w.changes.removals,
          .patches = w.changes.patches};
}

void FlushRows(duckdb::ClientContext& context, StoreWrites& w) {
  auto& store = *w.store;
  auto& changes = w.changes;
  SDB_ASSERT(changes.HasBufferedRows());
  const auto rows_id = OwnRowsId(w.rows_generation);
  const auto mask = TakeRowRemovals(changes.removals, rows_id);
  auto trx = std::make_unique<irs::SegmentSession>(store.Session());
  {
    const auto made = connector::MakeSearchTableInsertSink(
      *trx, store, *changes.catalog, context);
    if (!w.version) {
      w.version = made.version;
    }
    ForEachLiveChunk(
      *changes.collection, mask.get(), [&](duckdb::DataChunk& chunk) {
        connector::WriteChunkToSearchSink(*made.sink, chunk, changes.column_ids,
                                          store.GetId(), context);
      });
  }
  uint32_t rank = 0;
  const auto first_map = w.own_maps.size();
  const auto flushed = trx->Flush(/*sync=*/true);
  irs::containers::ReserveMore(w.own_maps, flushed.size());
  irs::containers::ReserveMore(w.own_segments, flushed.size());
  for (const auto& segment : flushed) {
    const auto docs = segment.segment->Docs();
    irs::AppendDocMaps(
      {
        .source = rows_id,
        .target = segment.segment->Id(),
        .mask = mask,
        .rank_begin = rank,
        .rank_end = rank + docs,
      },
      segment.fed_docs, w.own_maps);
    rank += docs;
    w.own_segments.push_back(segment);
  }
  CarrySegmentPatches(changes.patches, rows_id,
                      std::span{w.own_maps}.subspan(first_map));
  w.transactions.push_back(std::move(trx));
  changes.ClearBufferedRows();
  ++w.rows_generation;
}

bool Owned(const StoreWrites& w, uint64_t id) {
  return id >= OwnRowsId(w.rows_generation) ||
         absl::c_any_of(w.own_segments,
                        [&](const irs::WrittenSegment& segment) {
                          return segment.segment->Id() == id;
                        });
}

bool PassedRowConstraint(const StoreWrites& w, duckdb::idx_t oid) {
  SDB_ASSERT(w.checked_constraints_entry);
  return absl::c_any_of(
           w.checked_constraints_entry->GetConstraints(),
           [&](const auto& constraint) { return constraint->oid == oid; }) ||
         absl::c_any_of(w.pending_constraint_checks, [&](const auto& check) {
           return check.constraint.Oid() == oid;
         });
}

bool HasOwnRows(const StoreWrites& w) {
  return w.changes.HasBufferedRows() || w.piece.segment ||
         !w.own_segments.empty() || !w.changes.patches.empty();
}

bool ReadsPatchedColumn(const catalog::InvertedIndexConfig& config,
                        const SegmentPatch& patch) {
  return absl::c_any_of(patch.fields, [&](const irs::FieldPatch& field) {
    return config.ReadsColumn(field.field);
  });
}

void CheckPatchedColumns(const StoreWrites& w) {
  if (const auto config = w.store->Config();
      config &&
      absl::c_any_of(w.changes.patches, [&](const SegmentPatch& patch) {
        return ReadsPatchedColumn(*config, patch);
      })) {
    ThrowConcurrentUpdate();
  }
}

void RequireWritable(const StoreWrites& w) {
  if (!w.dropping && (w.store->Dropped() ||
                      w.store->ExclusiveClaim() == Store::Exclusive::Drop)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
      ERR_MSG("Attempting to write to table ",
              w.owner->name.GetIdentifierName(), " but another transaction ",
              w.store->Dropped() ? "dropped" : "is dropping", " it"));
  }
  if (w.table && HasOwnRows(w)) {
    w.table->RequireCurrentSchema();
  }
  if (w.version && *w.version != w.store->Version()) {
    ThrowConcurrentUpdate();
  }
  CheckPatchedColumns(w);
}

}  // namespace

void Writes::FollowVersion(const Store& store, uint64_t before) {
  auto* w = FindStoreWrites(store.GetId());
  if (!w) {
    return;
  }
  absl::MutexLock lock{&w->mutex};
  if (!w->version) {
    return;
  }
  if (*w->version != before) {
    ThrowConcurrentUpdate();
  }
  w->version = before + 1;
}

StoreWrites& Writes::EnsureStoreWrites(const std::shared_ptr<Store>& store) {
  absl::MutexLock lock{&_mutex};
  auto& w = _writes[store->GetId()];
  if (!w.store) {
    w.store = store;
    if (store->HasVersions()) {
      const auto* state = store->VersionAt(Snapshot(), _walks).state.get();
      w.pin.emplace(
        StoreWrites::Pin{.state = state, .manifest = state->manifest.get()});
      w.pinned.store(&*w.pin, std::memory_order_relaxed);
    }
    w.listed = _listed.load(std::memory_order_relaxed);
    _listed.store(&w, std::memory_order_release);
  }
  return w;
}

StoreWrites* Writes::FindStoreWrites(duckdb::idx_t store_id) const {
  for (auto* w = _listed.load(std::memory_order_acquire); w; w = w->listed) {
    if (w->store->GetId() == store_id) {
      return w;
    }
  }
  return nullptr;
}

void Writes::Adopt(StoreWrites& w, const catalog::SearchTableEntry& table) {
  w.keys = table.KeySpecs();
  AddIndexKeys(w, table);
  if (!w.checked_constraints_entry || !HasOwnRows(w)) {
    w.checked_constraints_entry = &table;
  }
  w.table = &table;
  w.owner = &table;
}

void Writes::AddIndexKeys(StoreWrites& w,
                          const catalog::SearchTableEntry& table) {
  const auto latest = Latest(table);
  for (const auto& key : w.store->Config()->constraint_keys) {
    if (absl::c_none_of(w.keys, [&](const KeySpec& spec) {
          return spec.key.field == key.field;
        })) {
      if (auto spec = IndexKeySpec(table, key, latest)) {
        w.keys.push_back(std::move(*spec));
      }
    }
  }
}

void Writes::AdoptTable(const std::shared_ptr<Store>& store,
                        const catalog::SearchTableEntry& table) {
  if (auto* w = FindStoreWrites(store->GetId())) {
    absl::MutexLock lock{&w->mutex};
    Adopt(*w, table);
  }
}

void Writes::RegisterWriter(const std::shared_ptr<Store>& store,
                            const catalog::SearchTableEntry& table) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  if (w.table != &table) {
    Adopt(w, table);
  }
  const auto refuse = [&](std::string_view activity) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
      ERR_MSG("Attempting to write to table ", table.name.GetIdentifierName(),
              " but another transaction ", activity, " it"));
  };
  if (!w.dropping && store->Dropped()) {
    refuse("dropped");
  }
  if (!w.dropping && store->ExclusiveClaim() == Store::Exclusive::Drop) {
    refuse("is dropping");
  }
}

void Writes::AddOwnSegments(const std::shared_ptr<Store>& store,
                            std::unique_ptr<irs::SegmentSession> trx,
                            std::span<const irs::WrittenSegment> flushed,
                            uint64_t version) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  if (!w.version || version < *w.version) {
    w.version = version;
  }
  w.own_segments.insert(w.own_segments.end(), flushed.begin(), flushed.end());
  w.transactions.push_back(std::move(trx));
  ++w.revision;
}

void Writes::AddInlineRows(duckdb::ClientContext& context,
                           const std::shared_ptr<Store>& store,
                           std::span<const connector::ColumnId> column_ids,
                           duckdb::Catalog& catalog,
                           std::unique_ptr<duckdb::ColumnDataCollection> rows,
                           uint64_t bytes, uint64_t flush_above) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  w.changes.AppendInsertRows(std::move(rows), bytes, column_ids, catalog);
  ++w.revision;
  if (w.changes.BufferedBytes() > flush_above ||
      w.changes.collection->Count() > irs::doc_limits::kMaxDocs) {
    FlushRows(context, w);
  }
}

void Writes::RewriteOwn(
  duckdb::ClientContext& context, const std::shared_ptr<Store>& store,
  duckdb::Catalog& catalog,
  absl::FunctionRef<void(const irs::SegmentView&,
                         connector::SearchSinkInsertBaseImpl&)>
    feed) {
  auto* found = FindStoreWrites(store->GetId());
  if (!found) {
    return;
  }
  auto& w = *found;
  {
    absl::MutexLock lock{&w.mutex};
    if (!w.changes.HasBufferedRows() && w.own_segments.empty()) {
      return;
    }
    std::vector<uint64_t> own{OwnRowsId(w.rows_generation)};
    irs::containers::ReserveMore(own, w.own_segments.size());
    for (const auto& segment : w.own_segments) {
      own.push_back(segment.segment->Id());
    }
    const auto read = store->Read(OwnOf(w));
    auto trx = std::make_unique<irs::SegmentSession>(store->Session());
    {
      const auto made =
        connector::MakeSearchTableInsertSink(*trx, *store, catalog, context);
      w.version = made.version;
      for (const auto& sub : read.Version().Segments()) {
        if (absl::c_linear_search(own, sub.Id())) {
          feed(sub, *made.sink);
        }
      }
    }
    const auto flushed = trx->Flush(/*sync=*/true);
    w.own_segments.assign(flushed.begin(), flushed.end());
    w.transactions.clear();
    w.transactions.push_back(std::move(trx));
    w.own_maps.clear();
    TakeRemovals(
      w.changes.removals,
      [&](uint64_t segment) { return absl::c_linear_search(own, segment); },
      [](const irs::DocumentMask&) {});
    std::erase_if(w.changes.patches, [&](const SegmentPatch& patch) {
      return absl::c_linear_search(own, patch.segment);
    });
    w.changes.ClearBufferedRows();
    w.changes.column_ids.clear();
    ++w.rows_generation;
    w.checked_segments = 0;
    w.buffered_keys.Clear();
    w.keyed_rows = 0;
    ++w.revision;
    w.pinned.store(nullptr, std::memory_order_relaxed);
    w.pin.reset();
  }
}

void Writes::TakePatches(
  duckdb::ClientContext& context, Store& store,
  absl::FunctionRef<bool(const SegmentPatch&)> take,
  absl::FunctionRef<void(const StoreVersion&, size_t, const irs::DocumentMask&)>
    feed) {
  auto* w = FindStoreWrites(store.GetId());
  if (!w) {
    return;
  }
  const auto& pin = EnsurePin(context, *w);
  std::vector<SegmentPatch> taken;
  {
    absl::MutexLock lock{&w->mutex};
    auto& patches = w->changes.patches;
    const auto kept =
      absl::c_stable_partition(patches, [&](const SegmentPatch& patch) {
        return Owned(*w, patch.segment) || !take(patch);
      });
    taken.assign(std::make_move_iterator(kept),
                 std::make_move_iterator(patches.end()));
    patches.erase(kept, patches.end());
  }
  const auto segments = pin.Version().Segments();
  const auto id_at = [&](size_t index) { return segments[index].Id(); };
  for (const auto& patch : ResolvePatches(*pin.state, std::move(taken))) {
    size_t index = 0;
    for (; id_at(index) != patch.segment; ++index) {
      SDB_ASSERT(index + 1 < segments.size());
    }
    feed(pin.Version(), index, PatchedDocs(patch));
  }
}

void Writes::Adopting(const std::shared_ptr<Store>& store) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  w.adopting = true;
  w.pinned.store(nullptr, std::memory_order_relaxed);
  w.pin.reset();
}

void Writes::Rebuilt(const std::shared_ptr<Store>& store,
                     std::shared_ptr<const StoreVersion> state, bool newer) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  if (state) {
    w.rebuilt = std::move(state);
  }
  w.rebuilt_newer = w.rebuilt_newer || newer;
  ++w.revision;
  w.pinned.store(nullptr, std::memory_order_relaxed);
  w.pin.reset();
}

const StoreWrites::Pin& Writes::EnsurePin(duckdb::ClientContext& context,
                                          StoreWrites& w) {
  if (const auto* pin = w.pinned.load(std::memory_order_acquire)) {
    return *pin;
  }
  absl::MutexLock lock{&w.mutex};
  if (w.pin) {
    return *w.pin;
  }
  if (w.rebuilt_newer) {
    ThrowConcurrentUpdate();
  }
  SDB_ASSERT(!w.adopting || w.rebuilt);
  const auto& table = *w.store;
  const auto* state = SnapshotState(w).get();
  if (w.store->HasIndexes() && w.changes.HasBufferedRows()) {
    FlushRows(context, w);
  }
  auto& pin = w.pin.emplace(StoreWrites::Pin{
    .state = state,
    .manifest = w.manifest ? w.manifest.get() : state->manifest.get(),
    .revision = w.revision});
  if (const auto own = OwnOf(w); HasOwn(own)) {
    pin.own = table.View(*state, own);
  }
  w.pinned.store(&pin, std::memory_order_release);
  return pin;
}

ReadView Writes::Read(duckdb::ClientContext& context, Store& store) {
  const auto& table = store;
  if (auto* w = FindStoreWrites(store.GetId())) {
    const auto& pin = EnsurePin(context, *w);
    return {
      .version = &pin.Version(),
      .state = pin.state,
      .manifest = pin.manifest,
    };
  }
  const auto& version = table.VersionAt(Snapshot(), _walks);
  return {
    .version = version.state.get(),
    .state = version.state.get(),
    .manifest = version.state->manifest.get(),
  };
}

const std::shared_ptr<const StoreVersion>& Writes::SnapshotState(
  const StoreWrites& w) {
  const auto snapshot = Snapshot();
  if (w.rebuilt && w.rebuilt->tick > snapshot) {
    return w.rebuilt;
  }
  return w.store->VersionAt(snapshot, _walks).state;
}

bool Writes::HasOwnWrites(const Store& store) {
  auto* w = FindStoreWrites(store.GetId());
  if (!w) {
    return false;
  }
  absl::MutexLock lock{&w->mutex};
  return w->rebuilt || HasOwn(OwnOf(*w));
}

Tick Writes::PlanVersion(const Store& store) {
  const auto last = store.LastWrite();
  return HasOwnWrites(store) || last > Snapshot()
           ? catalog::Transactions::Get().NextId()
           : last;
}

Tick Writes::LayoutVersion(const Store& store) {
  return HasOwnWrites(store)
           ? catalog::Transactions::Get().NextId()
           : store.VersionAt(Snapshot(), _walks).state->layout;
}

const StoreVersion& Writes::PinnedVersion(duckdb::ClientContext& context,
                                          Store& store) {
  auto* w = FindStoreWrites(store.GetId());
  SDB_ENSURE(w, "table ", store.GetId(),
             ": deletes without the reader their positions come from");
  return EnsurePin(context, *w).Version();
}

void Writes::ResetPins(bool all) noexcept {
  absl::MutexLock lock{&_mutex};
  for (auto& [store_id, w] : _writes) {
    if (all || (w.pin && w.pin->revision != w.revision)) {
      w.pinned.store(nullptr, std::memory_order_relaxed);
      w.pin.reset();
    }
  }
}

void Writes::AddRemoval(duckdb::ClientContext& context,
                        const std::shared_ptr<Store>& store,
                        irs::DocRemovalBuilder&& positions) {
  const auto& reader = PinnedVersion(context, *store);
  auto removal =
    std::move(positions).Finish(reader.Segments(), irs::On(context));
  auto& w = EnsureStoreWrites(store);
  std::vector<StoreWrites::RemovedKeys> removed;
  duckdb::StringHeap heap;
  if (const auto referencing = store->ReferencingKeys(); !referencing.empty()) {
    std::vector<KeySpec> specs;
    {
      absl::MutexLock lock{&w.mutex};
      for (const auto& reference : referencing) {
        if (const auto* spec = UniqueSpec(w, reference->referenced);
            spec && absl::c_none_of(specs, [&](const KeySpec& taken) {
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
      auto& keys =
        removed.emplace_back(StoreWrites::RemovedKeys{.field = spec.key.field});
      for (const auto& group : removal->groups) {
        if (const auto it = segments.find(group.segment);
            it != segments.end()) {
          ForEachRowKey(
            context, store->GetId(), spec, *it->second, group.docs,
            [&](std::string_view key) {
              keys.keys.push_back(heap.AddBlob(key.data(), key.size()));
            });
        }
      }
    }
  }
  absl::MutexLock lock{&w.mutex};
  for (auto& keys : removed) {
    const auto it =
      absl::c_find_if(w.removed_keys, [&](const StoreWrites::RemovedKeys& own) {
        return own.field == keys.field;
      });
    if (it == w.removed_keys.end()) {
      keys.complete = !w.removed_rows;
      w.removed_keys.push_back(std::move(keys));
    } else {
      absl::c_copy(keys.keys, std::back_inserter(it->keys));
    }
  }
  w.removed_heap.Move(heap);
  w.removed_rows = true;
  ++w.revision;
  const auto flushed_rows = [&](uint64_t id) {
    return id > OwnRowsId(w.rows_generation);
  };
  if (absl::c_any_of(removal->groups, [&](const auto& group) {
        return flushed_rows(group.segment);
      })) {
    irs::containers::FlatHashMap<uint64_t, irs::DocumentMaskBuilder> mapped;
    for (const auto& group : removal->groups) {
      if (!flushed_rows(group.segment)) {
        mapped[group.segment].Merge(group.docs);
        continue;
      }
      irs::MapDocs(irs::MapsOf(w.own_maps, group.segment), group.docs,
                   [&](const irs::DocMap& map) -> irs::DocumentMaskBuilder& {
                     return mapped[map.target];
                   });
    }
    auto translated = std::make_shared<irs::DocRemoval>();
    for (auto& [id, docs] : mapped) {
      if (!docs.Empty()) {
        translated->groups.push_back({.segment = id,
                                      .docs = std::move(docs).Finish(
                                        irs::DocumentMaskBuilder::kCanonical)});
      }
    }
    removal = std::move(translated);
  }
  if (!removal->groups.empty()) {
    AddChanged(w, Snapshot(), removal);
    w.changes.removals.push_back(std::move(removal));
  }
}

void Writes::AddPatches(const std::shared_ptr<Store>& store,
                        std::vector<SegmentPatch>&& patches) {
  auto& w = EnsureStoreWrites(store);
  std::vector<irs::DocumentMask> patched;
  patched.reserve(patches.size());
  for (const auto& patch : patches) {
    patched.push_back(PatchedDocs(patch));
  }
  absl::MutexLock lock{&w.mutex};
  ++w.revision;
  const auto rows_id = OwnRowsId(w.rows_generation);
  auto changed = std::make_shared<irs::DocRemoval>();
  changed->groups.reserve(patches.size());
  for (size_t p = 0; p != patches.size(); ++p) {
    auto& patch = patches[p];
    if (patch.segment < rows_id) {
      auto& group = changed->groups.emplace_back(irs::DocRemoval::Group{
        .segment = patch.segment,
        .docs = std::move(patched[p]),
      });
      if (patch.same_rows) {
        patch.rows = {
          std::shared_ptr<const irs::DocumentMask>{changed, &group.docs}};
      }
    }
    std::vector<SegmentPatch> added;
    added.push_back(std::move(patch));
    if (added.front().segment > rows_id) {
      CarrySegmentPatches(added, added.front().segment, w.own_maps);
    }
    MergeSegmentPatches(w.changes.patches, std::move(added));
  }
  if (!changed->groups.empty()) {
    AddChanged(w, Snapshot(), std::move(changed));
  }
}

void Writes::CheckChanged(const StoreWrites& w,
                          std::span<const StoreWrites::ChangedRows> changed) {
  for (const auto& [snapshot, rows] : changed) {
    for (const auto& removal : rows) {
      if (const auto tick = w.store->Conflict(*removal, snapshot)) {
        _conflict = std::max(_conflict, tick);
        ThrowConcurrentUpdate();
      }
    }
  }
}

void Writes::ThrowDuplicateOrConflict(duckdb::ClientContext& context,
                                      const duckdb::RoleAccess& role,
                                      const StoreWrites& w, const KeySpec& spec,
                                      std::string_view key, bool upsert) {
  CheckChanged(w, w.changed);
  if (upsert) {
    const auto& table = *w.store;
    const auto committed = [&](std::shared_ptr<const StoreVersion> state) {
      const LiveSegments live{std::move(state), w.changes.removals};
      KeyProbe probe{spec.key.field};
      probe.AddLive(live);
      return probe.Exists(key);
    };
    if (committed(table.State()) &&
        !committed(table.VersionAt(Snapshot(), _walks).state)) {
      ThrowConcurrentUpdate();
    }
  }
  ThrowDuplicate(context, role, *w.table, spec, key);
}

void Writes::CheckConflicts(const Store& store) {
  if (const auto* w = FindStoreWrites(store.GetId())) {
    absl::MutexLock lock{&w->mutex};
    if (!w->changed.empty() && w->changed.back().snapshot == Snapshot()) {
      CheckChanged(*w, std::span{w->changed}.last(1));
    }
  }
}

void Writes::AddSearchTruncate(duckdb::ClientContext& context,
                               const std::shared_ptr<Store>& store) {
  auto& w = EnsureStoreWrites(store);
  const auto& visible = *EnsurePin(context, w).state;
  irs::DocRemovalBuilder all;
  const auto segments = visible.Segments();
  for (uint32_t i = 0; i < segments.size(); ++i) {
    const auto& segment = segments[i];
    auto& docs = all.Group(i);
    docs.AddRange(irs::doc_limits::kMin, segment.Docs());
    if (const auto* deleted = segment.Deleted()) {
      docs.Subtract(*deleted);
    }
  }
  auto removal = std::move(all).Finish(segments);
  absl::MutexLock lock{&w.mutex};
  w.transactions.clear();
  w.own_segments.clear();
  w.own_maps.clear();
  w.checked_segments = 0;
  ++w.rows_generation;
  if (!removal->groups.empty()) {
    AddChanged(w, Snapshot(), removal);
  }
  w.changes.AppendTruncate(std::move(removal));
  ++w.revision;
}

void Writes::ClaimExclusive(const std::shared_ptr<Store>& store,
                            Store::Exclusive kind) {
  SDB_ASSERT(kind == Store::Exclusive::Drop);
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  w.dropping = true;
}

void Writes::RegisterIndex(const std::shared_ptr<Store>& store,
                           const duckdb::CatalogEntry& index) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  w.owner = &index;
}

void Writes::SetManifest(const std::shared_ptr<Store>& store,
                         std::shared_ptr<const FileManifest> manifest) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  w.manifest = std::move(manifest);
  ++w.revision;
  w.pinned.store(nullptr, std::memory_order_relaxed);
  w.pin.reset();
}

namespace {

KeyProbe::Segment OwnSegmentSource(const irs::WrittenSegment& segment,
                                   const LiveSegments& live) {
  const auto id = segment.segment->Id();
  return {.id = id, .sub = segment.View(), .removed = live.Removed(id)};
}

// The rows of `w` that are not committed yet: its own segments, and the rows
// it buffers or, once its commit is prepared, sealed into its piece.
void AddOwnRows(KeyProbe& probe, const StoreWrites& w,
                const LiveSegments& live) {
  for (const auto& segment : w.own_segments) {
    probe.Add(OwnSegmentSource(segment, live));
  }
  if (w.prepared) {
    if (w.piece.segment) {
      probe.Add(OwnSegmentSource(w.piece, live));
    }
    return;
  }
  if (w.keyed_rows != 0 && w.keyed_generation == w.rows_generation) {
    const auto rows_id = OwnRowsId(w.rows_generation);
    probe.Add(KeyProbe::Hot{.id = rows_id,
                            .keys = &w.buffered_keys,
                            .docs = static_cast<irs::doc_id_t>(w.keyed_rows),
                            .removed = live.Removed(rows_id)});
  }
}

class LockedWrites {
 public:
  LockedWrites(irs::containers::NodeHashMap<duckdb::idx_t, StoreWrites>& writes,
               const StoreWrites& own) ABSL_NO_THREAD_SAFETY_ANALYSIS
    : _own{&own} {
    _locked.reserve(writes.size());
    for (auto& [store_id, w] : writes) {
      _locked.push_back({.store_id = store_id, .writes = &w});
    }
    absl::c_sort(_locked, [](const Locked& lhs, const Locked& rhs) {
      return lhs.store_id < rhs.store_id;
    });
    for (const auto& locked : _locked) {
      if (locked.writes == _own) {
        locked.writes->mutex.Lock();
      } else {
        locked.writes->mutex.ReaderLock();
      }
    }
  }

  ~LockedWrites() ABSL_NO_THREAD_SAFETY_ANALYSIS {
    for (auto it = _locked.rbegin(); it != _locked.rend(); ++it) {
      if (it->writes == _own) {
        it->writes->mutex.Unlock();
      } else {
        it->writes->mutex.ReaderUnlock();
      }
    }
  }

  LockedWrites(const LockedWrites&) = delete;
  LockedWrites& operator=(const LockedWrites&) = delete;

 private:
  struct Locked {
    duckdb::idx_t store_id = 0;
    StoreWrites* writes = nullptr;
  };

  const StoreWrites* _own;
  std::vector<Locked> _locked;
};

// The rows of a table holding keys, as one transaction sees them: the latest
// committed rows but the ones it removed, and the rows it wrote.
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

// The keys of the rows of `w` under `field` that are not committed yet.
std::vector<duckdb::string_t> OwnKeys(const StoreWrites& w, irs::field_id field,
                                      const LiveSegments& live,
                                      duckdb::StringHeap& heap) {
  std::vector<duckdb::string_t> keys;
  std::vector<KeyProbe::Segment> segments;
  segments.reserve(w.own_segments.size() + 1);
  for (const auto& segment : w.own_segments) {
    segments.push_back(OwnSegmentSource(segment, live));
  }
  if (w.piece.segment) {
    segments.push_back(OwnSegmentSource(w.piece, live));
  }
  ForEachSegmentKey(segments, field, [&](std::string_view key, size_t) {
    keys.push_back(heap.AddBlob(key.data(), key.size()));
    return true;
  });
  return keys;
}

void CheckVerifiedKeys(duckdb::ClientContext& context, const StoreWrites& w,
                       absl::FunctionRef<bool(const KeySpec&)> enforced) {
  if (w.verified_keys.empty()) {
    return;
  }
  const LiveSegments now{w.store->State(), w.changes.removals};
  for (const auto& verified : w.verified_keys) {
    if (verified.state == now.State() || !enforced(verified.spec)) {
      continue;
    }
    const LiveSegments seen{verified.state, {}};
    const auto added = [&](uint64_t id) { return !seen.Find(id); };
    std::vector<KeyProbe::Segment> segments;
    for (const auto& live_segment : now.Segments()) {
      if (added(live_segment.segment->Id())) {
        segments.push_back({
          .id = live_segment.segment->Id(),
          .sub = *live_segment.segment,
          .removed = live_segment.removed,
        });
      }
    }
    if (segments.empty()) {
      continue;
    }
    KeyProbe existing{verified.spec.key.field};
    existing.AddLive(now, added);
    AddOwnRows(existing, w, now);
    if (auto duplicate =
          FindDuplicate(context, verified.spec, segments, {}, existing)) {
      ThrowNotUnique(context, *verified.table, verified.spec, duplicate->key);
    }
  }
}

}  // namespace

bool Writes::StillDeclared(
  const StoreWrites::PendingConstraintCheck& check) const {
  const auto& table = *check.table;
  const auto* current = dynamic_cast<const catalog::SearchTableEntry*>(
    table.catalog.Cast<catalog::BaseCatalog>()
      .FindRelation(Latest(table), table.oid)
      .get());
  return current &&
         absl::c_any_of(current->GetConstraints(), [&](const auto& constraint) {
           return constraint->oid == check.constraint.Oid();
         });
}

StoreWrites* Writes::Related(const Store& store, StoreWrites& w) {
  if (w.store.get() == &store) {
    return &w;
  }
  const auto it = _writes.find(store.GetId());
  return it == _writes.end() ? nullptr : &it->second;
}

void Writes::CheckReferences(duckdb::ClientContext& context,
                             const duckdb::RoleAccess& role, StoreWrites& w,
                             const KeySpec& spec,
                             std::span<const duckdb::string_t> keys) {
  const auto* parent = ReferencedTable(*w.table, spec, Latest(*w.table));
  if (!parent || spec.referenced_field == 0) {
    ThrowMissingReference(context, role, *w.table, parent, spec,
                          keys.front().AsView());
  }
  const auto& store = *parent->Storage();
  const TableRows rows{store, Related(store, w)};
  auto probe = rows.Probe(spec.referenced_field);
  for (const auto& key : keys) {
    if (!probe.Exists(key.AsView())) {
      ThrowMissingReference(context, role, *w.table, parent, spec,
                            key.AsView());
    }
  }
  w.related_checked.try_emplace(store.GetId(), rows.Live().State());
}

void Writes::CheckRemovedKeys(duckdb::ClientContext& context,
                              const duckdb::RoleAccess& role, StoreWrites& w,
                              bool commit) {
  if (w.removed_keys.empty()) {
    return;
  }
  const auto referencing = w.store->ReferencingKeys();
  const auto latest = Latest(*w.table);
  std::optional<TableRows> own;
  for (auto& removed : w.removed_keys) {
    const auto* unique = UniqueSpec(w, removed.field);
    const auto children =
      unique ? LiveReferencing(*w.table, referencing, removed.field, latest)
             : std::vector<ReferencingKey>{};
    std::vector<duckdb::string_t> keys;
    for (auto& child : children) {
      const auto& store = *child.table->Storage();
      const auto changed = [&] {
        const auto it = w.related_checked.find(store.GetId());
        return it == w.related_checked.end() || it->second != store.State();
      };
      const size_t begin = commit && changed() ? 0 : removed.checked;
      if (begin == removed.keys.size()) {
        continue;
      }
      keys.assign(removed.keys.begin() + begin, removed.keys.end());
      absl::c_sort(keys);
      keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
      const TableRows rows{store, Related(store, w)};
      auto probe = rows.Probe(child.spec->key.field);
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
          ThrowStillReferenced(context, role, *w.table, *unique, child,
                               key.AsView());
        }
      }
      w.related_checked.try_emplace(store.GetId(), rows.Live().State());
    }
    removed.checked = removed.keys.size();
  }
}

void Writes::CheckKeys(duckdb::ClientContext& context, const Store& store,
                       KeyConflict conflict, const ConflictArbiter* arbiter) {
  absl::MutexLock all{&_mutex};
  const auto found = _writes.find(store.GetId());
  if (found == _writes.end()) {
    return;
  }
  auto& w = found->second;
  {
    absl::ReaderMutexLock lock{&w.mutex};
    if (!w.table || (w.keys.empty() && w.removed_keys.empty())) {
      return;
    }
  }
  const LockedWrites locked{_writes, w};
  const auto& role = duckdb::Role(context);
  w.writer = !w.writer || *w.writer == context.security.current_role_id
               ? context.security.current_role_id
               : duckdb::ACL_ID_PUBLIC;
  if (w.keyed_generation != w.rows_generation) {
    w.buffered_keys.Clear();
    w.keyed_rows = 0;
    w.keyed_generation = w.rows_generation;
  }
  const bool checks_all = w.keyed_rows == 0 && w.checked_segments == 0;
  const bool replica =
    duckdb::GetReplicationRole(context) == duckdb::ReplicationRole::REPLICA;
  duckdb::StringHeap heap;
  std::vector<std::vector<duckdb::string_t>> fresh(w.keys.size());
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
    encoders.reserve(w.keys.size());
    for (const auto& spec : w.keys) {
      encoders.emplace_back(context, w.store->GetId(), spec.key);
    }
    duckdb::ColumnDataScanState scan;
    collection.InitializeScan(scan);
    duckdb::DataChunk chunk;
    collection.InitializeScanChunk(scan, chunk);
    for (bool more = collection.Seek(w.keyed_rows, scan, chunk); more;
         more = collection.Scan(scan, chunk)) {
      const auto first = scan.current_row_index;
      for (size_t spec = 0; spec != w.keys.size(); ++spec) {
        auto& keys = w.keys[spec].kind == KeyKind::Reference && !replica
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
              {.field = w.keys[spec].key.field, .key = stored, .doc = doc});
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
  for (size_t spec = 0; spec != w.keys.size(); ++spec) {
    const auto& key_spec = w.keys[spec];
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
  if (w.statement_references.size() < w.keys.size()) {
    w.statement_references.resize(w.keys.size());
  }
  for (size_t spec = 0; spec != w.keys.size(); ++spec) {
    const auto& key_spec = w.keys[spec];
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
  for (auto& [store_id, w] : _writes) {
    if (!w.table) {
      continue;
    }
    const LockedWrites locked{_writes, w};
    const auto& role = duckdb::Role(context);
    for (size_t spec = 0; spec != w.statement_references.size(); ++spec) {
      auto& keys = w.statement_references[spec];
      if (keys.empty()) {
        continue;
      }
      absl::c_sort(keys);
      keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
      CheckReferences(context, role, w, w.keys[spec], keys);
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

ConflictArbiter::ConflictArbiter(duckdb::ClientContext& context,
                                 const StoreWrites& w,
                                 const StoreVersion& reader,
                                 std::span<const irs::field_id> fields)
  : _context{context}, _w{w} {
  _arbiters.reserve(fields.size());
  for (const auto& spec : w.keys) {
    if (spec.kind != KeyKind::Unique ||
        !absl::c_linear_search(fields, spec.key.field)) {
      continue;
    }
    auto& arbiter = _arbiters.emplace_back(Arbiter{
      .field = spec.key.field,
      .key = spec.key,
      .held = KeyProbe{spec.key.field},
      .proposed = std::make_unique<ProposedKeys>(),
    });
    arbiter.key.types = {spec.types.begin(), spec.types.end()};
    reader.Open();
    for (uint32_t i = 0; i < reader.Segments().size(); ++i) {
      arbiter.held.Add({.id = i, .sub = reader.Segments()[i]});
    }
  }
  for (const auto& segment : reader.Segments()) {
    _probed.insert(segment.Id());
  }
  if (w.keyed_rows == 0 || w.keyed_generation != w.rows_generation) {
    return;
  }
  const auto rows_id = OwnRowsId(w.rows_generation);
  for (uint32_t i = 0; i < reader.Segments().size(); ++i) {
    if (reader.Segments()[i].Id() == rows_id) {
      _own.emplace(OwnRows{
        .index = i,
        .docs = static_cast<irs::doc_id_t>(w.keyed_rows),
        .removed = reader.Segments()[i].Deleted(),
        .generation = w.keyed_generation,
      });
      return;
    }
  }
}

const ProposedKeys* ConflictArbiter::Proposed(irs::field_id field) const {
  const auto it = absl::c_find_if(
    _arbiters, [&](const Arbiter& arbiter) { return arbiter.field == field; });
  return it == _arbiters.end() ? nullptr : it->proposed.get();
}

void ConflictArbiter::Encode(duckdb::DataChunk& chunk,
                             std::span<const connector::ColumnId> column_ids,
                             Scratch& scratch) const {
  const auto count = chunk.size();
  const auto width = _arbiters.size();
  if (scratch.encoders.empty()) {
    scratch.encoders.reserve(width);
    for (const auto& arbiter : _arbiters) {
      scratch.encoders.emplace_back(_context, _w.store->GetId(), arbiter.key);
    }
  }
  scratch.keys.assign(count * width, {});
  scratch.hashes.resize(count * width);
  for (size_t a = 0; a != width; ++a) {
    const auto values =
      scratch.encoders[a].Encode(chunk, column_ids).Values<duckdb::string_t>();
    for (duckdb::idx_t row = 0; row != count; ++row) {
      if (const auto entry = values[row]; entry.IsValid()) {
        const auto& value = entry.GetValue();
        const auto key = value.AsView();
        scratch.keys[row * width + a] = key;
        scratch.hashes[row * width + a] = absl::HashOf(key);
      }
    }
  }
}

void ConflictArbiter::ForEachHolder(
  Scratch& scratch, duckdb::idx_t count,
  absl::FunctionRef<void(duckdb::idx_t row, const KeyHolder& holder)> visit)
  const {
  std::optional<absl::ReaderMutexLock> lock;
  bool own = false;
  if (_own) {
    lock.emplace(&_w.mutex);
    own = _w.keyed_generation == _own->generation;
  }
  const auto width = _arbiters.size();
  std::bitset<STANDARD_VECTOR_SIZE> found;
  auto& rows = scratch.rows;
  auto& sorted = scratch.sorted;
  for (size_t a = 0; a != width; ++a) {
    const auto& arbiter = _arbiters[a];
    rows.clear();
    for (duckdb::idx_t row = 0; row != count; ++row) {
      if (const auto key = scratch.keys[row * width + a];
          !found[row] && key.data()) {
        rows.emplace_back(key, row);
      }
    }
    absl::c_sort(rows);
    sorted.clear();
    irs::containers::ReserveMore(sorted, rows.size());
    for (const auto& [key, row] : rows) {
      sorted.push_back(key);
    }
    arbiter.held.ForEachSorted(
      sorted, scratch.rest, [&](size_t i, const KeyHolder& holder) {
        if (const auto row = rows[i].second; !found[row]) {
          found.set(row);
          visit(row, holder);
        }
      });
    if (!own) {
      continue;
    }
    for (const auto& [key, row] : rows) {
      if (found[row]) {
        continue;
      }
      _w.buffered_keys.ForEach(arbiter.field, key, [&](irs::doc_id_t doc) {
        if (doc >= _own->docs ||
            (_own->removed && _own->removed->Contains(doc))) {
          return true;
        }
        found.set(row);
        visit(row, KeyHolder{.segment = _own->index, .doc = doc});
        return false;
      });
    }
  }
}

bool ProposedKeys::Shard::Insert(std::string_view key, size_t hash) {
  const auto [it, inserted] = keys.insert({
    .key = duckdb::string_t{key},
    .hash = hash,
  });
  if (inserted) {
    absl::Cleanup erase = [&] ABSL_NO_THREAD_SAFETY_ANALYSIS {
      keys.erase(it);
    };
    it->key = heap.AddBlob(key.data(), key.size());
    std::move(erase).Cancel();
  }
  return inserted;
}

bool ProposedKeys::Contains(const HashedKey& key) const {
  const auto& shard = _shards[ShardIndex(key.hash)];
  absl::ReaderMutexLock lock{&shard.mutex};
  return shard.keys.contains(key);
}

bool ConflictArbiter::Propose(const Scratch& scratch, duckdb::idx_t row) {
  const auto width = _arbiters.size();
  absl::InlinedVector<ProposedKeys::Shard*, 4> shards;
  for (size_t a = 0; a != width; ++a) {
    if (const auto at = row * width + a; scratch.keys[at].data()) {
      shards.push_back(&_arbiters[a].proposed->Of(scratch.hashes[at]));
    }
  }
  absl::c_sort(shards);
  shards.erase(std::ranges::unique(shards).begin(), shards.end());
  for (auto* shard : shards) {
    shard->mutex.lock();
  }
  absl::Cleanup unlock = [&] ABSL_NO_THREAD_SAFETY_ANALYSIS {
    for (auto* shard : shards) {
      shard->mutex.unlock();
    }
  };
  for (size_t a = 0; a != width; ++a) {
    const auto at = row * width + a;
    const auto key = scratch.keys[at];
    if (key.data() && _arbiters[a]
                        .proposed->Of(scratch.hashes[at])
                        .keys.contains(HashedKey{
                          .key = duckdb::string_t{key},
                          .hash = scratch.hashes[at],
                        })) {
      return false;
    }
  }
  for (size_t a = 0; a != width; ++a) {
    if (const auto at = row * width + a; scratch.keys[at].data()) {
      _arbiters[a]
        .proposed->Of(scratch.hashes[at])
        .Insert(scratch.keys[at], scratch.hashes[at]);
    }
  }
  return true;
}

void ConflictArbiter::ProposeByShard(
  Scratch& scratch, size_t arbiter,
  const std::bitset<STANDARD_VECTOR_SIZE>& skip, duckdb::idx_t count,
  absl::FunctionRef<void(duckdb::idx_t row, bool inserted)> proposed) {
  const auto width = _arbiters.size();
  const auto proposes = [&](duckdb::idx_t row) {
    return !skip[row] && scratch.keys[row * width + arbiter].data();
  };
  const auto shard_of = [&](duckdb::idx_t row) {
    return ProposedKeys::ShardIndex(scratch.hashes[row * width + arbiter]);
  };
  std::array<uint32_t, ProposedKeys::kShards + 1> starts{};
  for (duckdb::idx_t row = 0; row != count; ++row) {
    if (proposes(row)) {
      ++starts[shard_of(row) + 1];
    }
  }
  for (size_t s = 1; s != starts.size(); ++s) {
    starts[s] += starts[s - 1];
  }
  auto& rows = scratch.by_shard;
  rows.resize(starts.back());
  auto next = starts;
  for (duckdb::idx_t row = 0; row != count; ++row) {
    if (proposes(row)) {
      rows[next[shard_of(row)]++] = static_cast<uint16_t>(row);
    }
  }
  auto& keys = *_arbiters[arbiter].proposed;
  for (size_t s = 0; s != ProposedKeys::kShards; ++s) {
    if (starts[s] == starts[s + 1]) {
      continue;
    }
    auto& shard = keys.At(s);
    absl::MutexLock lock{&shard.mutex};
    for (auto i = starts[s]; i != starts[s + 1]; ++i) {
      const auto at = rows[i] * width + arbiter;
      proposed(rows[i], shard.Insert(scratch.keys[at], scratch.hashes[at]));
    }
  }
}

duckdb::idx_t ConflictArbiter::Admit(
  duckdb::DataChunk& chunk, std::span<const connector::ColumnId> column_ids,
  duckdb::SelectionVector& kept, Scratch& scratch) {
  const auto count = chunk.size();
  Encode(chunk, column_ids, scratch);
  std::bitset<STANDARD_VECTOR_SIZE> held;
  ForEachHolder(scratch, count,
                [&](duckdb::idx_t row, const KeyHolder&) { held.set(row); });
  std::bitset<STANDARD_VECTOR_SIZE> admit;
  if (_arbiters.size() == 1) {
    for (duckdb::idx_t row = 0; row != count; ++row) {
      admit[row] = !held[row] && !scratch.keys[row].data();
    }
    ProposeByShard(
      scratch, 0, held, count,
      [&](duckdb::idx_t row, bool inserted) { admit[row] = inserted; });
  } else {
    for (duckdb::idx_t row = 0; row != count; ++row) {
      admit[row] = !held[row] && Propose(scratch, row);
    }
  }
  duckdb::idx_t admitted = 0;
  for (duckdb::idx_t row = 0; row != count; ++row) {
    if (admit[row]) {
      kept.set_index(admitted++, row);
    }
  }
  return admitted;
}

void ConflictArbiter::Replace(
  duckdb::DataChunk& chunk, std::span<const connector::ColumnId> column_ids,
  absl::FunctionRef<void(duckdb::idx_t row, const KeyHolder& holder)> replaced,
  Scratch& scratch) {
  const auto count = chunk.size();
  Encode(chunk, column_ids, scratch);
  auto& holders = scratch.holders;
  holders.clear();
  ForEachHolder(scratch, count,
                [&](duckdb::idx_t row, const KeyHolder& holder) {
                  holders.emplace_back(row, holder);
                });
  for (size_t a = 0; a != _arbiters.size(); ++a) {
    ProposeByShard(scratch, a, {}, count, [](duckdb::idx_t, bool inserted) {
      if (!inserted) {
        ThrowProposedTwice();
      }
    });
  }
  for (const auto& [row, holder] : holders) {
    replaced(row, holder);
  }
}

std::shared_ptr<const StoreVersion> Writes::VerifyAllReferences(
  duckdb::ClientContext& context, const duckdb::RoleAccess& role,
  const catalog::SearchTableEntry& table, const KeySpec& spec) {
  const auto* parent = ReferencedTable(table, spec, Latest(table));
  const auto own = _writes.find(table.Storage()->GetId());
  const auto read = table.Storage()->Read(
    own == _writes.end() ? OwnWrites{} : OwnOf(own->second));
  std::vector<KeyProbe::Segment> segments;
  segments.reserve(read.Version().Segments().size());
  for (const auto& segment : read.Version().Segments()) {
    segments.push_back({.sub = segment});
  }
  if (!parent || spec.referenced_field == 0) {
    ForEachSegmentKey(
      segments, spec.key.field, [&](std::string_view key, size_t) -> bool {
        ThrowMissingReference(context, role, table, parent, spec, key);
      });
    return {};
  }
  const auto& store = *parent->Storage();
  const auto it = _writes.find(store.GetId());
  const auto* related = it == _writes.end() ? nullptr : &it->second;
  std::optional<absl::ReaderMutexLock> lock;
  if (related) {
    lock.emplace(&related->mutex);
  }
  const TableRows rows{store, related};
  auto probe = rows.Probe(spec.referenced_field);
  ForEachSegmentKey(
    segments, spec.key.field, [&](std::string_view key, size_t) {
      if (!probe.Exists(key)) {
        ThrowMissingReference(context, role, table, parent, spec, key);
      }
      return true;
    });
  return rows.Live().State();
}

void Writes::VerifyReferences(duckdb::ClientContext& context,
                              const catalog::SearchTableEntry& table,
                              const KeySpec& spec) {
  absl::MutexLock all{&_mutex};
  auto referenced =
    VerifyAllReferences(context, duckdb::Role(context), table, spec);
  _reference_checks.push_back({.table = &table,
                               .spec = spec,
                               .referenced = std::move(referenced),
                               .role = context.security.current_role_id});
}

void Writes::VerifyUniqueKey(duckdb::ClientContext& context,
                             const catalog::SearchTableEntry& table,
                             const KeySpec& spec) {
  const auto& store = table.Storage();
  auto read = LatestView(context, *store);
  std::vector<KeyProbe::Segment> segments;
  segments.reserve(read.Version().Segments().size());
  for (const auto& segment : read.Version().Segments()) {
    segments.push_back({.sub = segment});
  }
  ForEachSegmentKey(segments, spec.key.field,
                    [&](std::string_view key, size_t rows) {
                      if (rows > 1) {
                        ThrowNotUnique(context, table, spec, key);
                      }
                      return true;
                    });
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  w.verified_keys.push_back(
    {.spec = spec, .state = std::move(read.state), .table = &table});
}

void Writes::AddPendingCheck(const catalog::SearchTableEntry& table,
                             RowConstraint constraint) {
  auto& w = EnsureStoreWrites(table.Storage());
  absl::MutexLock lock{&w.mutex};
  w.pending_constraint_checks.push_back({.constraint = std::move(constraint),
                                         .table = &table,
                                         .checked_version = SnapshotState(w)});
}

bool Writes::HasPendingChecks() const {
  for (const auto& [store_id, w] : _writes) {
    absl::MutexLock lock{&w.mutex};
    if (!w.pending_constraint_checks.empty()) {
      return true;
    }
  }
  return false;
}

void Writes::ForEachPendingCheck(
  absl::FunctionRef<void(const StoreWrites::PendingConstraintCheck&)> visit)
  const {
  for (const auto& [store_id, w] : _writes) {
    absl::MutexLock lock{&w.mutex};
    for (const auto& check : w.pending_constraint_checks) {
      visit(check);
    }
  }
}

std::unique_ptr<const StoreVersion> Writes::UncheckedPart(
  const Store& store, const StoreRead& read) const {
  using EntriesById = irs::containers::FlatHashMap<uint64_t, const StoreEntry*>;
  const auto entries_by_id = [](const StoreVersion& version) {
    EntriesById entries;
    for (const auto& entry : version.entries) {
      entries.emplace(entry->Id(), entry.get());
    }
    return entries;
  };
  std::vector<EntriesById> checked_entries_per_check;
  if (const auto* w = FindStoreWrites(store.GetId())) {
    absl::MutexLock lock{&w->mutex};
    for (const auto& check : w->pending_constraint_checks) {
      checked_entries_per_check.push_back(
        entries_by_id(*check.checked_version));
    }
  }
  // A segment changed in place keeps its id, but its rows are new.
  const auto is_unchecked = [&](const StoreEntry& now) {
    return absl::c_any_of(checked_entries_per_check,
                          [&](const EntriesById& checked_entries) {
                            const auto then = checked_entries.find(now.Id());
                            return then == checked_entries.end() ||
                                   then->second->patches != now.patches;
                          });
  };
  auto unchecked = std::make_unique<StoreVersion>(read.Version());
  std::erase_if(unchecked->entries,
                [&](const auto& entry) { return !is_unchecked(*entry); });
  unchecked->SealView();
  return unchecked;
}

void Writes::MarkCheckedUpTo(const Store& store,
                             std::shared_ptr<const StoreVersion> version) {
  auto* w = FindStoreWrites(store.GetId());
  if (!w) {
    return;
  }
  absl::MutexLock lock{&w->mutex};
  for (auto& check : w->pending_constraint_checks) {
    check.checked_version = version;
  }
}

void Writes::RequireNoWritesSinceChecks(const StoreWrites& w) const {
  if (w.pending_constraint_checks.empty() || w.dropping) {
    return;
  }
  // The COMMIT's checks read the tables closed to other commits; a write
  // after them means the commit went around them.
  for (const auto& check : w.pending_constraint_checks) {
    if (StillDeclared(check) &&
        w.store->LastWrite() > check.checked_version->tick) {
      ThrowConcurrentUpdate();
    }
  }
}

const catalog::SearchTableEntry* Writes::UncheckedConstraintsEntry(
  const StoreWrites& w) const {
  if (!w.table || !HasOwnRows(w)) {
    return nullptr;
  }
  const auto* latest = dynamic_cast<const catalog::SearchTableEntry*>(
    w.table->catalog.Cast<catalog::BaseCatalog>()
      .FindRelation(Latest(*w.table), w.table->oid)
      .get());
  if (!latest ||
      absl::c_all_of(latest->GetConstraints(), [&](const auto& constraint) {
        return !IsRowConstraint(*constraint) ||
               PassedRowConstraint(w, constraint->oid);
      })) {
    return nullptr;
  }
  return latest;
}

void Writes::CatchUpRows(duckdb::ClientContext& context) {
  for (auto& [store_id, w] : _writes) {
    if (w.prepared) {
      CatchUpRows(context, w);
    }
  }
}

void Writes::CatchUpRows(duckdb::ClientContext& context, StoreWrites& w) {
  const auto* latest = UncheckedConstraintsEntry(w);
  if (!latest) {
    return;
  }
  // This transaction's rows over the latest version: its segments and piece
  // whole, and the rows it changed in place in the others.
  const auto latest_version = w.store->State();
  std::vector<irs::WrittenSegment> written_segments{w.own_segments.begin(),
                                                    w.own_segments.end()};
  if (w.piece.segment) {
    written_segments.push_back(w.piece);
  }
  const auto own_patches =
    ResolvePatches(*latest_version, std::vector{w.changes.patches});
  auto own_writes = OwnOf(w);
  own_writes.segments = written_segments;
  own_writes.patches = own_patches;
  const auto own_view = w.store->View(*latest_version, own_writes);
  own_view->Open();
  std::vector<
    std::pair<const irs::SegmentView*, std::optional<irs::DocumentMask>>>
    rows_to_check;
  for (const auto& segment : own_view->Segments()) {
    const auto id = segment.Id();
    if (absl::c_any_of(written_segments,
                       [&](const irs::WrittenSegment& written) {
                         return written.segment->Id() == id;
                       })) {
      rows_to_check.emplace_back(&segment, std::nullopt);
    } else if (const auto patch =
                 absl::c_find_if(own_patches,
                                 [&](const SegmentPatch& patch) {
                                   return patch.segment == id;
                                 });
               patch != own_patches.end()) {
      rows_to_check.emplace_back(&segment, PatchedDocs(*patch));
    }
  }
  for (const auto& row : BindRowConstraints(context, *latest)) {
    if (PassedRowConstraint(w, row.Oid())) {
      continue;
    }
    irs::On(context)(rows_to_check.size(), [&](size_t i) {
      const auto& [segment, selected] = rows_to_check[i];
      ScanConstrainedRows(context, row, *segment,
                          selected ? &*selected : nullptr,
                          [&](duckdb::DataChunk& chunk) {
                            duckdb::TableCatalogEntry::VerifyRowConstraint(
                              context, row.Table(), row.Bound(), chunk);
                          });
    });
  }
  w.checked_constraints_entry = latest;
}

void Writes::CatchUpKeys(duckdb::ClientContext& context, StoreWrites& w) {
  if (!w.table) {
    return;
  }
  const auto known = w.keys.size();
  AddIndexKeys(w, *w.table);
  if (w.keys.empty() && !w.removed_rows && !w.changes.truncate) {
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
  if (HasUniqueKeys(w) && (!w.own_segments.empty() || w.piece.segment)) {
    std::vector<KeyProbe::Segment> segments;
    segments.reserve(w.own_segments.size() + 1);
    for (const auto& segment : w.own_segments) {
      segments.push_back(OwnSegmentSource(segment, now()));
    }
    if (w.piece.segment) {
      segments.push_back(OwnSegmentSource(w.piece, now()));
    }
    for (size_t i = 0; i != w.keys.size(); ++i) {
      const auto& spec = w.keys[i];
      if (spec.kind != KeyKind::Unique) {
        continue;
      }
      KeyProbe fresh{spec.key.field};
      fresh.AddLive(now(), w.checked && !spec.deferred && i < known
                             ? &*w.checked
                             : nullptr);
      if (fresh.Empty() && !spec.deferred && i < known) {
        continue;
      }
      if (auto duplicate = FindDuplicate(context, spec, segments, {}, fresh)) {
        ThrowDuplicateOrConflict(context, role, w, spec, duplicate->key,
                                 w.merge_inserted);
      }
    }
  }
  const auto latest = Latest(*w.table);
  const bool replica =
    duckdb::GetReplicationRole(context) == duckdb::ReplicationRole::REPLICA;
  for (const auto& spec : w.keys) {
    if (replica || spec.kind != KeyKind::Reference) {
      continue;
    }
    const auto* parent = ReferencedTable(*w.table, spec, latest);
    if (parent) {
      const auto& store = *parent->Storage();
      const auto it = w.related_checked.find(store.GetId());
      if (it != w.related_checked.end() && it->second == store.State()) {
        continue;
      }
    }
    duckdb::StringHeap heap;
    const auto keys = OwnKeys(w, spec.key.field, now(), heap);
    if (keys.empty()) {
      continue;
    }
    if (parent) {
      w.related_checked.erase(parent->Storage()->GetId());
    }
    CheckReferences(context, role, w, spec, keys);
  }
  const auto referencing = w.store->ReferencingKeys();
  if (w.changes.truncate) {
    for (const auto& spec : w.keys) {
      if (spec.kind != KeyKind::Unique) {
        continue;
      }
      for (const auto& child :
           LiveReferencing(*w.table, referencing, spec.key.field, latest)) {
        const auto* related = Related(*child.table->Storage(), w);
        if (related != &w && (!related || !related->changes.truncate)) {
          if (!duckdb::Check<duckdb::AclMode::See>(context, role,
                                                   *child.table)) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
              ERR_MSG("cannot truncate a table referenced in a foreign key "
                      "constraint"),
              ERR_DETAIL("Another table references \"",
                         w.table->name.GetIdentifierName(), "\"."));
          }
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("cannot truncate a table referenced in a foreign key "
                    "constraint"),
            ERR_DETAIL("Table \"", child.table->name.GetIdentifierName(),
                       "\" references \"", w.table->name.GetIdentifierName(),
                       "\"."),
            ERR_HINT("Truncate table \"", child.table->name.GetIdentifierName(),
                     "\" at the same time, or use TRUNCATE ... CASCADE."));
        }
      }
    }
  } else if (w.removed_rows && !replica) {
    for (const auto& reference : referencing) {
      auto it = absl::c_find_if(w.removed_keys, [&](const auto& removed) {
        return removed.field == reference->referenced;
      });
      if (it != w.removed_keys.end() && it->complete) {
        continue;
      }
      const auto* spec = UniqueSpec(w, reference->referenced);
      if (!spec) {
        continue;
      }
      if (it == w.removed_keys.end()) {
        it = w.removed_keys.insert(
          w.removed_keys.end(),
          StoreWrites::RemovedKeys{.field = reference->referenced});
      }
      it->keys.clear();
      it->checked = 0;
      it->complete = true;
      const auto collect = [&](const irs::SegmentView& reader,
                               const irs::DocumentMask* removed) {
        if (removed) {
          ForEachRowKey(context, w.store->GetId(), *spec, reader, *removed,
                        [&](std::string_view key) {
                          it->keys.push_back(
                            w.removed_heap.AddBlob(key.data(), key.size()));
                        });
        }
      };
      for (const auto& live_segment : now().Segments()) {
        collect(*live_segment.segment, live_segment.removed);
      }
      for (const auto& segment : w.own_segments) {
        collect(segment.View(), now().Removed(segment.segment->Id()));
      }
      for (auto& child : w.related_checked) {
        child.second.reset();
      }
    }
    CheckRemovedKeys(context, role, w, true);
  }
  if (live) {
    w.checked.emplace(std::move(*live));
  }
}

StoreRead Writes::LatestView(duckdb::ClientContext& context, Store& store,
                             bool allow_rebuilt_newer) {
  const auto& table = store;
  auto* w = FindStoreWrites(store.GetId());
  if (!w) {
    return table.Read({});
  }
  absl::MutexLock lock{&w->mutex};
  if (w->rebuilt_newer && !allow_rebuilt_newer) {
    ThrowConcurrentUpdate();
  }
  if (store.HasIndexes() && w->changes.HasBufferedRows()) {
    FlushRows(context, *w);
  }
  return table.Read(OwnOf(*w));
}

void Writes::PrepareCommit(duckdb::ClientContext& context) {
  CheckStatement(context);
  for (const auto& [store_id, w] : _writes) {
    CheckChanged(w, w.changed);
  }
  const auto parallel = irs::On(context);
  for (auto& [store_id, w] : _writes) {
    auto& changes = w.changes;
    if (!HasChangesToCommit(w)) {
      continue;
    }
    RequireWritable(w);
    if (changes.HasBufferedRows() || !changes.removals.empty()) {
      SDB_IF_FAILURE("search_feed_pending_fails") {
        THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
      }
    }
    if (!w.table) {
      SDB_IF_FAILURE("Search::FailOnCommit") {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("debug failure point"));
      }
    }
    if (changes.HasBufferedRows() && w.store->OverBudget()) {
      FlushRows(context, w);
    }
    if (changes.HasBufferedRows()) {
      const auto rows_id = OwnRowsId(w.rows_generation);
      auto removed = TakeRowRemovals(changes.removals, rows_id);
      auto piece = w.store->StartPiece();
      size_t chunks = 0;
      {
        const auto made = connector::MakeSearchTableInsertSink(
          piece.session, *w.store, *changes.catalog, context);
        if (!w.version) {
          w.version = made.version;
        }
        ForEachLiveChunk(
          *changes.collection, removed.get(), [&](duckdb::DataChunk& chunk) {
            connector::WriteChunkToSearchSink(
              *made.sink, chunk, changes.column_ids, w.store->GetId(), context);
            ++chunks;
          });
      }
      if (Logged(w)) {
        w.rows.columns = changes.column_ids;
        w.rows.chunks = chunks;
        w.rows.scan = [collection = std::move(changes.collection),
                       removed](ChunkVisit visit) {
          ForEachLiveChunk(*collection, removed.get(), visit);
        };
        PackRows(w.rows, kLogFrameBytes, parallel);
      }
      const auto docs =
        (piece.session.Writer() ? piece.session.Writer()->Docs() : 0);
      if (docs != 0) {
        w.piece = piece.session.Seal();
      }
      const std::array<irs::DocMap, 1> sealed{
        irs::DocMap{.source = rows_id,
                    .target = piece.id,
                    .mask = std::move(removed),
                    .rank_end = docs}};
      CarrySegmentPatches(changes.patches, rows_id, sealed);
      changes.ClearBufferedRows();
    }
    parallel(changes.patches.size(),
             [&](size_t p) { UniteRows(changes.patches[p]); });
    if (Logged(w)) {
      PackPatches(changes.patches, kLogFrameBytes, parallel);
    }
    if (!w.own_segments.empty()) {
      w.store->SyncSegments();
    }
    w.buffered_keys.Clear();
    w.prepared = true;
  }
  for (auto& [store_id, w] : _writes) {
    if (w.prepared) {
      RequireWritable(w);
      CatchUpKeys(context, w);
      SDB_PARK_ONCE_ON_FAILURE("search_commit_prepared");
    }
  }
}

std::vector<LogSection> Writes::TakeLog(duckdb::ClientContext& context) {
  for (auto& [store_id, w] : _writes) {
    if (!w.prepared) {
      continue;
    }
    RequireWritable(w);
    SDB_PARK_ONCE_ON_FAILURE("search_commit_validated");
    auto& table = *w.store;
    CheckChanged(w, w.changed);
    for (auto& removal : w.changes.removals) {
      removal = table.Resolve(removal);
    }
    if (!w.changes.patches.empty()) {
      w.changes.patches = table.Resolve(std::move(w.changes.patches));
      if (Logged(w)) {
        PackPatches(w.changes.patches, kLogFrameBytes, irs::On(context));
      }
    }
  }
  for (auto& [store_id, w] : _writes) {
    if (w.prepared) {
      CatchUpKeys(context, w);
      // The writer checked its rows once it passed the table's commit gate,
      // and a constraint's COMMIT holds that gate closed until it commits.
      SDB_ASSERT(!UncheckedConstraintsEntry(w));
    }
    CheckVerifiedKeys(context, w, [&](const KeySpec& spec) {
      return !w.dropping &&
             (!w.table || IndexKeySpec(*w.table, spec.key, Latest(*w.table)));
    });
    RequireNoWritesSinceChecks(w);
  }
  const auto latest = [&](const ReferenceCheck& check) {
    const auto* parent =
      ReferencedTable(*check.table, check.spec, Latest(*check.table));
    return parent ? parent->Storage()->State() : nullptr;
  };
  for (const auto& check : _reference_checks) {
    if (latest(check) != check.referenced) {
      VerifyAllReferences(context, WriterAccess(context, check.role),
                          *check.table, check.spec);
    }
  }
  std::vector<LogSection> sections;
  for (auto& [store_id, w] : _writes) {
    if (!w.prepared) {
      continue;
    }
    w.commit = StoreCommit{
      .piece = std::move(w.piece),
      .segments = std::move(w.own_segments),
      .removals = std::move(w.changes.removals),
      .patches = std::move(w.changes.patches),
      .manifest = std::move(w.manifest),
    };
    if (Logged(w)) {
      sections.push_back({
        .owner = w.owner,
        .delta = w.store->CommitDelta(w.commit, std::move(w.rows)),
      });
    }
  }
  return sections;
}

std::vector<Store*> Writes::CommittingStores() const {
  std::vector<Store*> stores;
  for (const auto& [store_id, w] : _writes) {
    if (w.prepared || HasChangesToCommit(w)) {
      stores.push_back(w.store.get());
    }
  }
  return stores;
}

bool Writes::CrossTable() const {
  if (!_reference_checks.empty()) {
    return true;
  }
  return absl::c_any_of(_writes, [](const auto& entry) {
    const auto& w = entry.second;
    return w.prepared &&
           (absl::c_any_of(w.keys,
                           [](const KeySpec& spec) {
                             return spec.kind == KeyKind::Reference;
                           }) ||
            w.store->HasReferencing());
  });
}

std::vector<absl::Mutex*> Writes::CommitMutexes(
  std::span<const std::shared_ptr<Store>> layouts) const {
  std::vector<absl::Mutex*> mutexes;
  for (const auto& [store_id, w] : _writes) {
    if (w.prepared || !w.verified_keys.empty() ||
        !w.pending_constraint_checks.empty()) {
      mutexes.push_back(&w.store->CommitMutex());
    }
  }
  for (const auto& store : layouts) {
    if (store->HasVersions()) {
      mutexes.push_back(&store->CommitMutex());
    }
  }
  absl::c_sort(mutexes);
  mutexes.erase(std::ranges::unique(mutexes).begin(), mutexes.end());
  return mutexes;
}

void Writes::Apply(duckdb::ClientContext& context, Tick tick,
                   std::span<const std::shared_ptr<Store>> layouts) noexcept {
  for (const auto& store : layouts) {
    store->CommitLayout(_session);
  }
  for (auto& [store_id, w] : _writes) {
    if (!w.owner) {
      continue;
    }
    if (w.prepared) {
      try {
        auto& table = *w.store;
        const bool added = !w.commit.segments.empty();
        SDB_PARK_ONCE_ON_FAILURE("pause_search_commit_apply");
        if (table.Apply(context, tick, std::move(w.commit))) {
          QueueReleaseCleanup(w.store, tick);
        }
        if (added) {
          table.NudgeCompaction();
        }
      } catch (const std::exception& e) {
        SDB_FATAL(
          SEARCH, "commit: applying to table ", store_id,
          " failed after the WAL took it: ", duckdb::ErrorData{e}.RawMessage());
      }
      w.transactions.clear();
    }
  }
  for (const auto& store : layouts) {
    try {
      store->PublishLayout(tick);
    } catch (const std::exception& e) {
      SDB_FATAL(
        SEARCH, "commit: publishing the layout of table ", store->GetId(),
        " failed after the WAL took it: ", duckdb::ErrorData{e}.RawMessage());
    }
  }
}

void Writes::BeforePublish() noexcept {
  if (absl::c_any_of(_writes,
                     [](const auto& entry) { return entry.second.prepared; })) {
    SDB_PARK_ONCE_ON_FAILURE("pause_search_commit_before_irs");
  }
}

void Writes::Finish() noexcept {
  for (auto& [store_id, w] : _writes) {
    if (!w.owner) {
      continue;
    }
    if (w.prepared) {
      SDB_PARK_ONCE_ON_FAILURE("pause_search_commit_before_build_truncate");
      SDB_WAIT_ON_FAILURE("pause_search_commit_after_irs");
      if (!w.table) {
        SDB_IF_FAILURE("Search::CrashAfterCommit") { SDB_IMMEDIATE_ABORT(); }
      }
      w.store->PiecesAdded();
    }
  }
}

void Writes::Abort() noexcept {
  for (auto& [store_id, w] : _writes) {
    w.piece = {};
    w.transactions.clear();
  }
  _listed.store(nullptr, std::memory_order_relaxed);
  _writes.clear();
  _reference_checks.clear();
  if (const auto conflict = std::exchange(_conflict, 0)) {
    catalog::Transactions::Get().AwaitPublished(conflict);
  }
}

}  // namespace sdb::search
