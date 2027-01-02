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

#include "server/storage/writes.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>

#include <bitset>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <ranges>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/find_or_make.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/sort/key_columns.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/catalog/directory.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/transactions.hpp"
#include "server/catalog/trigger_type.hpp"
#include "server/catalog/version.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/index/sink_writer.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"
#include "server/storage/keys/constraint_keys.hpp"
#include "server/storage/keys/row_rules.hpp"
#include "server/storage/log/log_entry.hpp"
#include "server/storage/maintenance/loop.hpp"

namespace sdb::search {
namespace {

[[noreturn]] void ThrowDuplicate(duckdb::ClientContext& context,
                                 const catalog::RoleAccess& role,
                                 const catalog::Object& table,
                                 const KeySpec& spec,
                                 std::string_view constraint,
                                 std::span<const duckdb::Value> values) {
  const auto text =
    connector::ConstraintKeyText(context, role, table, spec, values);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNIQUE_VIOLATION),
    ERR_MSG("duplicate key value violates unique constraint \"", constraint,
            "\""),
    ERR_DETAIL(text ? absl::StrCat("Key ", *text, " already exists.")
                    : std::string{}),
    ERR_SCHEMA(SchemaNameOf(context, table)), ERR_TABLE(table.header.name),
    ERR_CONSTRAINT(constraint));
}

[[noreturn]] void ThrowProposedTwice() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_CARDINALITY_VIOLATION),
    ERR_MSG("ON CONFLICT DO UPDATE command cannot affect row a second time"),
    ERR_HINT("Ensure that no rows proposed for insertion within the same "
             "command have duplicate constrained values."));
}

[[noreturn]] void ThrowNotUnique(duckdb::ClientContext& context,
                                 const catalog::Object& table,
                                 const KeySpec& spec,
                                 std::string_view constraint,
                                 std::span<const duckdb::Value> values) {
  const auto text = connector::ConstraintKeyText(
    context, ConnectionContext::Get(context).Role(), table, spec, values);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNIQUE_VIOLATION),
    ERR_MSG("could not create unique index \"", constraint, "\""),
    ERR_DETAIL(text ? absl::StrCat("Key ", *text, " is duplicated.")
                    : std::string{"Duplicate keys exist."}),
    ERR_SCHEMA(SchemaNameOf(context, table)), ERR_TABLE(table.header.name),
    ERR_CONSTRAINT(constraint));
}

void AddChanged(StoreWrites& w, Tick snapshot,
                std::shared_ptr<const irs::DocRemoval> rows) {
  if (w.changed.empty() || w.changed.back().snapshot != snapshot) {
    w.changed.push_back({.snapshot = snapshot});
  }
  w.changed.back().rows.push_back(std::move(rows));
}

std::span<const catalog::Oid> ColumnsOf(const catalog::Object& table,
                                        catalog::Oid constraint) {
  const auto& constraints = table.As<catalog::TableDefinition>().constraints;
  const auto it = absl::c_find_if(
    constraints,
    [&](const catalog::Constraint& own) { return own.oid == constraint; });
  return it == constraints.end() ? std::span<const catalog::Oid>{}
                                 : std::span{it->columns};
}

[[noreturn]] void ThrowMissingReference(duckdb::ClientContext& context,
                                        const catalog::RoleAccess& role,
                                        const catalog::Object& table,
                                        const catalog::Object* parent,
                                        const KeySpec& spec,
                                        std::span<const duckdb::Value> values) {
  const auto text = connector::ConstraintKeyText(
    context, role, table, spec, values, ColumnsOf(table, spec.oid));
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FOREIGN_KEY_VIOLATION),
    ERR_MSG("insert or update on table \"", table.header.name,
            "\" violates foreign key constraint \"", spec.constraint, "\""),
    ERR_DETAIL("Key ", text ? absl::StrCat(*text, " ") : std::string{},
               "is not present in ",
               parent && catalog::Sees(ConnectionContext::Get(context).View(),
                                       role, *parent)
                 ? absl::StrCat("table \"", parent->header.name, "\"")
                 : std::string{"another table"},
               "."),
    ERR_SCHEMA(SchemaNameOf(context, table)), ERR_TABLE(table.header.name),
    ERR_CONSTRAINT(spec.constraint));
}

[[noreturn]] void ThrowStillReferenced(duckdb::ClientContext& context,
                                       const catalog::RoleAccess& role,
                                       const catalog::Object& table,
                                       const KeySpec& unique,
                                       const ReferencingKey& referencing,
                                       std::span<const duckdb::Value> values) {
  const auto text =
    connector::ConstraintKeyText(context, role, table, unique, values,
                                 referencing.constraint->referenced_columns);
  const auto key_text = text ? absl::StrCat(*text, " ") : std::string{};
  if (!catalog::Sees(ConnectionContext::Get(context).View(), role,
                     *referencing.table)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FOREIGN_KEY_VIOLATION),
      ERR_MSG("update or delete on table \"", table.header.name,
              "\" violates a foreign key constraint of another table"),
      ERR_DETAIL("Key ", key_text, "is still referenced from another table."));
  }
  const auto& child = referencing.table->header.name;
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FOREIGN_KEY_VIOLATION),
    ERR_MSG("update or delete on table \"", table.header.name,
            "\" violates foreign key constraint \"",
            referencing.constraint->name, "\" on table \"", child, "\""),
    ERR_DETAIL("Key ", key_text, "is still referenced from table \"", child,
               "\"."),
    ERR_SCHEMA(SchemaNameOf(context, *referencing.table)), ERR_TABLE(child),
    ERR_CONSTRAINT(referencing.constraint->name));
}

const catalog::RoleAccess& WriterAccess(duckdb::ClientContext& context,
                                        std::optional<catalog::Oid> writer) {
  const auto& role = ConnectionContext::Get(context).Role();
  if (!writer || *writer == role.role) {
    return role;
  }
  return *writer == catalog::kPublic
           ? catalog::RoleAccess::Nobody()
           : ConnectionContext::Get(context).Role(*writer);
}

bool HasUniqueKeys(const StoreWrites& w) noexcept {
  return absl::c_any_of(
    w.keys, [](const KeySpec& spec) { return spec.kind == KeyKind::Unique; });
}

const KeySpec* UniqueSpec(const StoreWrites& w, irs::field_id field) {
  return irs::FindIf(w.keys, [&](const KeySpec& spec) {
    return spec.kind == KeyKind::Unique && spec.key.field == field;
  });
}

struct KeyColumns {
  std::vector<connector::ColumnId> ids;
  std::vector<duckdb::LogicalType> types;
};

template<typename TypeOf>
KeyColumns ColumnsToRead(const connector::ConstraintKeyEncoder& encoder,
                         TypeOf&& type_of) {
  const auto& key = encoder.Key();
  KeyColumns columns;
  for (size_t i = 0; i != key.columns.size(); ++i) {
    if (i >= key.expressions.size() || key.expressions[i].empty()) {
      columns.ids.push_back(key.columns[i]);
      columns.types.push_back(type_of(i));
    }
  }
  for (auto& read : encoder.ExpressionReads()) {
    if (!absl::c_linear_search(columns.ids, read.column)) {
      columns.ids.push_back(read.column);
      columns.types.push_back(std::move(read.type));
    }
  }
  return columns;
}

// The references under `spec` of the live rows of `segments`: one for each row
// while rows without what they reference may exist, as their number counts
// then.
void AppendReferences(std::span<const KeyProbe::Segment> segments,
                      const KeySpec& spec, duckdb::StringHeap& heap,
                      irs::TrackedVector<duckdb::string_t>& references) {
  ForEachSegmentKey(
    segments, spec.key.field, [&](std::string_view key, size_t rows) {
      references.insert(references.end(), spec.validated ? 1 : rows,
                        heap.AddBlob(key.data(), key.size()));
      return true;
    });
}

// Feeds `visit` the key under `key` of every row of `chunk` holding one, with
// the document each row is: `first` for the first row.
template<typename Visit>
void ForEachChunkKey(duckdb::DataChunk& chunk,
                     std::span<const connector::ColumnId> column_ids,
                     connector::ConstraintKeyEncoder& key, irs::doc_id_t first,
                     Visit&& visit) {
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

// Appends the keys `encoded` holds to `keys`, with the long ones in `heap`, and
// tells `added` the row of each.
template<typename Added>
void AppendKeys(const duckdb::Vector& encoded, duckdb::StringHeap& heap,
                irs::TrackedVector<duckdb::string_t>& keys, Added&& added) {
  auto values = encoded.Values<duckdb::string_t>();
  irs::containers::ReserveMore(
    keys, duckdb::FlatVector::Validity(encoded).CountValid(values.size()));
  for (const auto value : values) {
    if (value.IsValid()) {
      keys.push_back(heap.CopyBlob(value.GetValue()));
      added(value.GetIndex());
    }
  }
}

// Reads the keys under unique key `spec` of rows of one segment after another.
class RowKeyReader {
 public:
  RowKeyReader(duckdb::ClientContext& context, const KeySpec& spec)
    : _context{context},
      _encoder{context, spec.key},
      _columns{ColumnsToRead(_encoder,
                             [&](size_t part) { return spec.types[part]; })} {}

  void Append(const irs::SegmentView& segment, const irs::DocumentMask& docs,
              duckdb::StringHeap& heap,
              irs::TrackedVector<duckdb::string_t>& keys) {
    ScanRows(_context, segment, &docs, _columns.ids, _columns.types,
             [&](duckdb::DataChunk& chunk) {
               AppendKeys(_encoder.Encode(chunk, _columns.ids), heap, keys,
                          [](duckdb::idx_t) {});
             });
  }

 private:
  duckdb::ClientContext& _context;
  connector::ConstraintKeyEncoder _encoder;
  KeyColumns _columns;
};

using RowSet = std::bitset<STANDARD_VECTOR_SIZE>;

RowSet KeptReferences(
  duckdb::ClientContext& context, const KeySpec& spec,
  std::span<const LayoutColumn> columns,
  std::span<const irs::SegmentView> segments, const duckdb::Vector& row_ids,
  const duckdb::VectorIterator<duckdb::string_t>& references) {
  std::vector<duckdb::LogicalType> types;
  types.reserve(spec.key.columns.size());
  for (const auto id : spec.key.columns) {
    types.push_back(absl::c_find_if(columns, [&](const LayoutColumn& column) {
                      return column.id == id;
                    })->type);
  }
  irs::TrackedVector<irs::ordering::WordRow> order;
  order.reserve(references.size());
  const auto positions = row_ids.Values<int64_t>();
  for (uint32_t row = 0; row != references.size(); ++row) {
    order.push_back(
      {.word = static_cast<uint64_t>(positions.GetValueUnsafe(row)),
       .row = row});
  }
  irs::ordering::RadixSortInPlace(std::span{order}, irs::ordering::kByWord);
  RowSet kept;
  connector::ConstraintKeyEncoder encoder{context, spec.key};
  for (size_t next = 0; next != order.size();) {
    const auto segment = connector::RowPositionIndex(order[next].word);
    irs::DocumentMaskBuilder docs;
    for (auto row = next; row != order.size() && connector::RowPositionIndex(
                                                   order[row].word) == segment;
         ++row) {
      docs.Add(connector::RowPositionDoc(order[row].word));
    }
    const auto rows = std::move(docs).Finish();
    ScanRows(context, segments[segment], &rows, spec.key.columns, types,
             [&](duckdb::DataChunk& chunk) {
               ForEachChunkKey(chunk, spec.key.columns, encoder,
                               static_cast<irs::doc_id_t>(next),
                               [&](std::string_view key, irs::doc_id_t at) {
                                 const auto row = order[at].row;
                                 const auto reference = references[row];
                                 kept[row] =
                                   reference.IsValid() &&
                                   reference.GetValue().AsView() == key;
                               });
               next += chunk.size();
             });
  }
  return kept;
}

struct Duplicate {
  std::string key;
  bool repeated = false;
};

struct ArbitratedProbe {
  const KeyProbe& existing;
  const KeyProbe& unseen;
  const ProposedKeys& proposed;

  bool Exists(std::string_view key) const {
    const HashedKey hashed{key};
    return (proposed.Contains(hashed) ? unseen : existing).Exists(hashed);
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
  irs::ParallelFor(context, found.size(), [&](size_t part) {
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

void TakeRemovals(irs::TrackedVector<RemovalRun>& removals,
                  absl::FunctionRef<bool(uint64_t segment)> taken,
                  absl::FunctionRef<void(const irs::DocumentMask& docs)> take) {
  for (auto& [removal, _] : removals) {
    if (absl::c_none_of(removal->groups, [&](const auto& group) {
          return taken(group.segment);
        })) {
      continue;
    }
    std::shared_ptr<irs::DocRemoval> rest;
    for (const auto& group : removal->groups) {
      if (taken(group.segment)) {
        take(group.docs);
        continue;
      }
      if (!rest) {
        rest = std::make_shared<irs::DocRemoval>();
        rest->groups.reserve(removal->groups.size() - 1);
      }
      rest->groups.push_back(
        {.segment = group.segment,
         .docs = irs::DocumentMaskBuilder{group.docs}.Finish(
           irs::DocumentMaskBuilder::kCanonical)});
    }
    removal = std::move(rest);
  }
  std::erase_if(removals, [](const auto& run) { return !run.rows; });
}

std::shared_ptr<const irs::DocumentMask> TakeRowRemovals(
  irs::TrackedVector<RemovalRun>& removals, uint64_t rows_id) {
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

OwnWrites OwnWithoutBuffer(const StoreWrites& w) {
  return {.piece = w.piece.written.segment ? &w.piece : nullptr,
          .segments = w.own_segments,
          .removals = w.changes.removals,
          .patches = w.changes.patches,
          .insertion_order = w.insertion_order};
}

OwnWrites OwnOf(StoreWrites& w) {
  auto own = OwnWithoutBuffer(w);
  if (w.changes.HasBufferedRows()) {
    own.rows = &w.changes.RowsSegment(OwnRowsId(w.rows_generation));
  }
  return own;
}

void NoteOrder(const duckdb::ClientContext& context, StoreWrites& w) {
  w.insertion_order =
    w.insertion_order ||
    (w.layout->IsTable() && !w.layout->Sort() &&
     duckdb::Settings::Get<duckdb::PreserveInsertionOrderSetting>(context));
}

void AddSegments(StoreWrites& w, std::span<const irs::WrittenSegment> segments,
                 const NumbersPtr& holds, bool placed_later) {
  irs::containers::ReserveMore(w.own_segments, segments.size());
  for (const auto& segment : segments) {
    w.own_segments.push_back({
      .written = segment,
      .holds = holds,
      .runs = {{.place = w.own_segment_rows}},
    });
    if (!placed_later) {
      w.own_segment_rows += segment.segment->Docs();
    }
  }
}

void DropSegments(StoreWrites& w) noexcept {
  w.own_segments.clear();
  w.own_segment_rows = 0;
}

struct OwnRun {
  const irs::SegmentView* segment = nullptr;
  uint64_t begin = 0;
  uint64_t end = 0;
  uint64_t place = 0;
};

irs::TrackedVector<OwnRun> OwnRunsByPlace(const StoreWrites& w,
                                          const StoreVersion& version) {
  irs::TrackedVector<OwnRun> placed;
  for (const auto& segment : version.Segments()) {
    if (segment.Id() == OwnRowsId(w.rows_generation)) {
      placed.push_back({.segment = &segment,
                        .end = segment.Docs(),
                        .place = w.own_segment_rows});
      continue;
    }
    const auto own =
      absl::c_find_if(w.own_segments, [&](const HeldSegment& held) {
        return held.written.segment->Id() == segment.Id();
      });
    if (own != w.own_segments.end()) {
      ForEachRun(
        own->runs, segment.Docs(),
        [&](uint64_t begin, uint64_t end, uint64_t place) {
          placed.push_back(
            {.segment = &segment, .begin = begin, .end = end, .place = place});
        });
    }
  }
  absl::c_sort(placed, [](const OwnRun& lhs, const OwnRun& rhs) {
    return lhs.place < rhs.place;
  });
  return placed;
}

bool ChangesRows(const StoreWrites& w) noexcept {
  return !w.changes.Empty() || !w.own_segments.empty() ||
         w.piece.written.segment || w.manifest || w.replaces_rows;
}

bool HasVerified(const StoreWrites& w) noexcept {
  return !w.verified_keys.empty() || !w.verified_references.empty() ||
         !w.verified_rules.empty();
}

LayoutPtr LayoutOf(const StoreWrites& w) {
  return w.own_layout ? w.layout : w.store->CurrentLayout();
}

void ForgetKeys(StoreWrites& w) {
  w.buffered_keys.Clear();
  w.keyed_rows = 0;
  w.checked_segments = 0;
  w.checked.reset();
  w.statement_references.clear();
  w.kept_references.clear();
  w.statement_heap.Destroy();
  w.referenced_checked.clear();
  w.referencing_checked.clear();
}

void AdoptLayout(StoreWrites& w, LayoutPtr layout) {
  if (w.layout == layout) {
    return;
  }
  const std::span<const KeySpec> keys = layout->Committed().keys;
  if (!absl::c_equal(w.keys, keys, [](const KeySpec& lhs, const KeySpec& rhs) {
        return lhs.key.field == rhs.key.field;
      })) {
    ForgetKeys(w);
  }
  w.keys = keys;
  w.layout = std::move(layout);
}

void ResetPin(StoreWrites& w) noexcept {
  w.pinned.store(nullptr, std::memory_order_relaxed);
  w.pin.reset();
}

void ForgetRemovedKeys(StoreWrites& w) {
  w.removed_keys.clear();
  w.removed_heap.Destroy();
}

void ForgetRows(StoreWrites& w) {
  w.transactions.clear();
  DropSegments(w);
  w.insertion_order = false;
  w.own_maps.clear();
  w.definitions.clear();
  w.checked_rules.clear();
  w.unknown_rules.clear();
  w.changed.clear();
  w.verified_keys.clear();
  w.verified_references.clear();
  w.verified_rules.clear();
  ForgetRemovedKeys(w);
  w.removed_rows = false;
  w.missing_references.clear();
  w.postponed.clear();
  w.changes = {};
  w.manifest.reset();
  ++w.rows_generation;
  ++w.revision;
  ForgetKeys(w);
  ResetPin(w);
}

bool FitsLayout(const StoreWrites& w, const Layout& layout) {
  return absl::c_all_of(w.definitions, [&](const auto* definition) {
    return layout.HasColumnsOf(*definition);
  });
}

bool FitsOlderRows(const Layout& layout) {
  const auto& added = layout.Added();
  return added.filled.empty() && added.primary.empty() && added.keys.empty();
}

void FlushRows(duckdb::ClientContext& context, StoreWrites& w,
               const Layout& layout) {
  auto& store = *w.store;
  auto& changes = w.changes;
  SDB_ASSERT(changes.HasBufferedRows());
  const auto rows_id = OwnRowsId(w.rows_generation);
  const auto mask = TakeRowRemovals(changes.removals, rows_id);
  auto trx = std::make_unique<irs::SegmentSession>(store.Session(layout));
  {
    const auto sink = connector::MakeTableSink(*trx, layout, context);
    ForEachLiveChunk(
      *changes.collection, mask.get(), [&](duckdb::DataChunk& chunk) {
        connector::WriteChunkToSearchSink(*sink, chunk, changes.column_ids);
      });
  }
  uint32_t rank = 0;
  const auto first_map = w.own_maps.size();
  const auto flushed = trx->Flush(/*sync=*/true);
  irs::containers::ReserveMore(w.own_maps, flushed.size());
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
  }
  AddSegments(w, flushed, layout.Holds(), false);
  CarrySegmentPatches(changes.patches, rows_id,
                      std::span{w.own_maps}.subspan(first_map));
  w.transactions.push_back(std::move(trx));
  changes.ClearBufferedRows();
  ++w.rows_generation;
}

bool HasIndexedRows(const StoreWrites& w) {
  return w.changes.HasBufferedRows() &&
         !LayoutOf(w)->Committed().indexes.empty();
}

size_t BuildPiece(duckdb::ClientContext& context, StoreWrites& w,
                  const Layout& layout) {
  auto piece = w.store->StartPiece(layout, w.piece_id);
  size_t chunks = 0;
  {
    const auto sink = connector::MakeTableSink(piece.session, layout, context);
    ForEachLiveChunk(
      *w.piece_rows, w.piece_removed.get(), [&](duckdb::DataChunk& chunk) {
        connector::WriteChunkToSearchSink(*sink, chunk, w.changes.column_ids);
        ++chunks;
      });
  }
  w.piece = {};
  if (const auto* writer = piece.session.Writer();
      writer && writer->Docs() != 0) {
    w.piece = {.written = piece.session.Seal(), .holds = layout.Holds()};
  }
  return chunks;
}

bool Owned(const StoreWrites& w, uint64_t id) {
  return id >= OwnRowsId(w.rows_generation) ||
         absl::c_any_of(w.own_segments, [&](const HeldSegment& segment) {
           return segment.written.segment->Id() == id;
         });
}

std::vector<catalog::Oid> UnknownRules(const StoreWrites& w,
                                       const Layout& layout) {
  std::vector<catalog::Oid> unknown;
  if (w.definitions.empty() ||
      (w.unknown_rules.empty() && w.definitions.size() == 1 &&
       w.definitions.front() == layout.Definition().get())) {
    return unknown;
  }
  const auto known = [&](catalog::Oid rule) {
    return absl::c_all_of(w.definitions, [&](const auto* definition) {
      return absl::c_any_of(
        static_cast<const catalog::TableDefinition*>(definition)->constraints,
        [&](const catalog::Constraint& constraint) {
          return constraint.oid == rule;
        });
    });
  };
  for (const auto rule : layout.Rules()) {
    if (!absl::c_linear_search(w.checked_rules, rule) &&
        (absl::c_linear_search(w.unknown_rules, rule) || !known(rule))) {
      unknown.push_back(rule);
    }
  }
  return unknown;
}

irs::TrackedVector<RowsToCheck> OwnRows(const StoreWrites& w,
                                        const StoreVersion& view) {
  irs::TrackedFlatHashSet<uint64_t> own;
  own.reserve(w.own_segments.size() + 1);
  for (const auto& segment : w.own_segments) {
    own.insert(segment.written.segment->Id());
  }
  if (w.piece.written.segment) {
    own.insert(w.piece.written.segment->Id());
  }
  irs::TrackedFlatHashMap<uint64_t, const SegmentPatch*> patches;
  patches.reserve(w.changes.patches.size());
  for (const auto& patch : w.changes.patches) {
    patches.emplace(patch.segment, &patch);
  }
  irs::TrackedVector<RowsToCheck> rows;
  for (const auto& segment : view.Segments()) {
    const auto id = segment.Id();
    if (id >= OwnRowsId(w.rows_generation) || own.contains(id)) {
      rows.push_back({.segment = segment});
      continue;
    }
    const auto patch = patches.find(id);
    if (patch == patches.end()) {
      continue;
    }
    irs::DocumentMaskBuilder docs{PatchedDocs(*patch->second)};
    if (const auto* deleted = segment.Deleted()) {
      docs.Subtract(*deleted);
    }
    if (!docs.Empty()) {
      rows.push_back({.segment = segment, .rows = std::move(docs).Finish()});
    }
  }
  return rows;
}

}  // namespace

void Writes::Lose(const StoreWrites& w) {
  WaitFor(catalog::Transactions::Get().LastPlaced());
  const auto& table = _transaction.View().Find(w.store->GetId());
  catalog::ThrowConcurrentUpdate(table ? std::string_view{table->header.name}
                                       : std::string_view{});
}

LayoutPtr Writes::LayoutToPack(const StoreWrites& w) {
  auto layout = LayoutOf(w);
  if (!FitsLayout(w, *layout)) {
    Lose(w);
  }
  return layout;
}

const catalog::Object* Writes::TableOf(const StoreWrites& w) const {
  return _transaction.Newest(w.store->GetId());
}

StoreWrites& Writes::EnsureStoreWrites(const std::shared_ptr<Store>& store) {
  store->RequireReadable();
  absl::MutexLock lock{&_mutex};
  auto& w = _writes[store->GetId()];
  if (!w.store) {
    w.store = store;
    AdoptLayout(w, store->CurrentLayout());
    const auto* state = store->VersionAt(Snapshot(), _walks).state.get();
    w.pin.emplace(
      StoreWrites::Pin{.state = state, .manifest = state->manifest.get()});
    w.pinned.store(&*w.pin, std::memory_order_relaxed);
    w.listed = _listed.load(std::memory_order_relaxed);
    _listed.store(&w, std::memory_order_release);
  }
  return w;
}

StoreWrites* Writes::FindStoreWrites(catalog::Oid store_id) const {
  for (auto* w = _listed.load(std::memory_order_acquire); w; w = w->listed) {
    if (w->store->GetId() == store_id) {
      return w;
    }
  }
  return nullptr;
}

void Writes::RegisterWriter(const std::shared_ptr<Store>& store,
                            const catalog::Object& table, bool makes_rows) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  if (!w.own_layout) {
    if (store->IsDropped()) {
      Lose(w);
    }
    AdoptLayout(w, store->CurrentLayout());
  }
  if (!makes_rows) {
    return;
  }
  const auto* definition = table.definition.get();
  if (!w.layout->HasColumnsOf(*definition)) {
    Lose(w);
  }
  if (!absl::c_linear_search(w.definitions, definition)) {
    w.definitions.push_back(definition);
  }
}

LayoutPtr Writes::LayoutToWrite(const Store& store) {
  const auto& w = *FindStoreWrites(store.GetId());
  absl::ReaderMutexLock lock{&w.mutex};
  return LayoutToPack(w);
}

void Writes::Relayout(const std::shared_ptr<Store>& store, LayoutPtr layout) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  for (const auto rule : UnknownRules(w, *store->CurrentLayout())) {
    if (!absl::c_linear_search(w.unknown_rules, rule)) {
      w.unknown_rules.push_back(rule);
    }
  }
  if (!w.definitions.empty()) {
    w.definitions.assign(1, layout->Definition().get());
  }
  AdoptLayout(w, std::move(layout));
  w.own_layout = true;
}

void Writes::ReplaceRows(const std::shared_ptr<Store>& store) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  SDB_ASSERT(w.own_layout);
  ForgetRows(w);
  auto empty = std::make_shared<StoreVersion>();
  empty->layout = w.layout;
  empty->SealView();
  w.rebuilt = std::move(empty);
  w.replaces_rows = true;
}

void Writes::Discard(const Store& store) {
  if (auto* w = FindStoreWrites(store.GetId())) {
    absl::MutexLock lock{&w->mutex};
    ForgetRows(*w);
    w->replaces_rows = false;
  }
}

void Writes::AddOwnSegments(duckdb::ClientContext& context,
                            const std::shared_ptr<Store>& store,
                            std::unique_ptr<irs::SegmentSession> trx,
                            std::span<const irs::WrittenSegment> flushed,
                            const NumbersPtr& holds, bool placed_later) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  NoteOrder(context, w);
  if (w.insertion_order && w.changes.HasBufferedRows()) {
    FlushRows(context, w, *LayoutToPack(w));
  }
  AddSegments(w, flushed, holds, placed_later);
  w.transactions.push_back(std::move(trx));
  ++w.revision;
}

void Writes::PlaceRows(const std::shared_ptr<Store>& store,
                       std::span<const PlacedRows> rows) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  irs::TrackedFlatHashMap<uint64_t, RowRuns> placed;
  for (const auto& part : rows) {
    placed[part.segment].push_back(
      {.row = part.row, .place = w.own_segment_rows});
    w.own_segment_rows += part.rows;
  }
  for (auto& held : w.own_segments) {
    const auto it = placed.find(held.written.segment->Id());
    if (it == placed.end()) {
      continue;
    }
    auto& runs = it->second;
    irs::containers::SortUnique(
      runs,
      [](const RowRun& lhs, const RowRun& rhs) { return lhs.row < rhs.row; },
      [](const RowRun& run, const RowRun& next) {
        return next.place - run.place == next.row - run.row;
      });
    held.runs = std::move(runs);
  }
  ++w.revision;
}

void Writes::AddInlineRows(duckdb::ClientContext& context,
                           const std::shared_ptr<Store>& store,
                           std::span<const connector::ColumnId> column_ids,
                           std::unique_ptr<duckdb::ColumnDataCollection> rows,
                           uint64_t bytes, uint64_t flush_above) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  NoteOrder(context, w);
  if (w.changes.HasBufferedRows() &&
      !absl::c_equal(w.changes.column_ids, column_ids)) {
    FlushRows(context, w, *LayoutToPack(w));
  }
  w.changes.AppendInsertRows(std::move(rows), bytes, column_ids);
  ++w.revision;
  if (w.changes.BufferedBytes() > flush_above ||
      w.changes.collection->Count() > PieceDocsMax()) {
    FlushRows(context, w, *LayoutToPack(w));
  }
}

void Writes::RewriteOwn(
  duckdb::ClientContext& context, const std::shared_ptr<Store>& store,
  absl::FunctionRef<void(const irs::SegmentView&, uint64_t begin, uint64_t end,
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
    irs::TrackedVector<uint64_t> own{OwnRowsId(w.rows_generation)};
    irs::containers::ReserveMore(own, w.own_segments.size());
    for (const auto& segment : w.own_segments) {
      own.push_back(segment.written.segment->Id());
    }
    const auto read = store->Read(OwnOf(w));
    const auto layout = store->CurrentLayout();
    auto trx = std::make_unique<irs::SegmentSession>(store->Session(*layout));
    {
      const auto sink = connector::MakeTableSink(*trx, *layout, context);
      for (const auto& run : OwnRunsByPlace(w, read.Version())) {
        feed(*run.segment, run.begin, run.end, *sink);
      }
    }
    const auto flushed = trx->Flush(/*sync=*/true);
    DropSegments(w);
    AddSegments(w, flushed, layout->Holds(), false);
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
    ResetPin(w);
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
  irs::TrackedVector<SegmentPatch> taken;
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

void Writes::Rewritten(const std::shared_ptr<Store>& store,
                       std::shared_ptr<const StoreVersion> state) {
  auto& w = EnsureStoreWrites(store);
  bool first = false;
  {
    absl::MutexLock lock{&w.mutex};
    if (!w.rebuilt && state->written > Snapshot() &&
        FitsOlderRows(*state->layout)) {
      w.reads_without_added = true;
      return;
    }
    first = !w.rebuilt;
    w.rebuilt = std::move(state);
    ++w.revision;
    ResetPin(w);
  }
  if (first) {
    _transaction.ReleaseVersions(*store);
  }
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
  const auto& table = *w.store;
  const auto snapshot = Snapshot();
  if (w.rebuilt && w.rebuilt->written > snapshot) {
    Lose(w);
  }
  const auto* state =
    w.rebuilt ? w.rebuilt.get() : table.VersionAt(snapshot, _walks).state.get();
  if (HasIndexedRows(w)) {
    FlushRows(context, w, *LayoutToPack(w));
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
  store.RequireReadable();
  const auto& version = table.VersionAt(Snapshot(), _walks);
  return {
    .version = version.state.get(),
    .state = version.state.get(),
    .manifest = version.state->manifest.get(),
  };
}

LayoutPtr Writes::LayoutToRead(duckdb::ClientContext& context, Store& store) {
  auto* w = FindStoreWrites(store.GetId());
  if (!w) {
    return store.VersionAt(Snapshot(), _walks).state->layout;
  }
  {
    absl::ReaderMutexLock lock{&w->mutex};
    if (w->own_layout && (w->rebuilt || !w->reads_without_added)) {
      return w->layout;
    }
  }
  return EnsurePin(context, *w).state->layout;
}

bool Writes::HasOwnWrites(const Store& store) {
  auto* w = FindStoreWrites(store.GetId());
  if (!w) {
    return false;
  }
  absl::MutexLock lock{&w->mutex};
  return w->rebuilt || w->changes.HasBufferedRows() ||
         HasOwn(OwnWithoutBuffer(*w));
}

const StoreVersion* Writes::CommittedVersion(const Store& store) {
  return HasOwnWrites(store) ? nullptr
                             : store.VersionAt(Snapshot(), _walks).state.get();
}

const StoreVersion& Writes::PinnedVersion(duckdb::ClientContext& context,
                                          Store& store) {
  auto* w = FindStoreWrites(store.GetId());
  SDB_ENSURE(w, "table ", store.GetId(),
             ": deletes without the reader their positions come from");
  return EnsurePin(context, *w).Version();
}

RowsRemovedByStatement::RowsRemovedByStatement(
  std::span<const std::shared_ptr<const irs::DocRemoval>> removals,
  std::span<const irs::SegmentView> segments) {
  irs::TrackedFlatHashMap<uint64_t, irs::DocumentMaskBuilder> removed;
  for (const auto& removal : removals) {
    for (const auto& group : removal->groups) {
      removed[group.segment].Merge(group.docs);
    }
  }
  _of_segment.reserve(segments.size());
  for (const auto& segment : segments) {
    auto& docs = _of_segment.emplace_back();
    if (const auto it = removed.find(segment.Id()); it != removed.end()) {
      docs.emplace(std::move(it->second).Finish());
    }
  }
}

static std::unique_ptr<const RowsRemovedByStatement> CollectRemoved(
  const StoreWrites& w, std::span<const irs::SegmentView> segments) {
  absl::ReaderMutexLock lock{&w.mutex};
  if (w.removed_by_statement.empty()) {
    return nullptr;
  }
  return std::make_unique<RowsRemovedByStatement>(w.removed_by_statement,
                                                  segments);
}

connector::RowPositionDeduplicator& Writes::RowsOfStatement(
  duckdb::ClientContext& context, Store& store) {
  const auto segments = PinnedVersion(context, store).Segments();
  auto& w = *FindStoreWrites(store.GetId());
  absl::MutexLock lock{&w.mutex};
  w.checks_keys_at_end = true;
  if (!w.rows_of_statement) {
    w.rows_of_statement =
      std::make_unique<connector::RowPositionDeduplicator>(segments);
  }
  return *w.rows_of_statement;
}

std::unique_ptr<const RowsRemovedByStatement> Writes::RemovedByStatement(
  duckdb::ClientContext& context, Store& store) {
  const auto segments = PinnedVersion(context, store).Segments();
  return CollectRemoved(*FindStoreWrites(store.GetId()), segments);
}

void Writes::ResetPins(bool all) noexcept {
  absl::MutexLock lock{&_mutex};
  for (auto& [store_id, w] : _writes) {
    w.rows_of_statement.reset();
    w.removed_by_statement.clear();
    w.checks_keys_at_end = false;
    if (all || (w.pin && w.pin->revision != w.revision)) {
      ResetPin(w);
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
  irs::TrackedVector<StoreWrites::RemovedKeys> removed;
  duckdb::StringHeap heap;
  if (const auto referencing = Referencing(store->GetId());
      !referencing.empty()) {
    LayoutPtr layout;
    std::vector<const KeySpec*> specs;
    {
      absl::ReaderMutexLock lock{&w.mutex};
      layout = w.layout;
      for (const auto& reference : referencing) {
        if (const auto* spec =
              UniqueSpec(w, reference.constraint->referenced_key);
            spec && !absl::c_linear_search(specs, spec)) {
          specs.push_back(spec);
        }
      }
    }
    irs::TrackedFlatHashMap<uint64_t, const irs::SegmentView*> segments;
    segments.reserve(reader.Segments().size());
    for (const auto& segment : reader.Segments()) {
      segments.emplace(segment.Id(), &segment);
    }
    for (const auto* spec : specs) {
      auto& keys = removed.emplace_back(
        StoreWrites::RemovedKeys{.field = spec->key.field});
      RowKeyReader rows{context, *spec};
      for (const auto& group : removal->groups) {
        if (const auto it = segments.find(group.segment);
            it != segments.end()) {
          rows.Append(*it->second, group.docs, heap, keys.keys);
        }
      }
    }
  }
  absl::MutexLock lock{&w.mutex};
  if (w.removed_keys.empty()) {
    for (auto& keys : removed) {
      keys.complete = !w.removed_rows;
    }
    w.removed_keys = std::move(removed);
    w.removed_heap.Move(heap);
  } else {
    for (const auto& keys : removed) {
      auto it = absl::c_find_if(w.removed_keys,
                                [&](const StoreWrites::RemovedKeys& own) {
                                  return own.field == keys.field;
                                });
      if (it == w.removed_keys.end()) {
        it = w.removed_keys.insert(
          it, {.field = keys.field, .complete = !w.removed_rows});
      }
      irs::containers::ReserveMore(it->keys, keys.keys.size());
      for (const auto& key : keys.keys) {
        it->keys.push_back(w.removed_heap.CopyBlob(key));
      }
    }
  }
  w.removed_rows = true;
  ++w.revision;
  w.removed_by_statement.push_back(removal);
  const auto flushed_rows = [&](uint64_t id) {
    return id > OwnRowsId(w.rows_generation);
  };
  if (absl::c_any_of(removal->groups, [&](const auto& group) {
        return flushed_rows(group.segment);
      })) {
    irs::TrackedFlatHashMap<uint64_t, irs::DocumentMaskBuilder> mapped;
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
    removal = FinishRemoval(std::move(mapped));
  }
  if (!removal->groups.empty()) {
    AddChanged(w, Snapshot(), removal);
    AppendRemoval(w.changes.removals, std::move(removal));
  }
}

void Writes::AddPatches(const std::shared_ptr<Store>& store,
                        irs::TrackedVector<SegmentPatch>&& patches) {
  auto& w = EnsureStoreWrites(store);
  irs::TrackedVector<irs::DocumentMask> patched;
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
    irs::TrackedVector<SegmentPatch> added;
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
        WaitFor(tick);
        catalog::ThrowConcurrentUpdate();
      }
    }
  }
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
  DropSegments(w);
  w.own_maps.clear();
  w.definitions.clear();
  w.unknown_rules.clear();
  w.missing_references.clear();
  w.checked_segments = 0;
  ++w.rows_generation;
  if (!removal->groups.empty()) {
    AddChanged(w, Snapshot(), removal);
  }
  w.changes.AppendTruncate(std::move(removal));
  ++w.revision;
}

void Writes::SetManifest(const std::shared_ptr<Store>& store,
                         std::shared_ptr<const FileManifest> manifest) {
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  w.manifest = std::move(manifest);
  ++w.revision;
  ResetPin(w);
}

namespace {

KeyProbe::Segment OwnSegmentSource(const HeldSegment& segment,
                                   const LiveSegments& live) {
  const auto id = segment.written.segment->Id();
  return {.id = id, .sub = segment.written.View(), .removed = live.Removed(id)};
}

// The rows of `w` that are not committed yet: its own segments, and the rows
// it buffers or, once its commit is prepared, sealed into its piece.
void AddOwnRows(KeyProbe& probe, const StoreWrites& w,
                const LiveSegments& live) {
  for (const auto& segment : w.own_segments) {
    probe.Add(OwnSegmentSource(segment, live));
  }
  if (w.prepared) {
    if (w.piece.written.segment) {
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
  LockedWrites(std::map<catalog::Oid, StoreWrites>& writes,
               const StoreWrites& own) ABSL_NO_THREAD_SAFETY_ANALYSIS
    : _writes{writes},
      _own{&own} {
    for (auto& w : std::views::values(_writes)) {
      if (&w == _own) {
        w.mutex.Lock();
      } else {
        w.mutex.ReaderLock();
      }
    }
  }

  ~LockedWrites() ABSL_NO_THREAD_SAFETY_ANALYSIS {
    for (auto& w : std::views::values(_writes)) {
      if (&w == _own) {
        w.mutex.Unlock();
      } else {
        w.mutex.ReaderUnlock();
      }
    }
  }

  LockedWrites(const LockedWrites&) = delete;
  LockedWrites& operator=(const LockedWrites&) = delete;

 private:
  std::map<catalog::Oid, StoreWrites>& _writes;
  const StoreWrites* _own;
};

// The rows of a table holding keys, as one transaction sees them: the latest
// committed rows but the ones it removed, and the rows it wrote.
class TableRows {
 public:
  TableRows(const Store& store, const StoreWrites* own)
    : _own{own},
      _live{store.State(), own ? std::span{own->changes.removals}
                               : std::span<const RemovalRun>{}} {}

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

irs::TrackedVector<KeyProbe::Segment> OwnSegments(const StoreWrites& w,
                                                  const LiveSegments& live) {
  irs::TrackedVector<KeyProbe::Segment> segments;
  segments.reserve(w.own_segments.size() + 1);
  for (const auto& segment : w.own_segments) {
    segments.push_back(OwnSegmentSource(segment, live));
  }
  if (w.piece.written.segment) {
    segments.push_back(OwnSegmentSource(w.piece, live));
  }
  return segments;
}

// The references under `spec` of the rows of `w` that are not committed yet.
irs::TrackedVector<duckdb::string_t> OwnReferences(const StoreWrites& w,
                                                   const KeySpec& spec,
                                                   const LiveSegments& live,
                                                   duckdb::StringHeap& heap) {
  irs::TrackedVector<duckdb::string_t> keys;
  AppendReferences(OwnSegments(w, live), spec, heap, keys);
  return keys;
}

irs::TrackedVector<KeyProbe::Segment> AllSegments(const StoreVersion& version) {
  irs::TrackedVector<KeyProbe::Segment> segments;
  segments.reserve(version.Segments().size());
  for (const auto& segment : version.Segments()) {
    segments.push_back({.sub = segment});
  }
  return segments;
}

std::vector<duckdb::Value> LastValuesOf(
  duckdb::ClientContext& context, const catalog::Object& table,
  const KeySpec& spec, std::string_view key,
  std::span<const KeyProbe::Segment> segments) {
  const auto& definition = table.As<catalog::TableDefinition>();
  const connector::ConstraintKeyEncoder encoder{context, spec.key};
  const auto columns = ColumnsToRead(encoder, [&](size_t part) {
    return connector::FindColumn(definition, spec.key.columns[part])->type;
  });
  std::vector<duckdb::Value> values;
  for (const auto& segment : segments | std::views::reverse) {
    KeyProbe probe{spec.key.field};
    probe.Add(KeyProbe::Segment{.sub = segment.sub});
    std::optional<irs::doc_id_t> last;
    probe.ForEach(key, [&](const KeyHolder& holder) {
      last = holder.doc;
      return true;
    });
    if (!last) {
      continue;
    }
    irs::DocumentMaskBuilder row;
    row.Add(*last);
    const auto rows = std::move(row).Finish();
    ScanRows(context, segment.sub, &rows, columns.ids, columns.types,
             [&](duckdb::DataChunk& chunk) {
               values = encoder.ValuesOf(chunk, columns.ids, 0);
             });
    break;
  }
  return values;
}

std::vector<duckdb::Value> LastValuesOf(duckdb::ClientContext& context,
                                        const catalog::Object& table,
                                        const KeySpec& spec,
                                        std::string_view key,
                                        const StoreWrites& w) {
  std::vector<duckdb::Value> values;
  if (w.changes.HasBufferedRows()) {
    connector::ConstraintKeyEncoder encoder{context, spec.key};
    for (auto& chunk : w.changes.collection->Chunks()) {
      ForEachChunkKey(chunk, w.changes.column_ids, encoder, 0,
                      [&](std::string_view own, irs::doc_id_t row) {
                        if (own == key) {
                          values =
                            encoder.ValuesOf(chunk, w.changes.column_ids, row);
                        }
                      });
    }
  }
  if (!values.empty()) {
    return values;
  }
  const auto state = w.store->State();
  state->Open();
  auto segments = AllSegments(*state);
  segments.append_range(OwnSegments(w, LiveSegments{state, {}}));
  return LastValuesOf(context, table, spec, key, segments);
}

struct NewRows {
  NewRows(std::span<const RowsToCheck> rows, const LiveSegments& live) {
    parts.reserve(rows.size());
    for (const auto& [segment, some] : rows) {
      const auto id = segment.Id();
      const auto* removed = live.Removed(id);
      if (!some) {
        whole.insert(id);
        parts.push_back({.id = id, .sub = segment, .removed = removed});
        continue;
      }
      irs::DocumentMaskBuilder others;
      others.AddRange(irs::doc_limits::kMin, segment.Docs());
      others.Subtract(*some);
      irs::DocumentMaskBuilder seen{*some};
      if (removed) {
        others.Merge(*removed);
        seen.Merge(*removed);
      }
      parts.push_back({
        .id = id,
        .sub = segment,
        .removed = &masks.emplace_back(std::move(others).Finish()),
      });
      older.emplace(id, &masks.emplace_back(std::move(seen).Finish()));
    }
  }

  irs::TrackedVector<KeyProbe::Segment> parts;
  irs::TrackedFlatHashSet<uint64_t> whole;
  irs::TrackedFlatHashMap<uint64_t, const irs::DocumentMask*> older;
  irs::TrackedDeque<irs::DocumentMask> masks;
};

template<typename Check>
void CatchUp(const StoreWrites& w, std::shared_ptr<const StoreVersion>& seen,
             bool last, Check&& check) {
  const auto group_rows = w.layout->Options().row_group_size;
  for (auto before = std::numeric_limits<uint64_t>::max();;) {
    auto now = w.store->State();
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

bool KeepsRows(const StoreVersion& now, const StoreVersion& seen) {
  irs::TrackedFlatHashMap<uint64_t, const irs::DocumentMask*> deleted;
  deleted.reserve(now.entries.size());
  for (const auto& entry : now.entries) {
    deleted.emplace(entry->Id(), entry->deleted.get());
  }
  return absl::c_all_of(seen.entries, [&](const auto& entry) {
    const auto it = deleted.find(entry->Id());
    return it != deleted.end() && it->second == entry->deleted.get();
  });
}

}  // namespace

std::string_view Writes::ConstraintOf(const KeySpec& spec) const {
  const auto* index = _transaction.Newest(spec.oid);
  return index ? std::string_view{index->header.name}
               : std::string_view{spec.constraint};
}

void Writes::ThrowDuplicateOrConflict(duckdb::ClientContext& context,
                                      const catalog::RoleAccess& role,
                                      const StoreWrites& w, const KeySpec& spec,
                                      std::string_view key, bool upsert) {
  CheckChanged(w, w.changed);
  const auto& store = *w.store;
  auto newest = store.State();
  WaitFor(newest->tick);
  if (upsert) {
    const auto committed = [&](std::shared_ptr<const StoreVersion> state) {
      const LiveSegments live{std::move(state), w.changes.removals};
      KeyProbe probe{spec.key.field};
      probe.AddLive(live);
      return probe.Exists(key);
    };
    if (committed(std::move(newest)) &&
        !committed(store.VersionAt(Snapshot(), _walks).state)) {
      catalog::ThrowConcurrentUpdate();
    }
  }
  const auto& table = *TableOf(w);
  ThrowDuplicate(context, role, table, spec, ConstraintOf(spec),
                 LastValuesOf(context, table, spec, key, w));
}

std::vector<ReferencingKey> Writes::Referencing(catalog::Oid table) const {
  std::vector<ReferencingKey> keys;
  const auto add = [&](const catalog::Object& child) {
    for (const auto& constraint :
         child.As<catalog::TableDefinition>().constraints) {
      if (constraint.type == catalog::Constraint::Type::Foreign &&
          constraint.referenced_table == table) {
        keys.push_back({.table = &child, .constraint = &constraint});
      }
    }
  };
  _transaction.ForEachNewestReferring(table, catalog::Kind::Table, add);
  if (const auto* self = _transaction.Newest(table);
      self && self->header.kind == catalog::Kind::Table) {
    add(*self);
  }
  return keys;
}

StoreWrites* Writes::Related(const Store& store, StoreWrites& w) {
  if (w.store.get() == &store) {
    return &w;
  }
  return irs::FindIn(_writes, store.GetId());
}

void Writes::CheckReferences(duckdb::ClientContext& context,
                             const catalog::RoleAccess& role, StoreWrites& w,
                             const KeySpec& spec,
                             std::span<const duckdb::string_t> keys,
                             KeepsMissing keeps) {
  const auto* parent = _transaction.Newest(spec.referenced_table);
  const auto throw_missing = [&](const duckdb::string_t& key) {
    const auto& table = *TableOf(w);
    ThrowMissingReference(context, role, table, parent, spec,
                          LastValuesOf(context, table, spec, key.AsView(), w));
  };
  if (!parent) {
    throw_missing(keys.front());
  }
  const auto& store = parent->RunningAs<Store>();
  const TableRows rows{store, Related(store, w)};
  auto probe = rows.Probe(spec.referenced_field);
  for (auto it = keys.begin(); it != keys.end();) {
    const auto end = std::find_if(
      it, keys.end(), [&](const auto& other) { return other != *it; });
    if (!probe.Exists(it->AsView()) && !keeps(*it, end - it)) {
      throw_missing(*it);
    }
    it = end;
  }
  w.referenced_checked.try_emplace(spec.key.field, rows.Live().State());
}

void Writes::KeepReferences(duckdb::ClientContext& context,
                            const std::shared_ptr<Store>& store,
                            duckdb::DataChunk& rows,
                            std::span<const connector::ColumnId> column_ids,
                            const duckdb::Vector& row_ids,
                            std::span<const connector::ColumnId> assigned) {
  if (duckdb::Settings::Get<duckdb::SessionReplicationRoleSetting>(context) ==
      duckdb::ReplicationRole::REPLICA) {
    return;
  }
  const auto layout = LayoutToWrite(*store);
  const auto& parts = layout->Committed();
  for (const auto& spec : parts.keys) {
    if (spec.kind != KeyKind::Reference || spec.validated) {
      continue;
    }
    const bool changes =
      absl::c_any_of(spec.key.columns, [&](connector::ColumnId column) {
        return absl::c_linear_search(assigned, column);
      });
    connector::ConstraintKeyEncoder encoder{context, spec.key};
    auto references =
      encoder.Encode(rows, column_ids).Values<duckdb::string_t>();
    SDB_ASSERT(references.size() <= STANDARD_VECTOR_SIZE);
    const auto segments = PinnedVersion(context, *store).Segments();
    const auto unchanged = changes
                             ? KeptReferences(context, spec, parts.columns,
                                              segments, row_ids, references)
                             : RowSet{}.set();
    const auto positions = row_ids.Values<int64_t>();
    auto& w = EnsureStoreWrites(store);
    absl::MutexLock lock{&w.mutex};
    auto& kept = w.kept_references[spec.key.field];
    irs::containers::ReserveMore(
      kept.before, std::min<size_t>(unchanged.count(), references.size()));
    for (const auto reference : references) {
      const auto row = reference.GetIndex();
      if (unchanged[row] && reference.IsValid()) {
        const auto segment =
          connector::RowPositionIndex(positions.GetValueUnsafe(row));
        auto& keys = Owned(w, segments[segment].Id()) ? kept.own : kept.before;
        keys.push_back(w.statement_heap.CopyBlob(reference.GetValue()));
      }
    }
  }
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
    irs::TrackedVector<duckdb::string_t> keys;
    for (const auto& child : referencing) {
      if (!unique || child.constraint->referenced_key != removed.field) {
        continue;
      }
      const auto& store = child.table->RunningAs<Store>();
      const auto field = child.constraint->oid;
      if (!commit && Defers(field, child.constraint->check_mode)) {
        if (removed.checked != removed.keys.size()) {
          w.referencing_checked.erase(field);
        }
        continue;
      }
      size_t begin = 0;
      if (const auto it = w.referencing_checked.find(field);
          it != w.referencing_checked.end()) {
        if (commit && it->second != store.State()) {
          w.referencing_checked.erase(it);
        } else {
          begin = removed.checked;
        }
      }
      if (begin == removed.keys.size()) {
        continue;
      }
      keys.assign(removed.keys.begin() + begin, removed.keys.end());
      irs::SortTextsInPlace(keys);
      keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
      const TableRows rows{store, Related(store, w)};
      auto probe = rows.Probe(field);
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
          const auto& table = *TableOf(w);
          ThrowStillReferenced(
            context, role, table, *unique, child,
            LastValuesOf(context, table, *unique, key.AsView(), w));
        }
      }
      w.referencing_checked.try_emplace(field, rows.Live().State());
    }
    removed.checked = removed.keys.size();
  }
}

void Writes::CheckKeys(duckdb::ClientContext& context, const Store& store,
                       KeyConflict conflict, const ConflictArbiter* arbiter,
                       const ConflictTarget* upserted) {
  absl::MutexLock all{&_mutex};
  const auto found = _writes.find(store.GetId());
  if (found == _writes.end()) {
    return;
  }
  auto& w = found->second;
  bool checks_at_end = false;
  {
    absl::ReaderMutexLock lock{&w.mutex};
    if (w.keys.empty() && w.removed_keys.empty()) {
      return;
    }
    checks_at_end = w.checks_keys_at_end;
  }
  if (checks_at_end) {
    w.keys_to_check = std::max(w.keys_to_check.value_or(conflict), conflict);
    _statement_checks.store(true, std::memory_order_relaxed);
    return;
  }
  const LockedWrites locked{_writes, w};
  CheckKeys(context, w, conflict, arbiter, upserted);
}

void Writes::CheckKeysAtEnd(catalog::Oid table) {
  if (auto* w = FindStoreWrites(table)) {
    absl::MutexLock lock{&w->mutex};
    w->checks_keys_at_end = true;
  }
}

void Writes::CheckKeys(duckdb::ClientContext& context, StoreWrites& w,
                       KeyConflict conflict, const ConflictArbiter* arbiter,
                       const ConflictTarget* upserted) {
  const auto& role = ConnectionContext::Get(context).Role();
  w.writer = !w.writer || *w.writer == role.role ? role.role : catalog::kPublic;
  if (w.keyed_generation != w.rows_generation) {
    w.buffered_keys.Clear();
    w.keyed_rows = 0;
    w.keyed_generation = w.rows_generation;
  }
  const bool checks_all = w.keyed_rows == 0 && w.checked_segments == 0;
  const bool replica =
    duckdb::Settings::Get<duckdb::SessionReplicationRoleSetting>(context) ==
    duckdb::ReplicationRole::REPLICA;
  struct FreshKeys {
    irs::TrackedVector<duckdb::string_t> keys;
    irs::TrackedVector<irs::doc_id_t> docs;
  };
  duckdb::StringHeap heap;
  irs::TrackedVector<FreshKeys> fresh(w.keys.size());
  const duckdb::idx_t rows =
    w.changes.HasBufferedRows() ? w.changes.collection->Count() : 0;
  if (conflict != KeyConflict::Unique &&
      (rows > w.keyed_rows || w.own_segments.size() > w.checked_segments)) {
    w.merge_inserted = true;
  }
  if (rows > w.keyed_rows) {
    const auto& collection = *w.changes.collection;
    const auto& stored_ids = w.changes.column_ids;
    std::vector<connector::ConstraintKeyEncoder> encoders;
    encoders.reserve(w.keys.size());
    std::vector<connector::ColumnId> column_ids;
    std::vector<duckdb::column_t> positions;
    for (const auto& spec : w.keys) {
      const auto& encoder = encoders.emplace_back(context, spec.key);
      const auto columns =
        ColumnsToRead(encoder, [&](size_t part) { return spec.types[part]; });
      for (const auto id : columns.ids) {
        if (!absl::c_linear_search(column_ids, id)) {
          column_ids.push_back(id);
          positions.push_back(absl::c_find(stored_ids, id) -
                              stored_ids.begin());
        }
      }
    }
    duckdb::ColumnDataScanState scan;
    collection.InitializeScan(scan, std::move(positions));
    duckdb::DataChunk chunk;
    collection.InitializeScanChunk(scan, chunk);
    for (bool more = collection.Seek(w.keyed_rows, scan, chunk); more;
         more = collection.Scan(scan, chunk)) {
      const auto first = std::max(scan.current_row_index, w.keyed_rows);
      const auto skipped = first - scan.current_row_index;
      chunk.Slice(skipped, chunk.size() - skipped);
      for (size_t spec = 0; spec != w.keys.size(); ++spec) {
        auto& [keys, docs] = fresh[spec];
        irs::containers::ReserveMore(docs, chunk.size());
        AppendKeys(
          encoders[spec].Encode(chunk, column_ids),
          w.keys[spec].kind == KeyKind::Reference && !replica ? w.statement_heap
                                                              : heap,
          keys, [&](duckdb::idx_t row) { docs.push_back(first + row); });
      }
    }
  }
  LiveSegments live{w.store->State(), w.changes.removals};
  const auto rows_id = OwnRowsId(w.rows_generation);
  irs::TrackedVector<KeyProbe::Segment> segments;
  segments.reserve(w.own_segments.size() - w.checked_segments);
  for (size_t i = w.checked_segments; i < w.own_segments.size(); ++i) {
    segments.push_back(OwnSegmentSource(w.own_segments[i], live));
  }
  const auto is_arbiter = [&](irs::field_id field) {
    return upserted &&
           absl::c_any_of(
             ConflictKeys(ConnectionContext::Get(context).View(), *TableOf(w),
                          *upserted),
             [&](const ConflictKey& key) { return key.field == field; });
  };
  const KeySpec* refusing = nullptr;
  std::string refused;
  irs::TrackedVector<duckdb::string_t> sorted;
  for (size_t spec = 0; spec != w.keys.size(); ++spec) {
    const auto& key_spec = w.keys[spec];
    std::span<const duckdb::string_t> keys = fresh[spec].keys;
    if (keys.empty() && segments.empty()) {
      continue;
    }
    if (Defers(key_spec.oid, key_spec.check_mode)) {
      w.postponed.insert(key_spec.key.field);
      continue;
    }
    if (key_spec.kind != KeyKind::Unique) {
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
    if (!absl::c_is_sorted(keys)) {
      sorted.assign_range(keys);
      irs::SortTextsInPlace(sorted);
      keys = sorted;
    }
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
    if (!duplicate) {
      continue;
    }
    if (duplicate->repeated && is_arbiter(key_spec.key.field)) {
      ThrowProposedTwice();
    }
    if (!refusing) {
      refusing = &key_spec;
      refused = std::move(duplicate->key);
    }
    if (!upserted) {
      break;
    }
  }
  if (refusing) {
    ThrowDuplicateOrConflict(context, role, w, *refusing, refused,
                             conflict != KeyConflict::Unique);
  }
  for (size_t spec = 0; spec != w.keys.size(); ++spec) {
    w.buffered_keys.Add(w.keys[spec].key.field, fresh[spec].keys,
                        fresh[spec].docs);
  }
  w.keyed_rows = rows;
  w.checked_segments = w.own_segments.size();
  if (replica) {
    ForgetRemovedKeys(w);
    if (checks_all) {
      w.checked.emplace(std::move(live));
    }
    return;
  }
  bool checks_at_end = !w.removed_keys.empty() || !w.kept_references.empty();
  if (w.statement_references.size() < w.keys.size()) {
    w.statement_references.resize(w.keys.size());
  }
  for (size_t spec = 0; spec != w.keys.size(); ++spec) {
    const auto& key_spec = w.keys[spec];
    if (key_spec.kind != KeyKind::Reference ||
        Defers(key_spec.oid, key_spec.check_mode)) {
      continue;
    }
    auto& keys = w.statement_references[spec];
    if (keys.empty()) {
      keys.swap(fresh[spec].keys);
    } else {
      keys.append_range(fresh[spec].keys);
    }
    AppendReferences(segments, key_spec, w.statement_heap, keys);
    checks_at_end = checks_at_end || !keys.empty();
  }
  if (checks_at_end) {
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
    if (const auto conflict = std::exchange(w.keys_to_check, std::nullopt)) {
      const LockedWrites locked{_writes, w};
      CheckKeys(context, w, *conflict, nullptr, nullptr);
    }
  }
  for (auto& [store_id, w] : _writes) {
    const LockedWrites locked{_writes, w};
    const auto& role = ConnectionContext::Get(context).Role();
    for (size_t spec = 0; spec != w.statement_references.size(); ++spec) {
      auto& keys = w.statement_references[spec];
      if (keys.empty()) {
        continue;
      }
      irs::SortTextsInPlace(keys);
      const auto field = w.keys[spec].key.field;
      auto* kept = irs::FindIn(w.kept_references, field);
      if (kept) {
        irs::SortTextsInPlace(kept->before);
        irs::SortTextsInPlace(kept->own);
      }
      CheckReferences(
        context, role, w, w.keys[spec], keys,
        [&](const duckdb::string_t& key, size_t rows) {
          const auto with_key =
            [&](const irs::TrackedVector<duckdb::string_t>& keys) {
              const auto [begin, end] = absl::c_equal_range(keys, key);
              return static_cast<size_t>(end - begin);
            };
          const auto before = kept ? with_key(kept->before) : 0;
          if (before + (kept ? with_key(kept->own) : 0) < rows) {
            return false;
          }
          w.missing_references[field][key.AsView()] += before;
          return true;
        });
      keys.clear();
    }
    for (const auto& [field, kept] : w.kept_references) {
      if (w.postponed.contains(field)) {
        auto& missing = w.missing_references[field];
        for (const auto& key : kept.before) {
          ++missing[key.AsView()];
        }
      }
    }
    w.kept_references.clear();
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
  : _context{context}, _w{w}, _segments{reader.Segments()} {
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
      .proposed =
        std::make_unique<ProposedKeys>(duckdb::Allocator::Get(context)),
    });
    arbiter.key.types = spec.types;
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
      scratch.encoders.emplace_back(_context, arbiter.key);
    }
    scratch.hashes.emplace(duckdb::LogicalType::HASH, STANDARD_VECTOR_SIZE);
  }
  scratch.keys.assign(count * width, std::nullopt);
  for (size_t a = 0; a != width; ++a) {
    const auto& encoded = scratch.encoders[a].Encode(chunk, column_ids);
    duckdb::VectorOperations::Hash(encoded, *scratch.hashes, count);
    const auto keys = encoded.Values<duckdb::string_t>();
    const auto hashes = scratch.hashes->Values<duckdb::hash_t>();
    for (duckdb::idx_t row = 0; row != count; ++row) {
      if (const auto key = keys[row]; key.IsValid()) {
        scratch.keys[row * width + a].emplace(key.GetValue(),
                                              hashes.GetValueUnsafe(row));
      }
    }
  }
}

static bool InsertKey(ProposedKeys::Keys& keys, duckdb::StringHeap& heap,
                      const HashedKey& key) {
  bool is_new = false;
  irs::containers::FindOrMake(keys, key, [&] {
    is_new = true;
    return HashedKey{heap.AddBlob(key.key.AsView()), key.hash};
  });
  return is_new;
}

const ConflictArbiter::Written* ConflictArbiter::WrittenBefore() const {
  return _written
    .Get([&] -> std::unique_ptr<const Written> {
      absl::ReaderMutexLock lock{&_w.mutex};
      if (!_w.checks_keys_at_end) {
        return nullptr;
      }
      const duckdb::idx_t rows =
        _w.changes.HasBufferedRows() ? _w.changes.collection->Count() : 0;
      const auto checked =
        _w.keyed_generation == _w.rows_generation ? _w.keyed_rows : 0;
      if (rows <= checked && _w.own_segments.size() == _w.checked_segments) {
        return nullptr;
      }
      auto written = std::make_unique<Written>(
        LiveSegments{_w.store->State(), _w.changes.removals});
      for (const auto& arbiter : _arbiters) {
        auto& probe = written->segments.emplace_back(arbiter.field);
        for (auto i = _w.checked_segments; i < _w.own_segments.size(); ++i) {
          probe.Add(OwnSegmentSource(_w.own_segments[i], written->live));
        }
      }
      if (rows > checked) {
        written->buffered.resize(_arbiters.size());
        for (auto& keys : written->buffered) {
          keys.reserve(rows - checked);
        }
        const auto& collection = *_w.changes.collection;
        duckdb::ColumnDataScanState scan;
        collection.InitializeScan(scan);
        duckdb::DataChunk chunk;
        collection.InitializeScanChunk(scan, chunk);
        Scratch scratch;
        for (bool more = collection.Seek(checked, scan, chunk); more;
             more = collection.Scan(scan, chunk)) {
          const auto skipped =
            std::max(scan.current_row_index, checked) - scan.current_row_index;
          chunk.Slice(skipped, chunk.size() - skipped);
          Encode(chunk, _w.changes.column_ids, scratch);
          for (size_t i = 0; i != scratch.keys.size(); ++i) {
            if (const auto& key = scratch.keys[i]) {
              InsertKey(written->buffered[i % _arbiters.size()], written->heap,
                        *key);
            }
          }
        }
      }
      return written;
    })
    .get();
}

void ConflictArbiter::ForEachHolder(
  Scratch& scratch, duckdb::idx_t count,
  absl::FunctionRef<void(duckdb::idx_t row, const KeyHolder* holder)> visit)
  const {
  const auto* removed =
    _removed.Get([&] { return CollectRemoved(_w, _segments); }).get();
  const auto* written = WrittenBefore();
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
      if (const auto& key = scratch.keys[row * width + a]; key && !found[row]) {
        rows.emplace_back(key->key.AsView(), row);
      }
    }
    absl::c_sort(rows);
    sorted.assign_range(std::views::keys(rows));
    irs::Resolve(removed != nullptr, [&]<bool kRemoved> {
      arbiter.held.ForEachSorted(
        sorted, scratch.rest, [&](size_t i, const KeyHolder& holder) {
          if constexpr (kRemoved) {
            if (removed->Contains(holder.segment, holder.doc)) {
              return;
            }
          }
          if (const auto row = rows[i].second; !found[row]) {
            found.set(row);
            visit(row, &holder);
          }
        });
    });
    if (own) {
      for (const auto row : std::views::values(rows)) {
        if (found[row]) {
          continue;
        }
        _w.buffered_keys.ForEach(
          arbiter.field, *scratch.keys[row * width + a],
          [&](irs::doc_id_t doc) {
            if (doc >= _own->docs ||
                (_own->removed && _own->removed->Contains(doc)) ||
                (removed && removed->Contains(_own->index, doc))) {
              return true;
            }
            found.set(row);
            const KeyHolder holder{.segment = _own->index, .doc = doc};
            visit(row, &holder);
            return false;
          });
      }
    }
    if (!written) {
      continue;
    }
    std::erase_if(rows, [&](const auto& row) { return found[row.second]; });
    sorted.assign_range(std::views::keys(rows));
    const auto take = [&](duckdb::idx_t row) {
      if (!found[row]) {
        found.set(row);
        visit(row, nullptr);
      }
    };
    written->segments[a].ForEachSorted(
      sorted, scratch.rest,
      [&](size_t i, const KeyHolder&) { take(rows[i].second); });
    if (!written->buffered.empty()) {
      for (const auto row : std::views::values(rows)) {
        if (written->buffered[a].contains(*scratch.keys[row * width + a])) {
          take(row);
        }
      }
    }
  }
}

bool ProposedKeys::Shard::Insert(const HashedKey& key) {
  return InsertKey(keys, heap, key);
}

bool ProposedKeys::Contains(const HashedKey& key) const {
  const auto& shard = _shards[ShardIndex(key)];
  absl::ReaderMutexLock lock{&shard.mutex};
  return shard.keys.contains(key);
}

bool ConflictArbiter::Propose(Scratch& scratch, duckdb::idx_t row) {
  const auto width = _arbiters.size();
  const auto keys = std::span{scratch.keys}.subspan(row * width, width);
  if (scratch.rejecting != Scratch::kNone) {
    const auto& key = keys[scratch.rejecting];
    if (key && _arbiters[scratch.rejecting].proposed->Contains(*key)) {
      return false;
    }
    scratch.rejecting = Scratch::kNone;
  }
  absl::InlinedVector<ProposedKeys::Shard*, 4> shards;
  for (size_t a = 0; a != width; ++a) {
    if (keys[a]) {
      shards.push_back(&_arbiters[a].proposed->Of(*keys[a]));
    }
  }
  irs::containers::SortUnique(shards);
  for (auto* shard : shards) {
    shard->mutex.lock();
  }
  absl::Cleanup unlock = [&] ABSL_NO_THREAD_SAFETY_ANALYSIS {
    for (auto* shard : shards) {
      shard->mutex.unlock();
    }
  };
  absl::InlinedVector<
    std::pair<ProposedKeys::Shard*, ProposedKeys::Keys::iterator>, 4>
    added;
  added.reserve(width);
  absl::Cleanup take_back = [&] ABSL_NO_THREAD_SAFETY_ANALYSIS {
    for (const auto& [shard, key] : added) {
      shard->keys.erase(key);
    }
  };
  for (size_t a = 0; a != width; ++a) {
    if (!keys[a]) {
      continue;
    }
    auto& shard = _arbiters[a].proposed->Of(*keys[a]);
    const auto [key, is_new] = shard.keys.insert(*keys[a]);
    if (!is_new) {
      scratch.rejecting = a;
      return false;
    }
    added.emplace_back(&shard, key);
  }
  for (const auto& [shard, key] : added) {
    key->key = shard->heap.AddBlob(key->key.AsView());
  }
  std::move(take_back).Cancel();
  return true;
}

void ConflictArbiter::ProposeByShard(
  Scratch& scratch, size_t arbiter,
  const std::bitset<STANDARD_VECTOR_SIZE>& skip, duckdb::idx_t count,
  absl::FunctionRef<void(duckdb::idx_t row, bool inserted)> proposed) {
  const auto width = _arbiters.size();
  const auto key_of = [&](duckdb::idx_t row) -> const auto& {
    return scratch.keys[row * width + arbiter];
  };
  const auto proposes = [&](duckdb::idx_t row) {
    return !skip[row] && key_of(row);
  };
  const auto shard_of = [&](duckdb::idx_t row) {
    return ProposedKeys::ShardIndex(*key_of(row));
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
      proposed(rows[i], shard.Insert(*key_of(rows[i])));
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
                [&](duckdb::idx_t row, const KeyHolder*) { held.set(row); });
  std::bitset<STANDARD_VECTOR_SIZE> admit;
  if (_arbiters.size() == 1) {
    for (duckdb::idx_t row = 0; row != count; ++row) {
      admit[row] = !held[row] && !scratch.keys[row];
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
                [&](duckdb::idx_t row, const KeyHolder* holder) {
                  if (!holder) {
                    ThrowProposedTwice();
                  }
                  holders.emplace_back(row, *holder);
                });
  ProposeOnce(scratch, count);
  for (const auto& [row, holder] : holders) {
    replaced(row, holder);
  }
}

void ConflictArbiter::Propose(duckdb::DataChunk& chunk,
                              std::span<const connector::ColumnId> column_ids,
                              Scratch& scratch) {
  const auto count = chunk.size();
  Encode(chunk, column_ids, scratch);
  if (WrittenBefore()) {
    ForEachHolder(scratch, count, [](duckdb::idx_t, const KeyHolder* holder) {
      if (!holder) {
        ThrowProposedTwice();
      }
    });
  }
  ProposeOnce(scratch, count);
}

void ConflictArbiter::ProposeOnce(Scratch& scratch, duckdb::idx_t count) {
  for (size_t a = 0; a != _arbiters.size(); ++a) {
    ProposeByShard(scratch, a, {}, count, [](duckdb::idx_t, bool inserted) {
      if (!inserted) {
        ThrowProposedTwice();
      }
    });
  }
}

void Writes::CatchUpKey(duckdb::ClientContext& context, StoreWrites& w,
                        StoreWrites::VerifiedKey& verified, bool last) {
  const auto& spec = verified.spec;
  if (!UniqueSpec(w, spec.key.field)) {
    return;
  }
  CatchUp(w, verified.state, last,
          [&](const std::shared_ptr<const StoreVersion>& state,
              std::span<const RowsToCheck> rows) {
            const LiveSegments now{state, w.changes.removals};
            const NewRows added{rows, now};
            KeyProbe existing{spec.key.field};
            for (const auto& live_segment : now.Segments()) {
              const auto id = live_segment.segment->Id();
              if (added.whole.contains(id)) {
                continue;
              }
              const auto older = added.older.find(id);
              existing.Add(KeyProbe::Segment{
                .id = id,
                .sub = *live_segment.segment,
                .removed = older == added.older.end() ? live_segment.removed
                                                      : older->second,
              });
            }
            AddOwnRows(existing, w, now);
            if (const auto duplicate =
                  FindDuplicate(context, spec, added.parts, {}, existing)) {
              const auto& table = *TableOf(w);
              ThrowNotUnique(context, table, spec, ConstraintOf(spec),
                             LastValuesOf(context, table, spec, duplicate->key,
                                          added.parts));
            }
          });
}

void Writes::CatchUpReference(duckdb::ClientContext& context, StoreWrites& w,
                              StoreWrites::VerifiedReference& verified,
                              const catalog::Object* table, bool last) {
  const auto& spec = verified.spec;
  const auto* parent = _transaction.Newest(spec.referenced_table);
  if (!table || !parent) {
    Lose(w);
  }
  const auto& role = WriterAccess(context, verified.role);
  const auto& store = parent->RunningAs<Store>();
  const TableRows referenced{store, Related(store, w)};
  auto probe = referenced.Probe(spec.referenced_field);
  const auto check = [&](std::span<const KeyProbe::Segment> segments) {
    ForEachSegmentKey(segments, spec.key.field,
                      [&](std::string_view key, size_t) {
                        if (!probe.Exists(key)) {
                          ThrowMissingReference(
                            context, role, *table, parent, spec,
                            LastValuesOf(context, *table, spec, key, segments));
                        }
                        return true;
                      });
  };
  const auto& state = referenced.Live().State();
  if (!verified.state || !KeepsRows(*state, *verified.referenced)) {
    auto read = w.store->Read(OwnOf(w));
    check(AllSegments(read.Version()));
    verified.state = std::move(read.state);
    verified.referenced = state;
    return;
  }
  CatchUp(w, verified.state, last,
          [&](const std::shared_ptr<const StoreVersion>& now,
              std::span<const RowsToCheck> rows) {
            check(NewRows{rows, LiveSegments{now, w.changes.removals}}.parts);
          });
}

void Writes::CatchUpVerified(duckdb::ClientContext& context, StoreWrites& w,
                             bool last) {
  for (auto& verified : w.verified_keys) {
    CatchUpKey(context, w, verified, last);
  }
  if (w.verified_references.empty() && w.verified_rules.empty()) {
    return;
  }
  const auto* table = TableOf(w);
  for (auto& verified : w.verified_references) {
    CatchUpReference(context, w, verified, table, last);
  }
  if (!table) {
    return;
  }
  for (auto& [rules, state] : w.verified_rules) {
    CatchUp(w, state, last,
            [&](const std::shared_ptr<const StoreVersion>&,
                std::span<const RowsToCheck> rows) {
              CheckRules(context, *table, rules, rows, RuleCheck::AlteredTable);
            });
  }
}

void Writes::VerifyReferences(duckdb::ClientContext& context,
                              const catalog::Object& table,
                              const KeySpec& spec) {
  auto& w = EnsureStoreWrites(std::static_pointer_cast<Store>(table.running));
  absl::MutexLock all{&_mutex};
  const LockedWrites locked{_writes, w};
  auto& verified =
    w.verified_references.emplace_back(StoreWrites::VerifiedReference{
      .spec = spec, .role = ConnectionContext::Get(context).Role().role});
  CatchUpReference(context, w, verified, &table, true);
}

void Writes::VerifyUniqueKey(duckdb::ClientContext& context,
                             const catalog::Object& table,
                             const KeySpec& spec) {
  const auto store = std::static_pointer_cast<Store>(table.running);
  auto read = LatestView(context, *store);
  const auto segments = AllSegments(read.Version());
  ForEachSegmentKey(
    segments, spec.key.field, [&](std::string_view key, size_t rows) {
      if (rows > 1) {
        ThrowNotUnique(context, table, spec, ConstraintOf(spec),
                       LastValuesOf(context, table, spec, key, segments));
      }
      return true;
    });
  auto& w = EnsureStoreWrites(store);
  absl::MutexLock lock{&w.mutex};
  w.verified_keys.push_back({.spec = spec, .state = std::move(read.state)});
}

void Writes::VerifyRules(duckdb::ClientContext& context,
                         const catalog::Object& table,
                         std::vector<catalog::Oid> rules,
                         bool snapshot_checked) {
  const auto store = std::static_pointer_cast<Store>(table.running);
  auto& w = EnsureStoreWrites(store);
  StoreWrites::VerifiedRules verified{.rules = std::move(rules)};
  const auto check = [&](std::span<const RowsToCheck> rows) {
    CheckRules(context, table, verified.rules, rows, RuleCheck::AlteredTable);
  };
  if (snapshot_checked) {
    {
      absl::MutexLock lock{&w.mutex};
      verified.state =
        w.rebuilt ? w.rebuilt : store->VersionAt(Snapshot(), _walks).state;
    }
    CatchUp(w, verified.state, false,
            [&](const std::shared_ptr<const StoreVersion>&,
                std::span<const RowsToCheck> rows) { check(rows); });
  } else {
    auto read = LatestView(context, *store);
    check(RowsSince(read.Version(), StoreVersion{}));
    verified.state = std::move(read.state);
  }
  absl::MutexLock lock{&w.mutex};
  w.verified_rules.push_back(std::move(verified));
}

void Writes::CheckTruncated(const catalog::RoleAccess& role, StoreWrites& w) {
  for (const auto& child : Referencing(w.store->GetId())) {
    const auto* related = Related(child.table->RunningAs<Store>(), w);
    if (related == &w || (related && related->changes.truncate)) {
      continue;
    }
    const auto& name = TableOf(w)->header.name;
    if (!catalog::Sees(_transaction.View(), role, *child.table)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("cannot truncate a table referenced in a foreign key "
                "constraint"),
        ERR_DETAIL("Another table references \"", name, "\"."));
    }
    const auto& child_name = child.table->header.name;
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("cannot truncate a table referenced in a foreign key "
              "constraint"),
      ERR_DETAIL("Table \"", child_name, "\" references \"", name, "\"."),
      ERR_HINT("Truncate table \"", child_name,
               "\" at the same time, or use TRUNCATE ... CASCADE."));
  }
}

void Writes::CheckOwnUnique(duckdb::ClientContext& context,
                            const catalog::RoleAccess& role, StoreWrites& w,
                            const KeySpec& spec,
                            std::span<const KeyProbe::Segment> segments,
                            const LiveSegments& live) {
  KeyProbe fresh{spec.key.field};
  const bool known = w.checked && !w.postponed.contains(spec.key.field);
  fresh.AddLive(live, known ? &*w.checked : nullptr);
  if (fresh.Empty() && known) {
    return;
  }
  if (auto duplicate = FindDuplicate(context, spec, segments, {}, fresh)) {
    ThrowDuplicateOrConflict(context, role, w, spec, duplicate->key,
                             w.merge_inserted);
  }
  w.postponed.erase(spec.key.field);
}

void Writes::CheckOwnReferences(duckdb::ClientContext& context,
                                const catalog::RoleAccess& role, StoreWrites& w,
                                const KeySpec& spec, const LiveSegments& live) {
  duckdb::StringHeap heap;
  if (const auto keys = OwnReferences(w, spec, live, heap); !keys.empty()) {
    w.referenced_checked.erase(spec.key.field);
    const auto* missing = irs::FindIn(w.missing_references, spec.key.field);
    CheckReferences(context, role, w, spec, keys,
                    [&](const duckdb::string_t& key, size_t rows) {
                      const auto* found =
                        missing ? irs::FindIn(*missing, key.AsView()) : nullptr;
                      return found && *found >= rows;
                    });
  }
  w.postponed.erase(spec.key.field);
}

bool Writes::Defers(catalog::Oid constraint,
                    duckdb::ConstraintCheckMode mode) const noexcept {
  if (!duckdb::IsDeferrable(mode)) {
    return false;
  }
  const auto it = _own_deferred.find(constraint);
  return it != _own_deferred.end()
           ? it->second
           : _all_deferred.value_or(mode ==
                                    duckdb::ConstraintCheckMode::DEFERRED);
}

void Writes::SetConstraints(duckdb::ClientContext& context,
                            std::span<const catalog::Oid> constraints,
                            bool deferred) {
  for (const auto constraint : constraints) {
    _own_deferred.insert_or_assign(constraint, deferred);
  }
  if (!deferred) {
    CheckPostponed(context);
  }
}

void Writes::SetAllConstraints(duckdb::ClientContext& context, bool deferred) {
  _all_deferred = deferred;
  _own_deferred.clear();
  if (!deferred) {
    CheckPostponed(context);
  }
}

void Writes::CheckPostponed(duckdb::ClientContext& context) {
  absl::MutexLock all{&_mutex};
  for (auto& [store_id, w] : _writes) {
    const LockedWrites locked{_writes, w};
    const auto& role = WriterAccess(context, w.writer);
    const auto is_due = [&](const KeySpec& spec) {
      return w.postponed.contains(spec.key.field) &&
             !Defers(spec.oid, spec.check_mode);
    };
    if (absl::c_any_of(w.keys, is_due)) {
      if (w.changes.HasBufferedRows()) {
        FlushRows(context, w, *LayoutToPack(w));
        ++w.revision;
      }
      const LiveSegments live{w.store->State(), w.changes.removals};
      const auto segments = OwnSegments(w, live);
      for (const auto& spec : w.keys) {
        if (!is_due(spec)) {
          continue;
        }
        if (spec.kind == KeyKind::Unique) {
          CheckOwnUnique(context, role, w, spec, segments, live);
        } else {
          CheckOwnReferences(context, role, w, spec, live);
        }
      }
    }
    CheckRemovedKeys(context, role, w, false);
  }
}

void Writes::CatchUpKeys(duckdb::ClientContext& context, StoreWrites& w) {
  if (w.keys.empty() && !w.removed_rows && !w.changes.truncate) {
    return;
  }
  const auto& role = WriterAccess(context, w.writer);
  std::optional<LiveSegments> live;
  const auto now = [&] -> const LiveSegments& {
    if (!live) {
      live.emplace(w.store->State(), w.changes.removals);
    }
    return *live;
  };
  if (HasUniqueKeys(w) &&
      (!w.own_segments.empty() || w.piece.written.segment)) {
    const auto segments = OwnSegments(w, now());
    for (const auto& spec : w.keys) {
      if (spec.kind != KeyKind::Unique) {
        continue;
      }
      CheckOwnUnique(context, role, w, spec, segments, now());
    }
  }
  const bool replica =
    duckdb::Settings::Get<duckdb::SessionReplicationRoleSetting>(context) ==
    duckdb::ReplicationRole::REPLICA;
  for (const auto& spec : w.keys) {
    if (replica || spec.kind != KeyKind::Reference) {
      continue;
    }
    const auto* parent = _transaction.Newest(spec.referenced_table);
    if (parent && !w.postponed.contains(spec.key.field)) {
      const auto checked = w.referenced_checked.find(spec.key.field);
      if (checked != w.referenced_checked.end() &&
          checked->second == parent->RunningAs<Store>().State()) {
        continue;
      }
    }
    CheckOwnReferences(context, role, w, spec, now());
  }
  if (w.changes.truncate) {
    CheckTruncated(role, w);
  } else if (w.removed_rows && !replica) {
    for (const auto& reference : Referencing(w.store->GetId())) {
      const auto field = reference.constraint->referenced_key;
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
      RowKeyReader rows{context, *spec};
      const auto collect = [&](const irs::SegmentView& segment,
                               const irs::DocumentMask* removed) {
        if (removed) {
          rows.Append(segment, *removed, w.removed_heap, it->keys);
        }
      };
      for (const auto& live_segment : now().Segments()) {
        collect(*live_segment.segment, live_segment.removed);
      }
      for (const auto& segment : w.own_segments) {
        collect(segment.written.View(),
                now().Removed(segment.written.segment->Id()));
      }
    }
    CheckRemovedKeys(context, role, w, true);
  }
  if (live) {
    w.checked.emplace(std::move(*live));
  }
}

StoreRead Writes::LatestView(duckdb::ClientContext& context, Store& store) {
  const auto& table = store;
  auto* w = FindStoreWrites(store.GetId());
  if (!w) {
    return table.Read({});
  }
  absl::MutexLock lock{&w->mutex};
  if (HasIndexedRows(*w)) {
    FlushRows(context, *w, *LayoutToPack(*w));
  }
  return table.Read(OwnOf(*w));
}

bool Writes::Truncates(const Store& store) const {
  const auto* w = FindStoreWrites(store.GetId());
  return w && w->changes.truncate;
}

bool Writes::HasChanges() const {
  return absl::c_any_of(_writes, [](const auto& entry) {
    return ChangesRows(entry.second) || HasVerified(entry.second);
  });
}

bool Writes::WritesRows(const Store& store) const {
  const auto* w = FindStoreWrites(store.GetId());
  return w && w->prepared;
}

void Writes::PrepareCommit(duckdb::ClientContext& context) {
  CheckStatement(context);
  for (const auto& [store_id, w] : _writes) {
    CheckChanged(w, w.changed);
  }
  const auto parallel = irs::On(context);
  for (auto& [store_id, w] : _writes) {
    auto& changes = w.changes;
    if (!ChangesRows(w)) {
      continue;
    }
    AdoptLayout(w, LayoutToPack(w));
    CheckLayout(w);
    if (w.prepared) {
      if (w.piece.written.segment && !w.layout->Complete(w.piece.holds)) {
        BuildPiece(context, w, *w.layout);
      }
      continue;
    }
    const bool logged = w.store->IsDurable();
    if (changes.HasBufferedRows() || !changes.removals.empty()) {
      SDB_IF_FAILURE("search_feed_pending_fails") {
        THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
      }
    }
    if (!w.layout->IsTable()) {
      SDB_IF_FAILURE("Search::FailOnCommit") {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("debug failure point"));
      }
    }
    if (changes.HasBufferedRows() && w.store->OverBudget()) {
      FlushRows(context, w, *w.layout);
    }
    if (changes.HasBufferedRows()) {
      const auto rows_id = OwnRowsId(w.rows_generation);
      w.piece_removed = TakeRowRemovals(changes.removals, rows_id);
      w.piece_rows = std::move(changes.collection);
      w.piece_id = irs::NextSegmentId(catalog::SegmentIds());
      const auto chunks = BuildPiece(context, w, *w.layout);
      if (logged) {
        w.rows.columns = changes.column_ids;
        w.rows.chunks = chunks;
        w.rows.scan = [&w](ChunkVisit visit) {
          ForEachLiveChunk(*w.piece_rows, w.piece_removed.get(), visit);
        };
        PackRows(w.rows, kLogFrameBytes, parallel);
      }
      const auto* piece = w.piece.written.segment.get();
      const std::array<irs::DocMap, 1> sealed{
        irs::DocMap{.source = rows_id,
                    .target = w.piece_id,
                    .mask = w.piece_removed,
                    .rank_end = piece ? piece->Docs() : 0}};
      CarrySegmentPatches(changes.patches, rows_id, sealed);
      changes.ClearBufferedRows();
    }
    UniteRemovals(changes.removals);
    parallel(changes.patches.size(),
             [&](size_t p) { UniteRows(changes.patches[p]); });
    if (logged) {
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
      CheckNewRules(context, w);
      CatchUpKeys(context, w);
      SDB_PARK_ONCE_ON_FAILURE("search_commit_prepared");
    }
    CatchUpVerified(context, w, false);
  }
}

const StoreWrites* Writes::FindDropped() const noexcept {
  for (const auto& [_, w] : _writes) {
    if (w.prepared && w.store->IsDropped()) {
      return &w;
    }
  }
  return nullptr;
}

void Writes::CheckLayout(const StoreWrites& w) {
  const auto& layout = *w.layout;
  if (w.store->IsDropped() || !FitsLayout(w, layout) ||
      absl::c_any_of(w.own_segments,
                     [&](const HeldSegment& segment) {
                       return !layout.Complete(segment.holds);
                     }) ||
      absl::c_any_of(w.changes.patches, [&](const SegmentPatch& patch) {
        return absl::c_any_of(patch.fields, [&](const irs::FieldPatch& field) {
          return layout.ReadsColumn(field.field);
        });
      })) {
    Lose(w);
  }
}

void Writes::CheckNewRules(duckdb::ClientContext& context, StoreWrites& w) {
  const auto rules = UnknownRules(w, *w.layout);
  if (rules.empty()) {
    return;
  }
  const auto* table = TableOf(w);
  if (!table) {
    Lose(w);
  }
  auto newest = *table;
  newest.definition = w.layout->Definition();
  const auto read = w.store->Read(OwnOf(w));
  CheckRules(context, newest, rules, OwnRows(w, read.Version()),
             RuleCheck::WrittenRows);
  w.checked_rules.append_range(rules);
}

void Writes::AddLocked(Stores& stores) const {
  for (const auto& [store_id, w] : _writes) {
    if (w.prepared || HasVerified(w)) {
      stores.push_back(w.store.get());
    }
    if (w.prepared && (w.removed_rows || w.changes.truncate)) {
      for (const auto& child : Referencing(store_id)) {
        stores.push_back(&child.table->RunningAs<Store>());
      }
    }
    for (const auto& verified : w.verified_references) {
      if (const auto* parent =
            _transaction.Newest(verified.spec.referenced_table)) {
        stores.push_back(&parent->RunningAs<Store>());
      }
    }
  }
}

bool Writes::Validate(duckdb::ClientContext& context,
                      const NextLayouts& layouts) {
  for (auto& [store_id, w] : _writes) {
    if (!w.prepared) {
      continue;
    }
    const auto next = layouts.find(store_id);
    const auto& layout =
      next == layouts.end() ? w.store->LockedLayout() : next->second.layout;
    if (w.layout != layout) {
      AdoptLayout(w, layout);
    }
    CheckLayout(w);
    if ((w.piece.written.segment && !w.layout->Complete(w.piece.holds)) ||
        !UnknownRules(w, *w.layout).empty()) {
      return false;
    }
  }
  for (auto& [store_id, w] : _writes) {
    if (!w.prepared) {
      continue;
    }
    SDB_PARK_ONCE_ON_FAILURE("search_commit_validated");
    auto& table = *w.store;
    if (w.alone && table.LastWrite() > Snapshot()) {
      Lose(w);
    }
    CheckChanged(w, w.changed);
    if (!w.changes.removals.empty()) {
      SDB_ASSERT(w.changes.removals.size() == 1);
      auto& rows = w.changes.removals.front().rows;
      rows = table.Resolve(rows);
    }
    if (!w.changes.patches.empty()) {
      w.changes.patches = table.Resolve(std::move(w.changes.patches));
      if (table.IsDurable()) {
        PackPatches(w.changes.patches, kLogFrameBytes, irs::On(context));
      }
    }
  }
  for (auto& [store_id, w] : _writes) {
    if (w.prepared) {
      CatchUpKeys(context, w);
    }
    CatchUpVerified(context, w, true);
  }
  return true;
}

std::vector<LogSection> Writes::TakeLog() {
  std::vector<LogSection> sections;
  for (auto& [store_id, w] : _writes) {
    if (!w.prepared) {
      continue;
    }
    w.commit = StoreCommit{
      .piece = std::move(w.piece),
      .segments = std::move(w.own_segments),
      .removal = w.changes.removals.empty()
                   ? nullptr
                   : std::move(w.changes.removals.front().rows),
      .patches = std::move(w.changes.patches),
      .manifest = std::move(w.manifest),
      .replaces_rows = w.replaces_rows,
      .insertion_order = w.insertion_order,
    };
    if (w.store->IsDurable()) {
      sections.push_back({
        .relation = store_id,
        .delta = w.store->CommitDelta(w.commit, std::move(w.rows)),
      });
    }
  }
  return sections;
}

void Writes::Apply(duckdb::ClientContext& context, Tick tick) {
  for (auto& [store_id, w] : _writes) {
    if (w.prepared) {
      auto& table = *w.store;
      const bool added = !w.commit.segments.empty();
      SDB_PARK_ONCE_ON_FAILURE("pause_search_commit_apply");
      if (table.Apply(context, tick, std::move(w.commit))) {
        QueueReleaseCleanup(w.store, tick);
      }
      if (added) {
        table.NudgeCompaction();
      }
      w.transactions.clear();
      w.piece_rows.reset();
    }
  }
}

void Writes::Finish() noexcept {
  for (auto& [store_id, w] : _writes) {
    if (w.prepared) {
      SDB_PARK_ONCE_ON_FAILURE("pause_search_commit_before_build_truncate");
      SDB_WAIT_ON_FAILURE("pause_search_commit_after_irs");
      if (!w.layout->IsTable()) {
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
}

}  // namespace sdb::search
