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

#include "search/table_keys.h"

#include <absl/algorithm/container.h>

#include <bitset>
#include <iresearch/common/vector_size.hpp>
#include <iresearch/formats/posting/reader.hpp>
#include <iresearch/index/docs_mask/docs_mask.hpp>
#include <iresearch/parser/constraints/foreign_key_constraint.hpp>
#include <iresearch/parser/constraints/unique_constraint.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <numeric>

#include "catalog/base_catalog.h"
#include "catalog/dependency.h"
#include "catalog/entry/search_table.h"
#include "connector/column_id.h"
#include "connector/constraint_keys.h"
#include "search/store.h"

namespace sdb::search {
namespace {

irs::bytes_view Bytes(std::string_view key) noexcept {
  return {reinterpret_cast<const irs::byte_type*>(key.data()), key.size()};
}

std::string_view Chars(irs::bytes_view term) noexcept {
  return {reinterpret_cast<const char*>(term.data()), term.size()};
}

const irs::TermReader* KeyField(const irs::SegmentView& sub,
                                irs::field_id field) {
  for (const auto* reader : sub.Fields(field)) {
    if (reader->meta().dict == connector::kConstraintKeyDict) {
      return reader;
    }
  }
  return nullptr;
}

const catalog::SearchTableEntry* TableByOid(
  const catalog::SearchTableEntry& table, duckdb::idx_t oid,
  duckdb::CatalogTransaction transaction) {
  if (!oid) {
    return nullptr;
  }
  const auto entry =
    table.catalog.Cast<catalog::BaseCatalog>().Oids().Find(transaction, oid);
  if (!entry || !catalog::IsSearchTable(*entry)) {
    return nullptr;
  }
  return &entry->Cast<catalog::SearchTableEntry>();
}

const catalog::SearchTableEntry* ReferencedTable(
  const catalog::SearchTableEntry& table,
  const duckdb::ForeignKeyConstraint& fk,
  duckdb::CatalogTransaction transaction) {
  if (fk.info.type == duckdb::ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE) {
    return &table;
  }
  return TableByOid(table, catalog::ReferencedTableOid(table, fk), transaction);
}

const duckdb::Constraint* ReferencedKey(
  const catalog::SearchTableEntry& parent,
  std::span<const duckdb::Identifier> columns) {
  const auto& parent_columns = parent.GetColumns();
  for (const auto& constraint : parent.GetConstraints()) {
    if (constraint->type != duckdb::ConstraintType::UNIQUE) {
      continue;
    }
    const auto indexes =
      constraint->Cast<duckdb::UniqueConstraint>().GetLogicalIndexes(
        parent_columns);
    if (indexes.size() == columns.size() &&
        absl::c_all_of(columns, [&](const duckdb::Identifier& name) {
          return parent_columns.ColumnExists(name) &&
                 absl::c_linear_search(
                   indexes, parent_columns.GetColumn(name).Logical());
        })) {
      return constraint.get();
    }
  }
  return nullptr;
}

}  // namespace

TableKeys ResolveTableKeys(const catalog::SearchTableEntry& table,
                           duckdb::CatalogTransaction transaction) {
  TableKeys keys;
  const auto& columns = table.GetColumns();
  const auto add_column = [&](KeySpec& spec,
                              const duckdb::ColumnDefinition& column) {
    spec.key.columns.push_back(connector::TableColumnId(column));
    spec.names.push_back(column.Name().GetIdentifierName());
    spec.types.push_back(column.Type());
  };
  for (const auto& constraint : table.GetConstraints()) {
    if (constraint->type == duckdb::ConstraintType::UNIQUE) {
      const auto& unique = constraint->Cast<duckdb::UniqueConstraint>();
      KeySpec spec{.kind = KeyKind::Unique,
                   .key = {.field = constraint->oid},
                   .constraint = constraint->constraint_name,
                   .deferred = unique.IsDeferred()};
      for (const auto index : unique.GetLogicalIndexes(columns)) {
        add_column(spec, columns.GetColumn(index));
      }
      keys.specs.push_back(std::move(spec));
      continue;
    }
    if (constraint->type != duckdb::ConstraintType::FOREIGN_KEY) {
      continue;
    }
    const auto& fk = constraint->Cast<duckdb::ForeignKeyConstraint>();
    if (!fk.info.IsAppendConstraint()) {
      continue;
    }
    KeySpec spec{.kind = KeyKind::Reference,
                 .key = {.field = constraint->oid},
                 .constraint = constraint->constraint_name,
                 .referenced = fk.info.table};
    const auto* parent = ReferencedTable(table, fk, transaction);
    const auto* referenced =
      parent ? ReferencedKey(*parent, fk.pk_columns) : nullptr;
    if (parent && !referenced) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_FOREIGN_KEY),
        ERR_MSG("there is no unique constraint matching given keys for "
                "referenced table \"",
                parent->name.GetIdentifierName(), "\""));
    }
    if (!referenced) {
      for (const auto& name : fk.fk_columns) {
        add_column(spec, columns.GetColumn(name));
      }
      keys.specs.push_back(std::move(spec));
      continue;
    }
    spec.self_reference =
      fk.info.type == duckdb::ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE;
    spec.referenced_table = parent->oid;
    spec.referenced_field = referenced->oid;
    const auto& parent_columns = parent->GetColumns();
    const auto indexes =
      referenced->Cast<duckdb::UniqueConstraint>().GetLogicalIndexes(
        parent_columns);
    spec.key.columns.reserve(indexes.size());
    spec.names.reserve(indexes.size());
    spec.types.reserve(indexes.size());
    std::vector<duckdb::LogicalType> own_types;
    own_types.reserve(indexes.size());
    for (const auto index : indexes) {
      const auto& parent_column = parent_columns.GetColumn(index);
      const auto at =
        absl::c_find_if(fk.pk_columns,
                        [&](const auto& name) {
                          return parent_columns.GetColumn(name).Logical() ==
                                 index;
                        }) -
        fk.pk_columns.begin();
      const auto& column = columns.GetColumn(fk.fk_columns[at]);
      spec.key.columns.push_back(connector::TableColumnId(column));
      spec.names.push_back(column.Name().GetIdentifierName());
      spec.types.push_back(parent_column.Type());
      own_types.push_back(column.Type());
    }
    if (!absl::c_equal(own_types, spec.types,
                       [](const auto& own, const auto& referenced) {
                         return own == referenced &&
                                duckdb::StringType::GetCollation(own) ==
                                  duckdb::StringType::GetCollation(referenced);
                       })) {
      spec.key.types = spec.types;
    }
    auto referencing = std::make_shared<const Referencing>(
      Referencing{.table = table.Storage()->GetId(),
                  .field = spec.key.field,
                  .referenced = spec.referenced_field});
    parent->Storage()->AddReferencing(referencing);
    keys.referencing.push_back(std::move(referencing));
    keys.specs.push_back(std::move(spec));
  }
  return keys;
}

const catalog::SearchTableEntry* ReferencedTable(
  const catalog::SearchTableEntry& table, const KeySpec& spec,
  duckdb::CatalogTransaction transaction) {
  return TableByOid(table,
                    spec.self_reference ? table.oid : spec.referenced_table,
                    transaction);
}

std::vector<ReferencingKey> LiveReferencing(
  const catalog::SearchTableEntry& table,
  std::span<const std::shared_ptr<const Referencing>> referencing,
  irs::field_id field, duckdb::CatalogTransaction transaction) {
  std::vector<ReferencingKey> live;
  auto& oids = table.catalog.Cast<catalog::BaseCatalog>().Oids();
  for (const auto& reference : referencing) {
    if (reference->referenced != field ||
        absl::c_any_of(live, [&](const ReferencingKey& key) {
          return key.table->oid == reference->table &&
                 key.spec->key.field == reference->field;
        })) {
      continue;
    }
    auto entry = oids.Find(transaction, reference->table);
    if (!entry || !catalog::IsSearchTable(*entry)) {
      continue;
    }
    auto& child = entry->Cast<catalog::SearchTableEntry>();
    const auto& specs = child.KeySpecs();
    const auto spec = absl::c_find_if(specs, [&](const KeySpec& candidate) {
      return candidate.kind == KeyKind::Reference &&
             candidate.key.field == reference->field &&
             candidate.referenced_field == field;
    });
    if (spec == specs.end()) {
      continue;
    }
    const auto* referenced = ReferencedTable(child, *spec, transaction);
    if (referenced && referenced->Storage() == table.Storage()) {
      live.push_back({.table = &child, .spec = &*spec});
    }
  }
  return live;
}

KeySpec UniqueIndexKey(const catalog::SearchTableEntry& table,
                       irs::field_id field, std::string name,
                       std::span<const UniqueIndexPart> parts) {
  KeySpec spec{.kind = KeyKind::Unique,
               .key = {.field = field},
               .constraint = std::move(name)};
  for (const auto& part : parts) {
    if (!part.expression.empty()) {
      spec.key.columns.push_back(irs::field_limits::invalid());
      spec.names.push_back(part.text);
      spec.types.push_back(part.type);
      continue;
    }
    const auto& column = table.GetColumns().GetColumn(part.column);
    spec.key.columns.push_back(connector::TableColumnId(column));
    spec.names.push_back(column.Name().GetIdentifierName());
    spec.types.push_back(column.Type());
  }
  if (absl::c_any_of(parts, [](const UniqueIndexPart& part) {
        return !part.expression.empty();
      })) {
    irs::containers::ReserveMore(spec.key.expressions, parts.size());
    for (const auto& part : parts) {
      spec.key.expressions.push_back(part.expression);
    }
  }
  return spec;
}

std::optional<KeySpec> IndexKeySpec(const catalog::SearchTableEntry& table,
                                    const catalog::ConstraintKey& key,
                                    duckdb::CatalogTransaction transaction) {
  const auto entry = table.catalog.Cast<catalog::BaseCatalog>().Oids().Find(
    transaction, key.field);
  if (!entry || entry->type != duckdb::CatalogType::INDEX_ENTRY) {
    return std::nullopt;
  }
  KeySpec spec{.kind = KeyKind::Unique,
               .key = key,
               .constraint = entry->name.GetIdentifierName()};
  const auto& config = entry->Cast<catalog::InvertedIndexEntry>().Config();
  for (size_t i = 0; i != key.columns.size(); ++i) {
    if (i < key.expressions.size() && !key.expressions[i].empty()) {
      const auto found =
        absl::c_find_if(config->keys, [&](const catalog::InvertedIndexKey& k) {
          return k.normalized_expression == key.expressions[i];
        });
      SDB_ASSERT(found != config->keys.end());
      spec.names.push_back(found->expression_text);
      spec.types.push_back(found->type);
      continue;
    }
    for (const auto& column : table.GetColumns().Logical()) {
      if (connector::TableColumnId(column) == key.columns[i]) {
        spec.names.push_back(column.Name().GetIdentifierName());
        spec.types.push_back(column.Type());
      }
    }
  }
  return spec;
}

std::vector<irs::field_id> ConflictArbiters(
  const catalog::SearchTableEntry& table,
  std::span<const connector::ColumnId> target,
  duckdb::CatalogTransaction transaction) {
  const auto within = [](std::span<const connector::ColumnId> columns,
                         std::span<const connector::ColumnId> of) {
    return absl::c_all_of(columns, [&](connector::ColumnId column) {
      return absl::c_linear_search(of, column);
    });
  };
  const auto arbitrates = [&](const catalog::ConstraintKey& key) {
    return target.empty() ||
           (key.expressions.empty() && within(key.columns, target) &&
            within(target, key.columns));
  };
  std::vector<irs::field_id> arbiters;
  const auto& specs = table.KeySpecs();
  for (const auto& spec : specs) {
    if (spec.kind == KeyKind::Unique && !spec.deferred &&
        arbitrates(spec.key)) {
      arbiters.push_back(spec.key.field);
    }
  }
  auto& oids = table.catalog.Cast<catalog::BaseCatalog>().Oids();
  for (const auto& key : table.Storage()->Config()->constraint_keys) {
    if (absl::c_none_of(
          specs,
          [&](const KeySpec& spec) { return spec.key.field == key.field; }) &&
        arbitrates(key) && oids.Find(transaction, key.field)) {
      arbiters.push_back(key.field);
    }
  }
  return arbiters;
}

void KeyProbe::Add(const Segment& segment) {
  if (const auto* field = KeyField(segment.sub, _field)) {
    _segments.push_back({
      .id = segment.id,
      .field = field,
      .masks =
        {
          .deleted = segment.sub.Deleted(),
          .removed = segment.removed,
        },
    });
  }
}

void KeyProbe::RestrictTo(const Segment& segment) {
  if (_segments.empty()) {
    return;
  }
  const auto* incoming = KeyField(segment.sub, _field);
  if (!incoming || incoming->size() == 0) {
    _segments.clear();
    return;
  }
  const auto first = incoming->min();
  const auto last = incoming->max();
  std::erase_if(_segments, [&](const auto& source) {
    return source.field->size() == 0 || source.field->max() < first ||
           last < source.field->min();
  });
}

void KeyProbe::AddLive(const LiveSegments& live, const LiveSegments* since) {
  AddLive(live, [&](uint64_t id) { return since && since->Find(id); });
}

void KeyProbe::AddLive(const LiveSegments& live,
                       absl::FunctionRef<bool(uint64_t id)> skip) {
  live.State()->Open();
  for (const auto& live_segment : live.Segments()) {
    if (skip(live_segment.segment->Id())) {
      continue;
    }
    Add(Segment{
      .id = live_segment.segment->Id(),
      .sub = *live_segment.segment,
      .removed = live_segment.removed,
    });
  }
}

void KeyProbe::ForEach(std::string_view key,
                       absl::FunctionRef<bool(const KeyHolder&)> visit) const {
  bool more = true;
  for (const auto& source : _segments) {
    source.field->ReadDocs(Bytes(key), [&](irs::doc_id_t doc) {
      if (source.masks.Contains(doc)) {
        return true;
      }
      more = visit({.segment = source.id, .doc = doc});
      return more;
    });
    if (!more) {
      return;
    }
  }
  for (const auto& hot : _hots) {
    hot.keys->ForEach(_field, key, [&](irs::doc_id_t doc) {
      if (doc >= hot.docs || (hot.removed && hot.removed->Contains(doc))) {
        return true;
      }
      more = visit({.segment = hot.id, .doc = doc});
      return more;
    });
    if (!more) {
      return;
    }
  }
}

void KeyProbe::ForEachSorted(
  std::span<const std::string_view> keys, std::vector<uint32_t>& rest,
  absl::FunctionRef<void(size_t index, const KeyHolder& holder)> visit) const {
  SDB_ASSERT(keys.size() <= STANDARD_VECTOR_SIZE);
  SDB_ASSERT(_hots.empty());
  rest.resize(keys.size());
  std::iota(rest.begin(), rest.end(), 0);
  std::bitset<STANDARD_VECTOR_SIZE> found;
  for (const auto& source : _segments) {
    if (rest.empty()) {
      return;
    }
    source.field->LookupBatch(
      rest.size(), [&](size_t i) { return Bytes(keys[rest[i]]); },
      [&](size_t i, const irs::PostingMeta& meta,
          irs::TermReader::PositionsOf) {
        source.field->ReadDocs(meta, [&](irs::doc_id_t doc) {
          if (source.masks.Contains(doc)) {
            return true;
          }
          found[rest[i]] = true;
          visit(rest[i], {.segment = source.id, .doc = doc});
          return false;
        });
      });
    std::erase_if(rest, [&](uint32_t index) { return found[index]; });
  }
}

size_t KeyProbe::FirstMatchSorted(
  std::span<const duckdb::string_t> keys) const {
  SDB_ASSERT(_hots.empty());
  for (const auto& source : _segments) {
    if (keys.empty()) {
      break;
    }
    const auto& field = *source.field;
    if (field.size() == 0 || field.max() < keys.front().AsBytesView() ||
        keys.back().AsBytesView() < field.min()) {
      continue;
    }
    const auto below = [](const auto& key, auto term) {
      return key.AsBytesView() < term;
    };
    const auto first = absl::c_lower_bound(keys, field.min(), below);
    const auto last = absl::c_upper_bound(
      keys, field.max(),
      [](auto max, const auto& key) { return max < key.AsBytesView(); });
    auto rest = std::span{first, last};
    const auto terms = rest.size() > 1 ? field.iterator() : nullptr;
    while (!rest.empty()) {
      bool found = false;
      const auto visit = [&](irs::doc_id_t doc) {
        found = !source.masks.Contains(doc);
        return !found;
      };
      if (terms) {
        const auto result = terms->seek_ge(rest.front().AsBytesView());
        if (result == irs::SeekResult::End) {
          break;
        }
        if (result == irs::SeekResult::NotFound) {
          const auto term = terms->value();
          rest = rest.subspan(1);
          if (rest.empty() || term < rest.front().AsBytesView()) {
            continue;
          }
          const auto next = absl::c_lower_bound(rest, term, below);
          rest = rest.subspan(next - rest.begin());
          if (rest.empty() || rest.front().AsBytesView() != term) {
            continue;
          }
        }
        field.ReadDocs(terms->cookie(), visit);
      } else {
        field.ReadDocs(rest.front().AsBytesView(), visit);
      }
      if (found) {
        keys = keys.first(rest.data() - keys.data());
        break;
      }
      rest = rest.subspan(1);
    }
  }
  return keys.size();
}

KeyProbe::Sorted::Sorted(const KeyProbe& probe) : _probe{probe} {
  if (!_probe._hots.empty()) {
    return;
  }
  _cursors.reserve(probe._segments.size());
  for (const auto& source : probe._segments) {
    if (source.field->size()) {
      _cursors.push_back({.next = source.field->min(),
                          .last = source.field->max(),
                          .source = &source,
                          .terms = nullptr});
    }
  }
}

bool KeyProbe::Sorted::Cursor::Seek(irs::bytes_view term) {
  if (!terms) {
    terms = source->field->iterator();
  }
  const auto result = terms->seek_ge(term);
  next = terms->value();
  if (result != irs::SeekResult::Found) {
    return false;
  }
  bool found = false;
  source->field->ReadDocs(terms->cookie(), [&](irs::doc_id_t doc) {
    found = !source->masks.Contains(doc);
    return !found;
  });
  return found;
}

bool KeyProbe::Sorted::Exists(std::string_view key) {
  if (!_probe._hots.empty()) {
    return _probe.Exists(key);
  }
  const auto term = Bytes(key);
  if (_nearest && term < _nearest->next) {
    return false;
  }
  _nearest = nullptr;
  for (auto& cursor : _cursors) {
    if (cursor.last < term) {
      continue;
    }
    if (cursor.next <= term && cursor.Seek(term)) {
      _nearest = nullptr;
      return true;
    }
    if (!_nearest || cursor.next < _nearest->next) {
      _nearest = &cursor;
    }
  }
  return false;
}

bool KeyProbe::Exists(std::string_view key) const {
  bool found = false;
  ForEach(key, [&](const KeyHolder&) {
    found = true;
    return false;
  });
  return found;
}

void ForEachSegmentKey(
  std::span<const KeyProbe::Segment> segments, irs::field_id field,
  absl::FunctionRef<bool(std::string_view key, size_t rows)> visit,
  KeyRange range) {
  struct Cursor {
    std::unique_ptr<const irs::DocumentMask> merged;
    const irs::DocumentMask* gone = nullptr;
    irs::SeekTermIterator::ptr terms;
    irs::PostingsCursor::ptr postings;
  };
  std::vector<Cursor> cursors;
  cursors.reserve(segments.size());
  std::vector<size_t> heap;
  heap.reserve(segments.size());
  for (const auto& segment : segments) {
    const auto* reader = KeyField(segment.sub, field);
    if (!reader) {
      continue;
    }
    auto terms = reader->iterator();
    if (!terms) {
      continue;
    }
    const bool positioned =
      range.from.empty()
        ? terms->next()
        : terms->seek_ge(Bytes(range.from)) != irs::SeekResult::End;
    if (positioned && (range.to.empty() || Chars(terms->value()) < range.to)) {
      const auto* deleted = segment.sub.Deleted();
      std::unique_ptr<const irs::DocumentMask> merged;
      if (deleted && segment.removed) {
        irs::DocumentMaskBuilder gone{*deleted};
        gone.Merge(*segment.removed);
        merged =
          std::make_unique<const irs::DocumentMask>(std::move(gone).Finish());
      }
      const auto* gone =
        merged ? merged.get() : (deleted ? deleted : segment.removed);
      irs::PostingsCursor::ptr postings;
      if (gone && !gone->Empty()) {
        postings = irs::OpenPostings(*reader, irs::IndexFeatures::None);
      }
      heap.push_back(cursors.size());
      cursors.push_back({.merged = std::move(merged),
                         .gone = gone,
                         .terms = std::move(terms),
                         .postings = std::move(postings)});
    }
  }
  const auto later = [&](size_t lhs, size_t rhs) {
    return cursors[lhs].terms->value() > cursors[rhs].terms->value();
  };
  absl::c_make_heap(heap, later);
  std::vector<size_t> at;
  at.reserve(cursors.size());
  irs::doc_id_t docs[irs::doc_limits::kBlockSize];
  while (!heap.empty()) {
    const auto least = cursors[heap.front()].terms->value();
    if (!range.to.empty() && Chars(least) >= range.to) {
      return;
    }
    at.clear();
    do {
      absl::c_pop_heap(heap, later);
      at.push_back(heap.back());
      heap.pop_back();
    } while (!heap.empty() && cursors[heap.front()].terms->value() == least);
    size_t rows = 0;
    for (const auto i : at) {
      auto& cursor = cursors[i];
      if (!cursor.postings) {
        rows += cursor.terms->cookie().docs_count;
        continue;
      }
      cursor.postings->Reset(cursor.terms->cookie(), {});
      auto gone = irs::MakeGenericDocsMask(cursor.gone);
      while (const auto n = cursor.postings->NextDocs(docs, nullptr)) {
        rows += n - gone.CountMasked(docs, n);
      }
    }
    if (rows != 0 && !visit(Chars(least), rows)) {
      return;
    }
    for (const auto i : at) {
      if (cursors[i].terms->next()) {
        heap.push_back(i);
        absl::c_push_heap(heap, later);
      }
    }
  }
}

uint64_t SegmentKeyCount(std::span<const KeyProbe::Segment> segments,
                         irs::field_id field) {
  uint64_t count = 0;
  for (const auto& segment : segments) {
    if (const auto* reader = KeyField(segment.sub, field)) {
      count += reader->size();
    }
  }
  return count;
}

std::vector<std::string> SplitSegmentKeys(
  std::span<const KeyProbe::Segment> segments, irs::field_id field,
  std::span<const duckdb::string_t> keys, size_t parts) {
  constexpr uint64_t kSamplesPerPart = 64;
  constexpr uint64_t kSampleRunBytes = 256;
  const auto total = SegmentKeyCount(segments, field) + keys.size();
  const auto wanted = parts * kSamplesPerPart;
  std::vector<std::string> samples;
  samples.reserve(wanted * 2);
  for (const auto& segment : segments) {
    const auto* reader = KeyField(segment.sub, field);
    if (!reader || reader->size() == 0) {
      continue;
    }
    const auto share = std::max<uint64_t>(1, wanted * reader->size() / total);
    reader->SampleTerms(share * kSampleRunBytes,
                        [&](std::span<const irs::bytes_view> run) {
                          irs::containers::ReserveMore(samples, run.size());
                          for (const auto term : run) {
                            samples.emplace_back(Chars(term));
                          }
                        });
  }
  if (!keys.empty()) {
    const auto share = std::max<uint64_t>(1, wanted * keys.size() / total);
    const auto stride = std::max<uint64_t>(1, keys.size() / share);
    for (size_t i = 0; i < keys.size(); i += stride) {
      samples.emplace_back(keys[i].AsView());
    }
  }
  absl::c_sort(samples);
  samples.erase(std::ranges::unique(samples).begin(), samples.end());
  std::vector<std::string> bounds;
  if (samples.empty()) {
    return bounds;
  }
  for (size_t part = 1; part < parts; ++part) {
    auto& bound = samples[part * samples.size() / parts];
    if (!bound.empty() && (bounds.empty() || bounds.back() < bound)) {
      bounds.push_back(std::move(bound));
    }
  }
  return bounds;
}

}  // namespace sdb::search
