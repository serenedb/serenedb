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

#include "search/table_keys.hpp"

#include <absl/algorithm/container.h>

#include <iresearch/formats/posting/reader.hpp>
#include <iresearch/index/docs_mask/docs_mask.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <memory>
#include <utility>

#include "catalog/definition.hpp"
#include "connector/constraint_keys.hpp"
#include "connector/table_columns.hpp"
#include "search/index_form.hpp"

namespace sdb::search {
namespace {

constexpr size_t kMinBatch = 4;

irs::bytes_view Bytes(std::string_view key) noexcept {
  return {reinterpret_cast<const irs::byte_type*>(key.data()), key.size()};
}

std::string_view Chars(irs::bytes_view term) noexcept {
  return {reinterpret_cast<const char*>(term.data()), term.size()};
}

bool Names(const ConflictTarget& target, const UniqueForm& key) {
  const auto in = [](const auto& parts) {
    return [&](const auto& part) { return absl::c_linear_search(parts, part); };
  };
  for (size_t i = 0; i != key.columns.size(); ++i) {
    const bool is_column =
      key.expressions.empty() || key.expressions[i].empty();
    if (!(is_column ? in(target.columns)(key.columns[i])
                    : in(target.expressions)(key.expressions[i]))) {
      return false;
    }
  }
  return absl::c_all_of(target.columns, in(key.columns)) &&
         absl::c_all_of(target.expressions, in(key.expressions)) &&
         absl::c_all_of(key.predicate, in(target.predicate));
}

}  // namespace

const irs::TermReader* KeyField(const irs::SegmentView& sub,
                                irs::field_id field) {
  for (const auto* reader : sub.Fields(field)) {
    if (reader->meta().dict == connector::kConstraintKeyDict) {
      return reader;
    }
  }
  return nullptr;
}

std::vector<ConflictKey> ConflictKeys(const catalog::CatalogView& view,
                                      const catalog::Object& table,
                                      const ConflictTarget& target) {
  const auto is_meant = [&](const UniqueForm& key) {
    return target.Empty() || Names(target, key);
  };
  const auto oid = table.header.oid;
  const auto& definition = table.As<catalog::TableDefinition>();
  std::vector<ConflictKey> keys;
  for (const auto& constraint : definition.constraints) {
    if (!constraint.IsKey() || constraint.IsDeferred()) {
      continue;
    }
    UniqueForm key;
    key.columns.reserve(constraint.columns.size());
    for (const auto column : constraint.columns) {
      key.columns.push_back(catalog::ColumnOf(definition, column)->storage);
    }
    if (is_meant(key)) {
      keys.push_back({.field = constraint.oid, .constraint = &constraint});
    }
  }
  view.VersionOf(oid).ForEachIndex(oid, [&](const catalog::Object& index) {
    const auto& unique = index.As<catalog::IndexDefinition>().form->unique;
    if (unique && is_meant(*unique)) {
      keys.push_back({.field = unique->field, .index = &index});
    }
  });
  return keys;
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

void KeyProbe::RestrictTo(std::span<const Segment> segments) {
  std::erase_if(_segments, [&](const Source& source) {
    return source.field->size() == 0 ||
           absl::c_none_of(segments, [&](const Segment& segment) {
             const auto* field = KeyField(segment.sub, _field);
             return field && field->size() != 0 &&
                    field->min() <= source.field->max() &&
                    source.field->min() <= field->max();
           });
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

bool KeyProbe::Buffered(irs::bytes_view key) const {
  return absl::c_any_of(_hots, [&](const Hot& hot) {
    bool found = false;
    hot.keys->ForEach(_field, Chars(key), [&](irs::doc_id_t doc) {
      found = doc < hot.docs && !(hot.removed && hot.removed->Contains(doc));
      return !found;
    });
    return found;
  });
}

irs::doc_id_t KeyProbe::Source::LiveDoc(const irs::PostingMeta& meta) const {
  auto live = irs::doc_limits::kEOF;
  if (meta.docs_count != 0) {
    field->ReadDocs(meta, [&](irs::doc_id_t doc) {
      if (masks.Contains(doc)) {
        return true;
      }
      live = doc;
      return false;
    });
  }
  return live;
}

bool KeyProbe::Source::Holds(irs::bytes_view key) const {
  return !irs::doc_limits::eof(LiveDoc(field->Lookup(key)));
}

void KeyProbe::Source::Lookup(
  size_t count, irs::TermReader::TermAt key,
  absl::FunctionRef<void(size_t index, irs::doc_id_t doc)> visit) const {
  const auto visit_live = [&](size_t i, const irs::PostingMeta& meta) {
    if (const auto doc = LiveDoc(meta); !irs::doc_limits::eof(doc)) {
      visit(i, doc);
    }
  };
  if (count < kMinBatch) {
    for (size_t i = 0; i != count; ++i) {
      visit_live(i, field->Lookup(key(i)));
    }
    return;
  }
  field->LookupBatch(
    count, key,
    [&](size_t i, const irs::PostingMeta& meta, irs::TermReader::PositionsOf) {
      visit_live(i, meta);
    });
}

void KeyProbe::ForEachSorted(
  size_t count, irs::TermReader::TermAt key, std::vector<Missing>& missing,
  absl::FunctionRef<void(size_t index, const KeyHolder& holder)> visit) const {
  missing.clear();
  irs::containers::ReserveMore(missing, count);
  for (size_t i = 0; i != count; ++i) {
    missing.push_back({.key = key(i), .index = i});
  }
  for (const auto& source : _segments) {
    if (missing.empty()) {
      return;
    }
    bool found = false;
    source.Lookup(
      missing.size(), [&](size_t i) { return missing[i].key; },
      [&](size_t i, irs::doc_id_t doc) {
        found = true;
        visit(std::exchange(missing[i].index, count),
              {.segment = source.id, .doc = doc});
      });
    if (found) {
      std::erase_if(missing,
                    [&](const Missing& row) { return row.index == count; });
    }
  }
}

size_t KeyProbe::FirstMatch(size_t count, irs::TermReader::TermAt key) const {
  if (count < kMinBatch) {
    size_t i = 0;
    while (i != count && !Exists(Chars(key(i)))) {
      ++i;
    }
    return i;
  }
  for (const auto& source : _segments) {
    auto match = count;
    source.Lookup(count, key,
                  [&](size_t i, irs::doc_id_t) { match = std::min(match, i); });
    count = match;
  }
  if (_hots.empty()) {
    return count;
  }
  size_t i = 0;
  while (i != count && !Buffered(key(i))) {
    ++i;
  }
  return i;
}

void KeyProbe::ForEachMissing(size_t count, irs::TermReader::TermAt key,
                              absl::FunctionRef<void(size_t)> visit) const {
  if (count < kMinBatch) {
    for (size_t i = 0; i != count; ++i) {
      if (!Exists(Chars(key(i)))) {
        visit(i);
      }
    }
    return;
  }
  std::vector<Missing> missing;
  ForEachSorted(count, key, missing, [](size_t, const KeyHolder&) {});
  for (const auto& row : missing) {
    if (!Buffered(row.key)) {
      visit(row.index);
    }
  }
}

bool KeyProbe::Exists(std::string_view key) const {
  return absl::c_any_of(
           _segments,
           [&](const Source& source) { return source.Holds(Bytes(key)); }) ||
         Buffered(Bytes(key));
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
