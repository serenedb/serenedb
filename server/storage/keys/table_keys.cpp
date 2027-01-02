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

#include "server/storage/keys/table_keys.hpp"

#include <absl/algorithm/container.h>

#include <bitset>
#include <memory>
#include <numeric>
#include <span>
#include <string>
#include <utility>

#include "iresearch/formats/posting/reader.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/merge/term_merge.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/vector/size.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/storage/index_form.hpp"
#include "server/storage/keys/constraint_keys.hpp"
#include "server/storage/layout.hpp"
#include "server/storage/store.hpp"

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

constexpr auto kIn = [](const auto& parts) {
  return [&](const auto& part) { return absl::c_linear_search(parts, part); };
};

bool NamesColumns(const ConflictTarget& target,
                  std::span<const irs::field_id> columns) {
  return absl::c_all_of(columns,
                        [&](const irs::field_id column) {
                          return irs::field_limits::valid(column)
                                   ? kIn(target.columns)(column)
                                   : !target.expressions.empty();
                        }) &&
         absl::c_all_of(target.columns, kIn(columns));
}

bool NamesExpressions(const ConflictTarget& target, const BoundKeys& keys) {
  const auto is_named = [&](const BoundKey& key) {
    return key.identity.empty() || kIn(target.expressions)(key.identity);
  };
  const auto is_key = [&](const std::string& named) {
    return absl::c_any_of(keys.expressions, [&](const BoundKey& key) {
      return key.identity == named;
    });
  };
  return absl::c_all_of(target.expressions, is_key) &&
         absl::c_all_of(keys.expressions, is_named) &&
         absl::c_all_of(keys.predicate, [&](const BoundKey& conjunct) {
           return kIn(target.predicate)(conjunct.identity);
         });
}

KeyExpressionsPtr ExpressionsOf(const catalog::Object& table,
                                const catalog::Object& index) {
  if (table.running) {
    const auto layout = table.RunningAs<Store>().CurrentLayout();
    for (const auto* parts : {&layout->Committed(), &layout->Added()}) {
      const auto* own = FindIndex(*parts, index.header.oid);
      if (own && own->form == index.As<catalog::IndexDefinition>().form) {
        return own->config->constraint_keys.front().expressions;
      }
    }
  }
  return std::make_shared<const KeyExpressions>(table, index);
}

bool Names(duckdb::ClientContext& context, const ConflictTarget& target,
           const catalog::Object& table, const catalog::Object& index) {
  const auto& definition = index.As<catalog::IndexDefinition>();
  const auto& form = *definition.form;
  if (!NamesColumns(target, form.unique->columns)) {
    return false;
  }
  if (!definition.predicate &&
      absl::c_none_of(form.keys, &FormKey::IsComputed)) {
    return target.expressions.empty();
  }
  return NamesExpressions(target, ExpressionsOf(table, index)->Bound(context));
}

}  // namespace

std::vector<ConflictKey> ConflictKeys(duckdb::ClientContext& context,
                                      const catalog::CatalogView& view,
                                      const catalog::Object& table,
                                      const ConflictTarget& target) {
  const auto oid = table.header.oid;
  const auto& definition = table.As<catalog::TableDefinition>();
  std::vector<ConflictKey> keys;
  for (const auto& constraint : definition.constraints) {
    if (!constraint.IsKey() || constraint.IsDeferrable()) {
      continue;
    }
    std::vector<irs::field_id> columns;
    columns.reserve(constraint.columns.size());
    for (const auto column : constraint.columns) {
      columns.push_back(catalog::ColumnOf(definition, column)->storage);
    }
    if (target.Empty() ||
        (target.expressions.empty() && NamesColumns(target, columns))) {
      keys.push_back({.field = constraint.oid, .constraint = &constraint});
    }
  }
  view.VersionOf(oid).ForEachIndex(oid, [&](const catalog::Object& index) {
    const auto& unique = index.As<catalog::IndexDefinition>().form->unique;
    if (unique && (target.Empty() || Names(context, target, table, index))) {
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

bool KeyProbe::ForEachInSegments(
  std::string_view key, absl::FunctionRef<bool(const KeyHolder&)> visit) const {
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
      break;
    }
  }
  return more;
}

bool KeyProbe::ForEachBuffered(
  const HashedKey& key, absl::FunctionRef<bool(const KeyHolder&)> visit) const {
  bool more = true;
  for (const auto& hot : _hots) {
    hot.keys->ForEach(_field, key, [&](irs::doc_id_t doc) {
      if (doc >= hot.docs || (hot.removed && hot.removed->Contains(doc))) {
        return true;
      }
      more = visit({.segment = hot.id, .doc = doc});
      return more;
    });
    if (!more) {
      break;
    }
  }
  return more;
}

void KeyProbe::ForEach(std::string_view key,
                       absl::FunctionRef<bool(const KeyHolder&)> visit) const {
  if (ForEachInSegments(key, visit) && !_hots.empty()) {
    ForEachBuffered(HashedKey{key}, visit);
  }
}

void KeyProbe::ForEach(const HashedKey& key,
                       absl::FunctionRef<bool(const KeyHolder&)> visit) const {
  if (ForEachInSegments(key.key.AsView(), visit)) {
    ForEachBuffered(key, visit);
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
      auto postings =
        gone ? irs::OpenPostings(*reader, irs::IndexFeatures::None) : nullptr;
      cursors.push_back({.merged = std::move(merged),
                         .gone = gone,
                         .terms = std::move(terms),
                         .postings = std::move(postings)});
    }
  }
  if (cursors.empty()) {
    return;
  }
  irs::TermMerge merge;
  merge.Start(cursors.size(), [&](size_t i) {
    return std::optional{cursors[i].terms->value()};
  });
  std::vector<size_t> at;
  at.reserve(cursors.size());
  irs::doc_id_t docs[irs::doc_limits::kBlockSize];
  while (!merge.Done()) {
    const auto least = merge.Least();
    if (!range.to.empty() && Chars(least) >= range.to) {
      return;
    }
    merge.InputsOfLeast(at);
    size_t rows = 0;
    for (const auto i : at) {
      auto& cursor = cursors[i];
      const auto& meta = cursor.terms->cookie();
      rows += meta.docs_count;
      if (!cursor.gone) {
        continue;
      }
      if (irs::Holes(meta) == 0) {
        rows -= cursor.gone->CountInRange(meta.first, meta.last + 1);
        continue;
      }
      cursor.postings->Reset(meta, {});
      auto gone = irs::MakeGenericDocsMask(cursor.gone);
      while (const auto n = cursor.postings->NextDocs(docs, nullptr)) {
        rows -= gone.CountMasked(docs, n);
      }
    }
    if (rows != 0 && !visit(Chars(least), rows)) {
      return;
    }
    for (const auto i : at) {
      auto& terms = *cursors[i].terms;
      merge.Advance(i,
                    terms.next() ? std::optional{terms.value()} : std::nullopt);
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
  irs::containers::SortUnique(samples);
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
