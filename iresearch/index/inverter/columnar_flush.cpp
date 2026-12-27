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

#include "iresearch/index/inverter/columnar_flush.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <bit>
#include <functional>
#include <type_traits>
#include <utility>
#include <variant>

#include "iresearch/analysis/text/term_view.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/string.hpp"

namespace irs {
namespace {

constexpr size_t kRadixThreshold = 2048;
constexpr uint32_t kRekeyMinShared = 4;
constexpr uint32_t kRekeyMaxSkip = 64;

[[noreturn]] void ThrowDesyncedLog(field_id field, std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("occurrence log desynced in field '", field, "' (",
                          what, "), aborting segment flush"));
}

class LogColumnReader {
 public:
  LogColumnReader(const LogColumn& col, field_id field) noexcept
    : _cursor{col}, _field{field} {}

  IRS_FORCE_INLINE uint32_t Read() {
    if (_idx == _cur.size()) [[unlikely]] {
      Refill();
    }
    return _cur[_idx++];
  }

 private:
  IRS_NO_INLINE void Refill() {
    _cur = _cursor.Next();
    _idx = 0;
    if (_cur.empty()) [[unlikely]] {
      ThrowDesyncedLog(_field, "column exhausted");
    }
  }

  LogColumn::Cursor _cursor;
  std::span<const uint32_t> _cur;
  size_t _idx = 0;
  field_id _field;
};

template<typename T>
IRS_FORCE_INLINE void Put(T* const* blocks, uint64_t i,
                          std::type_identity_t<T> value) noexcept {
  blocks[i >> ScatterScratch::kBlockShift][i & ScatterScratch::kBlockMask] =
    value;
}

template<typename T>
IRS_FORCE_INLINE T Get(T* const* blocks, uint64_t i) noexcept {
  return blocks[i >> ScatterScratch::kBlockShift]
               [i & ScatterScratch::kBlockMask];
}

template<uint32_t kBits, uint32_t kPasses, typename T, typename Key>
void RadixSort(std::vector<T>& items, std::vector<T>& spare,
               std::vector<uint32_t>& counts, Key key) {
  constexpr size_t kBuckets = size_t{1} << kBits;
  constexpr uint64_t kMask = kBuckets - 1;
  const size_t n = items.size();
  spare.reserve(n);
  spare.resize(n);
  counts.assign(kPasses * kBuckets, 0);
  for (const auto& item : items) {
    const uint64_t k = key(item);
    for (uint32_t pass = 0; pass < kPasses; ++pass) {
      ++counts[pass * kBuckets + ((k >> (kBits * pass)) & kMask)];
    }
  }
  const uint64_t probe = key(items[0]);
  for (uint32_t pass = 0; pass < kPasses; ++pass) {
    const uint32_t shift = kBits * pass;
    auto* const c = counts.data() + pass * kBuckets;
    if (c[(probe >> shift) & kMask] == n) {
      continue;
    }
    uint32_t sum = 0;
    for (size_t b = 0; b < kBuckets; ++b) {
      const auto count = c[b];
      c[b] = sum;
      sum += count;
    }
    for (const auto& item : items) {
      spare[c[(static_cast<uint64_t>(key(item)) >> shift) & kMask]++] = item;
    }
    items.swap(spare);
  }
}

constexpr uint32_t kDocRadixBits = 11;
constexpr uint32_t kDocRadixPasses = 3;
constexpr uint64_t kDocRadixCountsBytes =
  kDocRadixPasses * (uint64_t{1} << kDocRadixBits) * sizeof(uint32_t);

template<typename T, typename DocOf>
void SortByDoc(std::vector<T>& items, std::vector<T>& spare,
               std::vector<uint32_t>& counts, DocOf doc_of) {
  constexpr size_t kComparisonSortMax = 256;
  if (items.size() <= kComparisonSortMax) {
    absl::c_sort(items);
    return;
  }
  RadixSort<kDocRadixBits, kDocRadixPasses>(items, spare, counts, doc_of);
}

}  // namespace

template<TokenLayout kLayout>
void ScatteredField::RemapLogDocs(const DocOrder& order) {
  auto* const* docs = _s->docs.data();
  auto* const* positions = _s->pos.data();
  for (size_t t = 0, n = TermCount(); t != n; ++t) {
    const auto begin = TermBegin(t);
    const auto end = TermEnd(t);
    bool sorted = true;
    doc_id_t prev = 0;
    for (auto i = begin; i != end; ++i) {
      const auto doc = order.NewDoc(Get(docs, i));
      Put(docs, i, doc);
      sorted = sorted && prev <= doc;
      prev = doc;
    }
    if (sorted) {
      continue;
    }
    if constexpr (kLayout == TokenLayout::Terms) {
      auto& keys = _s->doc_keys;
      keys.clear();
      keys.reserve(end - begin);
      for (auto i = begin; i != end; ++i) {
        keys.emplace_back(Get(docs, i));
      }
      SortByDoc(keys, _s->doc_keys_alt, _s->radix_counts, std::identity{});
      for (auto i = begin; const auto doc : keys) {
        Put(docs, i++, doc);
      }
    } else if constexpr (kLayout == TokenLayout::TermsPos) {
      auto& pairs = _s->doc_pos;
      pairs.clear();
      pairs.reserve(end - begin);
      for (auto i = begin; i != end; ++i) {
        const uint32_t doc = Get(docs, i);
        pairs.emplace_back(uint64_t{doc} << 32 | Get(positions, i));
      }
      SortByDoc(pairs, _s->doc_pos_alt, _s->radix_counts,
                [](uint64_t pair) noexcept {
                  return static_cast<uint32_t>(pair >> 32);
                });
      for (auto i = begin; const auto pair : pairs) {
        Put(docs, i, static_cast<uint32_t>(pair >> 32));
        Put(positions, i++, static_cast<uint32_t>(pair));
      }
    } else {
      auto* const* offs_start = _s->offs_start.data();
      auto* const* offs_end = _s->offs_end.data();
      auto& occurrences = _s->occurrences;
      occurrences.clear();
      occurrences.reserve(end - begin);
      for (auto i = begin; i != end; ++i) {
        occurrences.emplace_back(Get(docs, i), Get(positions, i),
                                 Get(offs_start, i), Get(offs_end, i));
      }
      SortByDoc(occurrences, _s->occurrences_alt, _s->radix_counts,
                [](const ScatterScratch::Occurrence& occurrence) noexcept {
                  return occurrence.doc;
                });
      for (auto i = begin; const auto& occurrence : occurrences) {
        Put(docs, i, occurrence.doc);
        Put(positions, i, occurrence.pos);
        Put(offs_start, i, occurrence.offs_start);
        Put(offs_end, i++, occurrence.offs_end);
      }
    }
  }
}

uint64_t ReorderScratchBytes(const FieldInverter& field) noexcept {
  const auto occurrences = field.Log().Size();
  switch (field.Layout()) {
    case TokenLayout::Terms:
      return 2 * occurrences *
               sizeof(decltype(ScatterScratch::doc_keys)::value_type) +
             kDocRadixCountsBytes;
    case TokenLayout::TermsPos:
      return 2 * occurrences *
               sizeof(decltype(ScatterScratch::doc_pos)::value_type) +
             kDocRadixCountsBytes;
    case TokenLayout::TermsPosOffs:
      return 2 * occurrences *
               sizeof(decltype(ScatterScratch::occurrences)::value_type) +
             kDocRadixCountsBytes;
  }
  SDB_UNREACHABLE();
}

std::span<const doc_id_t> ReorderedDocs(const DocRanges& ranges,
                                        const DocOrder& order,
                                        ScatterScratch& scratch) {
  auto& docs = scratch.doc_keys;
  docs.clear();
  doc_id_t block[doc_limits::kBlockSize];
  DocRangesCursor cursor{ranges};
  while (const auto n = cursor.NextDocs(block, nullptr)) {
    for (const auto doc : std::span{block, n}) {
      docs.emplace_back(order.NewDoc(doc));
    }
  }
  SortByDoc(docs, scratch.doc_keys_alt, scratch.radix_counts, std::identity{});
  return {reinterpret_cast<const doc_id_t*>(docs.data()), docs.size()};
}

void ScatteredField::Reset(const FieldInverter& field, const DocOrder& order) {
  _field = &field;
  if (field.Log().Size() > std::numeric_limits<uint32_t>::max()) [[unlikely]] {
    ThrowDesyncedLog(field.Meta().id, "occurrence count overflows u32");
  }

  _s->ranked.clear();
  _s->docs.clear();
  _s->pos.clear();
  _s->offs_start.clear();
  _s->offs_end.clear();

  const auto entries = field.Dictionary().Entries();
  BuildHistogram(field.Log(), entries.size());
  RankLiveTerms(entries);
  const auto nocc = PrefixSums();
  SDB_ASSERT(nocc == field.Log().Size());
  field.VisitLog([&](const auto& log) {
    Resolve(log.Refs().Size() != 0,
            [&]<bool Refs> { Scatter<Refs>(log, nocc); });
    if (!order.Empty()) {
      RemapLogDocs<std::decay_t<decltype(log)>::kLayout>(order);
    }
  });
}

void ScatteredField::BuildHistogram(const PostingLogBase& log, size_t vocab) {
  auto& cursors = _s->cursors;
  cursors.assign(vocab, 0);
  LogColumn::Cursor ids{log.TermIds()};
  for (auto vals = ids.Next(); !vals.empty(); vals = ids.Next()) {
    for (const auto id : vals) {
      ++cursors[id];
    }
  }
  const auto entry_ids = log.EntryIds();
  for (const auto& entry : log.Entries()) {
    if (entry.refs == 0) {
      continue;
    }
    for (uint32_t j = entry.begin, end = entry.begin + entry.count; j != end;
         ++j) {
      cursors[entry_ids[j]] += entry.refs;
    }
  }
}

void ScatteredField::RankLiveTerms(std::span<const duckdb::string_t> entries) {
  auto& ranked = _s->ranked;
  auto& cursors = _s->cursors;
  uint64_t min_key = std::numeric_limits<uint64_t>::max();
  uint64_t max_key = 0;
  ResetSizes();
  const auto note_live = [&](uint32_t i) {
    NoteSize(entries[i].GetSize());
    const auto key = absl::big_endian::Load64(entries[i].GetData());
    min_key = std::min(min_key, key);
    max_key = std::max(max_key, key);
    ranked.push_back({key, i});
  };
  ranked.reserve(entries.size());
  for (uint32_t i = 0; i < entries.size(); ++i) {
    if (cursors[i] != 0) {
      note_live(i);
    }
  }
  if (ranked.size() < 2) {
    return;
  }
  RekeyPastSharedPrefix(entries, min_key, max_key);
  const auto by_term = [&](const ScatterScratch::RankedTerm& lhs,
                           const ScatterScratch::RankedTerm& rhs) {
    const auto& lt = entries[lhs.id];
    const auto& rt = entries[rhs.id];
    return lt != rt ? lt < rt : lhs.id < rhs.id;
  };
  const auto less = [&](const ScatterScratch::RankedTerm& lhs,
                        const ScatterScratch::RankedTerm& rhs) {
    return lhs.key != rhs.key ? lhs.key < rhs.key : by_term(lhs, rhs);
  };
  if (absl::c_is_sorted(ranked, less)) {
    return;
  }
  if (ranked.size() < kRadixThreshold) {
    absl::c_sort(ranked, less);
    return;
  }
  RadixSortByKey();
  for (size_t lo = 0, n = ranked.size(); lo < n;) {
    size_t hi = lo + 1;
    while (hi < n && ranked[hi].key == ranked[lo].key) {
      ++hi;
    }
    if (hi - lo > 1 &&
        !std::is_sorted(ranked.begin() + lo, ranked.begin() + hi, by_term)) {
      std::sort(ranked.begin() + lo, ranked.begin() + hi, by_term);
    }
    lo = hi;
  }
}

void ScatteredField::RadixSortByKey() {
  RadixSort<16, sizeof(uint64_t) / 2>(
    _s->ranked, _s->ranked_alt, _s->radix_counts,
    [](const ScatterScratch::RankedTerm& term) noexcept { return term.key; });
}

void ScatteredField::RekeyPastSharedPrefix(
  std::span<const duckdb::string_t> entries, uint64_t min_key,
  uint64_t max_key) {
  auto& ranked = _s->ranked;
  uint32_t skip = 0;
  while (skip < kRekeyMaxSkip && max_key != 0) {
    const uint64_t diff = min_key ^ max_key;
    const auto shared =
      diff ? static_cast<uint32_t>(std::countl_zero(diff)) / 8 : 8;
    if (shared < kRekeyMinShared) {
      break;
    }
    skip += shared;
    min_key = std::numeric_limits<uint64_t>::max();
    max_key = 0;
    for (auto& term : ranked) {
      const auto key = HeadAt(entries[term.id].AsBytesView(), skip);
      term.key = key;
      min_key = std::min(min_key, key);
      max_key = std::max(max_key, key);
    }
  }
}

uint64_t ScatteredField::PrefixSums() {
  auto& cursors = _s->cursors;
  auto& bounds = _s->bounds;
  bounds.clear();
  bounds.reserve(_s->ranked.size() + 1);
  uint64_t sum = 0;
  for (const auto& term : _s->ranked) {
    const auto n = cursors[term.id];
    cursors[term.id] = static_cast<uint32_t>(sum);
    bounds.push_back(static_cast<uint32_t>(sum));
    sum += n;
  }
  bounds.push_back(static_cast<uint32_t>(sum));
  return sum;
}

template<typename T>
T** ScatteredField::AssignBlocks(std::vector<T*>& col, size_t nblocks,
                                 size_t& next) {
  static_assert(sizeof(T) == sizeof(uint32_t));
  auto& pool = _s->blocks;
  col.resize(nblocks);
  for (auto& block : col) {
    if (next == pool.size()) {
      pool.push_back(
        _allocator->Allocate(ScatterScratch::kBlockValues * sizeof(uint32_t)));
    }
    block = reinterpret_cast<T*>(pool[next++].get());
  }
  return col.data();
}

template<typename Log>
IRS_FORCE_INLINE bool ScatteredField::ScatterEntry(
  const Log& log, const LogEntry& entry, uint32_t ntokens, doc_id_t doc,
  doc_id_t** docs, [[maybe_unused]] uint32_t** positions,
  [[maybe_unused]] uint32_t** offs_start,
  [[maybe_unused]] uint32_t** offs_end) {
  constexpr bool kPos = Log::kLayout != TokenLayout::Terms;
  constexpr bool kOffs = Log::kLayout == TokenLayout::TermsPosOffs;
  if (entry.count != ntokens) [[unlikely]] {
    return false;
  }
  auto* const cursors = _s->cursors.data();
  const auto* ids = log.EntryIds().data() + entry.begin;
  [[maybe_unused]] const uint32_t* starts = nullptr;
  [[maybe_unused]] const uint32_t* ends = nullptr;
  if constexpr (kOffs) {
    starts = log.EntryOffsStart().data() + entry.begin;
    ends = log.EntryOffsEnd().data() + entry.begin;
  }
  const auto emit = [&](auto&& pos_of) IRS_FORCE_INLINE {
    for (uint32_t j = 0; j != entry.count; ++j) {
      const auto c = cursors[ids[j]]++;
      Put(docs, c, doc);
      if constexpr (kPos) {
        Put(positions, c, pos_of(j));
      }
      if constexpr (kOffs) {
        Put(offs_start, c, starts[j]);
        Put(offs_end, c, ends[j]);
      }
    }
  };
  if constexpr (kPos) {
    if (log.EntryPosDense()) {
      emit([](uint32_t j) { return j + 1; });
    } else {
      const auto* pos = log.EntryPos().data() + entry.begin;
      emit([pos](uint32_t j) { return pos[j]; });
    }
  } else {
    emit([](uint32_t) { return uint32_t{0}; });
  }
  return true;
}

template<bool kRefs, typename Log>
void ScatteredField::Scatter(const Log& log, uint64_t nocc) {
  constexpr auto kLayout = Log::kLayout;
  constexpr bool kPos = kLayout != TokenLayout::Terms;
  constexpr bool kOffs = kLayout == TokenLayout::TermsPosOffs;

  const uint64_t nids = log.TermIds().Size();
  if constexpr (kOffs) {
    if (log.OffsDelta().Size() != nids || log.OffsLen().Size() != nids)
      [[unlikely]] {
      ThrowDesyncedLog(_field->Meta().id, "offset columns disagree with ids");
    }
  }

  if (!nocc) {
    return;
  }

  const size_t nblocks =
    (nocc + ScatterScratch::kBlockMask) >> ScatterScratch::kBlockShift;
  size_t next = 0;
  doc_id_t** docs = AssignBlocks(_s->docs, nblocks, next);
  uint32_t** positions = nullptr;
  uint32_t** offs_start = nullptr;
  uint32_t** offs_end = nullptr;
  if constexpr (kPos) {
    positions = AssignBlocks(_s->pos, nblocks, next);
  }
  if constexpr (kOffs) {
    offs_start = AssignBlocks(_s->offs_start, nblocks, next);
    offs_end = AssignBlocks(_s->offs_end, nblocks, next);
  }

  auto* const cursors = _s->cursors.data();
  const auto field = _field->Meta().id;
  LogColumnReader term_ids{log.TermIds(), field};
  auto pos_col = [&] {
    if constexpr (kPos) {
      return LogColumnReader{log.Pos(), field};
    } else {
      return std::monostate{};
    }
  }();
  auto delta_col = [&] {
    if constexpr (kOffs) {
      return LogColumnReader{log.OffsDelta(), field};
    } else {
      return std::monostate{};
    }
  }();
  auto len_col = [&] {
    if constexpr (kOffs) {
      return LogColumnReader{log.OffsLen(), field};
    } else {
      return std::monostate{};
    }
  }();

  auto refs = [&] {
    if constexpr (kRefs) {
      return LogColumnReader{log.Refs(), field};
    } else {
      return std::monostate{};
    }
  }();
  [[maybe_unused]] uint64_t refs_consumed = 0;

  LogColumnReader doc_tokens{log.DocTokens(), field};
  const uint64_t doc_slots = log.DocTokens().Size();
  size_t doc_idx = 0;
  uint64_t consumed = 0;
  [[maybe_unused]] uint64_t pos_consumed = 0;
  for (const auto& run : log.Runs()) {
    for (uint32_t k = 0; k < run.ndocs; ++k, ++doc_idx) {
      const doc_id_t doc = run.first_doc + k;
      const uint32_t ntokens = doc_tokens.Read();
      if constexpr (kRefs) {
        if (log.DocRef(doc_idx)) {
          if (ScatterEntry<Log>(log, log.Entries()[refs.Read()], ntokens, doc,
                                docs, positions, offs_start, offs_end)) {
            ++refs_consumed;
            continue;
          }
          ThrowDesyncedLog(field, "reference disagrees with its entry");
        }
      }
      consumed += ntokens;
      [[maybe_unused]] uint32_t offs = 0;
      const auto emit = [&](auto&& pos_of) {
        for (uint32_t j = 0; j < ntokens; ++j) {
          const auto c = cursors[term_ids.Read()]++;
          Put(docs, c, doc);
          if constexpr (kPos) {
            Put(positions, c, pos_of(j));
          }
          if constexpr (kOffs) {
            offs += delta_col.Read();
            Put(offs_start, c, offs);
            Put(offs_end, c, offs + len_col.Read());
          }
        }
      };
      if constexpr (kPos) {
        if (log.DocExplicit(doc_idx)) {
          pos_consumed += ntokens;
          uint32_t pos = 0;
          emit([&](uint32_t) {
            pos += pos_col.Read();
            return pos;
          });
        } else {
          emit([](uint32_t j) { return j + 1; });
        }
      } else {
        emit([](uint32_t) { return uint32_t{0}; });
      }
    }
  }
  if (doc_idx != doc_slots) [[unlikely]] {
    ThrowDesyncedLog(_field->Meta().id, "runs disagree with doc slots");
  }
  if (consumed != nids) [[unlikely]] {
    ThrowDesyncedLog(_field->Meta().id, "ids outlive the doc slots");
  }
  if (refs_consumed != log.Refs().Size()) [[unlikely]] {
    ThrowDesyncedLog(_field->Meta().id, "references outlive the doc slots");
  }
  if constexpr (kPos) {
    if (pos_consumed != log.Pos().Size()) [[unlikely]] {
      ThrowDesyncedLog(_field->Meta().id, "pos column disagrees with ids");
    }
  }
  for (size_t r = 0, n = _s->ranked.size(); r < n; ++r) {
    SDB_ASSERT(_s->cursors[_s->ranked[r].id] == _s->bounds[r + 1]);
  }
}

}  // namespace irs
