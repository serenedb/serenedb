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

#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>

#include <functional>
#include <type_traits>
#include <utility>
#include <variant>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/string/term_view.hpp"

namespace irs {
namespace {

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

constexpr uint64_t Joined(uint32_t high, uint32_t low) noexcept {
  return uint64_t{high} << 32 | low;
}
constexpr uint32_t HighOf(uint64_t joined) noexcept {
  return static_cast<uint32_t>(joined >> 32);
}
constexpr uint32_t LowOf(uint64_t joined) noexcept {
  return static_cast<uint32_t>(joined);
}

template<typename Keys>
struct ByDoc : ordering::OneWordKeys {
  static constexpr bool kOrdersTiedWords = true;

  [[no_unique_address]] Keys keys;

  explicit ByDoc(Keys keys) : keys{keys} {}

  template<typename T>
  uint32_t Word(const T& item, size_t) const {
    return HighOf(keys.Word(item, 0));
  }

  template<typename T>
  bool Tied(const T& lhs, const T& rhs) const {
    return Word(lhs, 0) == Word(rhs, 0);
  }

  auto LessFrom(size_t) const { return keys.LessFrom(0); }
};

template<typename T, typename Keys, typename Read, typename Write>
void SortOccurrences(ScatterScratch::SortBuffer<T>& buffer, uint64_t begin,
                     uint64_t end, Keys keys, Read read, Write write) {
  const size_t n = end - begin;
  T* const items = buffer.Start(n);
  for (size_t i = 0; i != n; ++i) {
    items[i] = read(begin + i);
  }
  const auto sorted = buffer.Sort(n, keys);
  for (size_t i = 0; i != n; ++i) {
    write(begin + i, sorted[i]);
  }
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
      SortOccurrences(
        _s->sorted_docs, begin, end, ordering::OneWord{std::identity{}},
        [&](uint64_t i) { return static_cast<uint32_t>(Get(docs, i)); },
        [&](uint64_t i, uint32_t doc) { Put(docs, i, doc); });
    } else if constexpr (kLayout == TokenLayout::TermsPos) {
      SortOccurrences(
        _s->sorted_positions, begin, end,
        ByDoc{ordering::OneWord{std::identity{}}},
        [&](uint64_t i) { return Joined(Get(docs, i), Get(positions, i)); },
        [&](uint64_t i, uint64_t doc_pos) {
          Put(docs, i, HighOf(doc_pos));
          Put(positions, i, LowOf(doc_pos));
        });
    } else {
      auto* const* offs_start = _s->offs_start.data();
      auto* const* offs_end = _s->offs_end.data();
      SortOccurrences(
        _s->sorted_occurrences, begin, end,
        ByDoc{ordering::TwoWords{
          [](const ScatterScratch::Occurrence& occurrence, size_t depth) {
            return depth == 0 ? occurrence.doc_pos : occurrence.offsets;
          }}},
        [&](uint64_t i) {
          return ScatterScratch::Occurrence{
            .doc_pos = Joined(Get(docs, i), Get(positions, i)),
            .offsets = Joined(Get(offs_start, i), Get(offs_end, i)),
          };
        },
        [&](uint64_t i, const ScatterScratch::Occurrence& occurrence) {
          Put(docs, i, HighOf(occurrence.doc_pos));
          Put(positions, i, LowOf(occurrence.doc_pos));
          Put(offs_start, i, HighOf(occurrence.offsets));
          Put(offs_end, i, LowOf(occurrence.offsets));
        });
    }
  }
}

uint64_t ReorderScratchBytes(const FieldInverter& field) noexcept {
  const auto occurrences = field.Log().Size();
  switch (field.Layout()) {
    case TokenLayout::Terms:
      return ScatterScratch::SortBuffer<uint32_t>::BytesFor(occurrences);
    case TokenLayout::TermsPos:
      return ScatterScratch::SortBuffer<uint64_t>::BytesFor(occurrences);
    case TokenLayout::TermsPosOffs:
      return ScatterScratch::SortBuffer<ScatterScratch::Occurrence>::BytesFor(
        occurrences);
  }
  SDB_UNREACHABLE();
}

uint64_t ScatterScratchBytes(const FieldInverter& field) noexcept {
  const uint64_t columns = [&] {
    switch (field.Layout()) {
      case TokenLayout::Terms:
        return 1;
      case TokenLayout::TermsPos:
        return 2;
      case TokenLayout::TermsPosOffs:
        return 4;
    }
    SDB_UNREACHABLE();
  }();
  const auto blocks = (field.Log().Size() + ScatterScratch::kBlockMask) >>
                      ScatterScratch::kBlockShift;
  const auto terms = field.Dictionary().Size();
  return (columns * blocks * ScatterScratch::kBlockValues + 2 * terms + 1) *
           sizeof(uint32_t) +
         ordering::SortBuffer<ordering::WordRow>::BytesFor(terms);
}

void ScatteredField::Reset(const FieldInverter& field, const DocOrder& order) {
  _field = &field;
  if (field.Log().Size() > std::numeric_limits<uint32_t>::max()) [[unlikely]] {
    ThrowDesyncedLog(field.Meta().id, "occurrence count overflows u32");
  }

  _ranked = {};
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
  auto& cursors = _s->cursors;
  auto* const terms = _s->terms.Start(entries.size());
  ResetSizes();
  size_t n = 0;
  for (size_t i = 0; i < entries.size(); ++i) {
    if (cursors[i] != 0) {
      NoteSize(entries[i].GetSize());
      terms[n++].row = i;
    }
  }
  if (KeyWidth() == 0 || KeyWidth() > sizeof(uint64_t)) {
    _ranked = SortTexts(entries.data(), _s->terms, n);
    return;
  }
  for (size_t i = 0; i < n; ++i) {
    terms[i].word = absl::big_endian::Load64(entries[terms[i].row].GetData());
  }
  _ranked = _s->terms.Sort(n, ordering::kByWord);
}

uint64_t ScatteredField::PrefixSums() {
  auto& cursors = _s->cursors;
  auto& bounds = _s->bounds;
  bounds.clear();
  bounds.reserve(_ranked.size() + 1);
  uint64_t sum = 0;
  for (const auto& term : _ranked) {
    const auto n = cursors[term.row];
    cursors[term.row] = static_cast<uint32_t>(sum);
    bounds.push_back(static_cast<uint32_t>(sum));
    sum += n;
  }
  bounds.push_back(static_cast<uint32_t>(sum));
  return sum;
}

template<typename T>
T** ScatteredField::AssignBlocks(TrackedVector<T*>& col, size_t nblocks,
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
  for (size_t r = 0, n = _ranked.size(); r < n; ++r) {
    SDB_ASSERT(_s->cursors[_ranked[r].row] == _s->bounds[r + 1]);
  }
}

}  // namespace irs
