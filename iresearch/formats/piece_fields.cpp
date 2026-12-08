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

#include "iresearch/formats/piece_fields.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <limits>
#include <span>
#include <utility>

#include "iresearch/formats/index/segment_index.hpp"
#include "iresearch/formats/index/term_dict_reader.hpp"
#include "iresearch/utils/conjunction_acceptor.hpp"
#include "iresearch/utils/levenshtein_acceptor.hpp"
#include "iresearch/utils/regexp_acceptor.hpp"

namespace irs {
namespace {

constexpr byte_type kNoTermBytes = 0;

enum class Position : uint8_t {
  Before,
  At,
  After,
};

template<bool kHasPayload>
class PieceTermIterator : public SeekTermIterator {
 public:
  PieceTermIterator(ArenaAllocator& arena,
                    const PieceTermReader& field) noexcept
    : _field{&field}, _postings{.arena = &arena}, _count{field.size()} {}

  PieceTermIterator(ArenaAllocator& arena, const PieceTermReader& field,
                    std::span<const uint32_t> matches,
                    std::span<const byte_type> payloads) noexcept
    : _field{&field},
      _matches{matches},
      _payloads{payloads},
      _postings{.arena = &arena},
      _count{_matches.size()} {
    SDB_ASSERT(Filtered());
    if constexpr (kHasPayload) {
      _pay.value = {&_payload, sizeof(_payload)};
    }
  }

  Attribute* GetMutable(TypeInfo::type_id type) noexcept final {
    if constexpr (kHasPayload) {
      if (type == irs::Type<PayAttr>::id()) {
        return &_pay;
      }
    }
    return type == irs::Type<TermAttr>::id() ? &_term : nullptr;
  }

  bytes_view value() const noexcept final { return _term.value; }

  bool next() final {
    switch (_position) {
      case Position::After:
        return false;
      case Position::Before:
        _at = 0;
        break;
      case Position::At:
        ++_at;
        break;
    }
    return Stand();
  }

  SeekResult seek_ge(bytes_view target) final {
    if (Filtered()) {
      _at = static_cast<size_t>(
        absl::c_lower_bound(_matches, target,
                            [&](uint32_t entry, bytes_view term) {
                              return _field->TermOf(entry) < term;
                            }) -
        _matches.begin());
    } else {
      _at = _field->LowerBound(target);
    }
    if (!Stand()) {
      return SeekResult::End;
    }
    return _term.value == target ? SeekResult::Found : SeekResult::NotFound;
  }

  bool seek(bytes_view target) final {
    return seek_ge(target) == SeekResult::Found;
  }

  const PostingMeta& cookie() const final { return _field->MetaAt(Entry()); }

  TermPostings& postings(IndexFeatures features) final {
    return _field->PostingsOf(features, _field->MetaAt(Entry()), _postings);
  }

 private:
  bool Filtered() const noexcept { return !_matches.empty(); }
  size_t Entry() const noexcept { return Filtered() ? _matches[_at] : _at; }

  bool Stand() noexcept {
    if (_at >= _count) {
      _position = Position::After;
      _term.value = {};
      return false;
    }
    _position = Position::At;
    _term.value = _field->TermOf(Entry());
    if constexpr (kHasPayload) {
      _payload = _payloads[_at];
    }
    return true;
  }

  const PieceTermReader* _field;
  std::span<const uint32_t> _matches;
  std::span<const byte_type> _payloads;
  PostingsSlot _postings;
  TermAttr _term;
  PayAttr _pay;
  byte_type _payload = 0;
  size_t _count;
  size_t _at = 0;
  Position _position = Position::Before;
};

template<typename A>
SeekTermIterator::ptr Filtered(const PieceTermReader& field, const A& a,
                               ArenaAllocator& arena) {
  ArenaAppender<uint32_t> matches{arena};
  ArenaAppender<byte_type> payloads{arena};
  for (size_t i = 0; i != field.size(); ++i) {
    if constexpr (A::kHasPayload) {
      typename A::PayloadType payload{};
      if (a.Matches(field.TermOf(i), payload)) {
        matches.push_back(static_cast<uint32_t>(i));
        payloads.push_back(static_cast<byte_type>(payload));
      }
    } else if (a.Matches(field.TermOf(i))) {
      matches.push_back(static_cast<uint32_t>(i));
    }
  }
  if (matches.empty()) {
    return SeekTermIterator::empty(arena);
  }
  const std::span<const uint32_t> entries = matches.Finish();
  const std::span<const byte_type> bytes = payloads.Finish();
  return MakeArenaUnique<PieceTermIterator<A::kHasPayload>>(arena, arena, field,
                                                            entries, bytes);
}

}  // namespace

PieceTermReader::PieceTermReader(const SegmentIndex& owner, FieldMeta meta,
                                 uint32_t width,
                                 TrackedScratchVector<byte_type>&& terms,
                                 TrackedVector<Entry>&& entries, uint64_t docs,
                                 uint64_t total_freq)
  : _owner{&owner},
    _meta{std::move(meta)},
    _terms{std::move(terms)},
    _entries{std::move(entries)},
    _docs{docs} {
  SDB_ASSERT(!_entries.empty());
  SDB_ENSURE(total_freq <= std::numeric_limits<uint32_t>::max(),
             "piece: total frequency ", total_freq, " exceeds uint32_t::max");
  key_width = width;
  _freq.value = static_cast<uint32_t>(total_freq);
}

bytes_view PieceTermReader::Terms() const noexcept {
  return _terms.empty() ? bytes_view{&kNoTermBytes, 0}
                        : bytes_view{_terms.data(), _terms.size()};
}

size_t PieceTermReader::LowerBound(bytes_view term) const noexcept {
  size_t lo = 0;
  size_t hi = _entries.size();
  while (lo < hi) {
    const auto mid = lo + (hi - lo) / 2;
    if (TermOf(mid) < term) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

size_t PieceTermReader::Find(bytes_view term) const noexcept {
  const auto i = LowerBound(term);
  return i != _entries.size() && TermOf(i) == term ? i : _entries.size();
}

SeekTermIterator::ptr PieceTermReader::iterator(ArenaAllocator& arena) const {
  return MakeArenaUnique<PieceTermIterator<false>>(arena, arena, *this);
}

SeekTermIterator::ptr PieceTermReader::iterator(const RegexpAcceptor& a,
                                                ArenaAllocator& arena) const {
  return Filtered(*this, a, arena);
}

SeekTermIterator::ptr PieceTermReader::iterator(const LevenshteinAcceptor& a,
                                                ArenaAllocator& arena) const {
  return a.Visit(
    [&](const auto& typed) { return Filtered(*this, typed, arena); });
}

SeekTermIterator::ptr PieceTermReader::iterator(
  const LevenshteinPrefixAcceptor& a, ArenaAllocator& arena) const {
  return a.Visit(
    [&](const auto& typed) { return Filtered(*this, typed, arena); });
}

SeekTermIterator::ptr PieceTermReader::iterator(const RegexpConjunction& a,
                                                ArenaAllocator& arena) const {
  return Filtered(*this, a, arena);
}

SeekTermIterator::ptr PieceTermReader::iterator(const FuzzyConjunction& a,
                                                ArenaAllocator& arena) const {
  return Filtered(*this, a, arena);
}

PostingMeta PieceTermReader::Lookup(bytes_view term, TrackedAllocator<>) const {
  const auto i = Find(term);
  return i == _entries.size() ? PostingMeta{} : _entries[i].meta;
}

void PieceTermReader::LookupBatch(size_t count, TermAt term, FoundTerm found,
                                  TrackedAllocator<>) const {
  for (size_t i = 0; i != count; ++i) {
    if (const auto at = Find(term(i)); at != _entries.size()) {
      found(i, _entries[at].meta);
    }
  }
}

void PieceTermReader::ReadDocs(bytes_view term, Acceptor acceptor,
                               TrackedAllocator<> alloc) const {
  ReadDocs(Lookup(term, alloc), acceptor);
}

void PieceTermReader::ReadDocs(const PostingMeta& meta,
                               Acceptor acceptor) const {
  _owner->Postings().ReadDocs(_meta.index_features, meta, false, acceptor);
}

bool PieceTermReader::CoverRange(bytes_view from, bytes_view to,
                                 TermVisitor visit, TrackedAllocator<>) const {
  const size_t begin = from.empty() ? 0 : LowerBound(from);
  const size_t end = to.empty() ? _entries.size() : LowerBound(to);
  for (auto i = begin; i < end; ++i) {
    if (!visit(TermOf(i), _entries[i].meta)) {
      break;
    }
  }
  return false;
}

void PieceTermReader::SampleTerms(
  uint64_t bytes, TrackedAllocator<>,
  absl::FunctionRef<void(std::span<const bytes_view>)> visit) const {
  constexpr size_t kRun = 16;
  constexpr uint64_t kRunBytes = 256;
  const auto runs = std::max<uint64_t>(1, bytes / kRunBytes);
  const auto step =
    std::max<size_t>(kRun, static_cast<size_t>(_entries.size() / runs));
  std::array<bytes_view, kRun> run;
  uint64_t taken = 0;
  for (size_t i = 0; i < _entries.size() && taken < bytes; i += step) {
    size_t n = 0;
    for (; n != kRun && i + n != _entries.size(); ++n) {
      run[n] = TermOf(i + n);
      taken += run[n].size();
    }
    visit({run.data(), n});
  }
}

PostingsHandles PieceTermReader::Handles() const noexcept {
  return _owner->Postings().Handles();
}

Attribute* PieceTermReader::GetMutable(TypeInfo::type_id type) noexcept {
  return type == irs::Type<FreqAttr>::id() &&
             _meta.dict.member == DictMember::Strings
           ? &_freq
           : nullptr;
}

TermPostings& PieceTermReader::PostingsOf(IndexFeatures features,
                                          const PostingMeta& meta,
                                          PostingsSlot& slot) const {
  return _owner->Postings().Postings(_meta.index_features, features, meta,
                                     false, slot);
}

PieceFieldWriter::PieceFieldWriter(SegmentIndex& fields, bool compaction,
                                   TrackedAllocator<> alloc)
  : _pw{alloc},
    _fields{&fields},
    _terms{fields.Allocator()},
    _entries{fields.Allocator()},
    _compaction{compaction} {}

void PieceFieldWriter::prepare(const FlushState& state, uint64_t) {
  SDB_ASSERT(state.clusters.empty());
  _pw.Prepare(state);
}

void PieceFieldWriter::BeginField() noexcept {
  _terms.clear();
  _entries.clear();
}

void PieceFieldWriter::Add(bytes_view term, const PostingMeta& posting) {
  SDB_ASSERT(posting.docs_count != 0);
  SDB_ASSERT(_entries.empty() ||
             (bytes_view{_terms.data() + _entries.back().begin,
                         _entries.back().size} < term));
  _entries.push_back({.begin = static_cast<uint32_t>(_terms.size()),
                      .size = static_cast<uint32_t>(term.size()),
                      .meta = posting});
  _terms.insert(_terms.end(), term.begin(), term.end());
}

void PieceFieldWriter::write(DictRef dict, const BasicTermReader& reader) {
  const auto props = reader.properties();
  _pw.SetTermPayloadWriter(reader.PayloadWriter());
  _pw.BeginField(props);
  BeginField();
  FieldMeta meta{reader.id(), props.index_features};
  meta.norm = props.norm;
  meta.dict = dict;
  const bool freq =
    IndexFeatures::None != (props.index_features & IndexFeatures::Freq);
  uint64_t total_freq = 0;
  const auto consume = [&](bytes_view term, const PostingMeta& posting) {
    total_freq += freq ? posting.freq : posting.docs_count;
    if (posting.docs_count != 0) {
      Add(term, posting);
    }
  };
  auto& terms = reader.iterator();
  if (_compaction) {
    while (terms.next()) {
      PostingMeta posting;
      _pw.Write(terms.postings(props.index_features), posting);
      consume(terms.value(), posting);
    }
  } else {
    constexpr size_t kTermBatch = 128;
    bytes_view term_batch[kTermBatch];
    PostingRows posting_batch[kTermBatch];
    while (const size_t n = terms.NextTermsWithPostings(
             term_batch, posting_batch, props.index_features)) {
      for (size_t i = 0; i != n; ++i) {
        PostingMeta posting;
        _pw.WritePostings(posting_batch[i], posting);
        consume(term_batch[i], posting);
      }
    }
  }
  const auto stats = _pw.EndField();
  _fields->AddPiece(std::move(meta), reader.key_width, std::move(_terms),
                    std::move(_entries), stats.docs_count, total_freq);
}

void PieceFieldWriter::WriteSlot(field_id id, DictRef dict,
                                 std::span<const doc_id_t> docs) {
  BeginSlot();
  PostingMeta posting;
  _pw.WritePostings(
    PostingRows{.span = {.docs = docs.data(), .count = docs.size()}}, posting);
  EndSlot(id, dict, posting);
}

void PieceFieldWriter::WriteSlot(field_id id, DictRef dict,
                                 TermPostings& docs) {
  BeginSlot();
  PostingMeta posting;
  _pw.Write(docs, posting);
  EndSlot(id, dict, posting);
}

void PieceFieldWriter::BeginSlot() {
  _pw.SetTermPayloadWriter(nullptr);
  _pw.BeginField({});
  BeginField();
}

void PieceFieldWriter::EndSlot(field_id id, DictRef dict,
                               const PostingMeta& posting) {
  if (posting.docs_count != 0) {
    Add(kSlotTerm, posting);
  }
  _pw.EndField();
  FieldMeta meta{id, IndexFeatures::None};
  meta.dict = dict;
  _fields->AddPiece(std::move(meta), 0, std::move(_terms), std::move(_entries),
                    posting.docs_count, 0);
}

void PieceFieldWriter::end() { _pw.End(); }

}  // namespace irs
