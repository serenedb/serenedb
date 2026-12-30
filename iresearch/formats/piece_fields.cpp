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

#include <algorithm>
#include <array>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/formats/posting/reader.hpp"
#include "iresearch/formats/term_dict/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/utils/automaton/conjunction_acceptor.hpp"
#include "iresearch/utils/automaton/levenshtein_acceptor.hpp"
#include "iresearch/utils/automaton/regexp_acceptor.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs {
namespace {

enum class Position : uint8_t {
  Before,
  At,
  After,
};

struct TermBound {
  size_t offset;
  bool exact = false;
};

TermBound SeekTerm(const PieceTermReader& field, bytes_view term,
                   size_t near = 0) noexcept {
  bool exact = false;
  const auto below = [&](size_t i) {
    const auto order = field.TermOf(i) <=> term;
    exact |= order == 0;
    return order < 0;
  };
  size_t lo = 0;
  size_t hi = field.size();
  if (near != 0) {
    lo = GallopIndex(near, hi, below);
    return {lo, exact};
  }
  while (lo < hi) {
    const auto middle = lo + (hi - lo) / 2;
    if (below(middle)) {
      lo = middle + 1;
    } else {
      hi = middle;
    }
  }
  return {lo, exact};
}

template<bool kHasPayload>
class PieceTermIterator : public SeekTermIterator {
 public:
  explicit PieceTermIterator(const PieceTermReader& field) noexcept
    : _field{&field}, _count{field.size()} {}

  PieceTermIterator(const PieceTermReader& field, std::vector<uint32_t> matches,
                    std::vector<byte_type> payloads) noexcept
    : _field{&field},
      _matches{std::move(matches)},
      _payloads{std::move(payloads)},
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
      if (!Stand()) {
        return SeekResult::End;
      }
      return _term.value == target ? SeekResult::Found : SeekResult::NotFound;
    }
    const auto bound = SeekTerm(*_field, target);
    _at = bound.offset;
    if (!Stand()) {
      return SeekResult::End;
    }
    return bound.exact ? SeekResult::Found : SeekResult::NotFound;
  }

  bool seek(bytes_view target) final {
    return seek_ge(target) == SeekResult::Found;
  }

  const PostingMeta& cookie() const final { return _field->MetaAt(Entry()); }

  PostingPositions positions() const final {
    return _field->PositionsAt(Entry());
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
  std::vector<uint32_t> _matches;
  std::vector<byte_type> _payloads;
  TermAttr _term;
  PayAttr _pay;
  byte_type _payload = 0;
  Position _position = Position::Before;
  size_t _count;
  size_t _at = 0;
};

template<bool kHasPayload>
SeekTermIterator::ptr Only(const PieceTermReader& field,
                           std::vector<uint32_t> matches,
                           std::vector<byte_type> payloads) {
  if (matches.empty()) {
    return SeekTermIterator::empty();
  }
  return std::make_unique<PieceTermIterator<kHasPayload>>(
    field, std::move(matches), std::move(payloads));
}

template<typename A>
SeekTermIterator::ptr Filtered(const PieceTermReader& field, const A& a,
                               const TermWalk& walk) {
  SDB_ASSERT(walk.blocks == TermBlocks{});
  std::vector<uint32_t> matches;
  std::vector<byte_type> payloads;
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
  return Only<A::kHasPayload>(field, std::move(matches), std::move(payloads));
}

template<typename A>
SeekTermIterator::ptr Walk(const PieceTermReader& field, const A& a,
                           const TermWalk& walk) {
  SDB_ASSERT(walk.blocks == TermBlocks{});
  std::vector<uint32_t> matches;
  std::vector<byte_type> payloads;
  std::vector<typename A::State> states{a.Start()};
  const bytes_view prefix = a.LowerBound();
  bytes_view walked;
  for (size_t i = field.LowerBound(prefix); i != field.size();) {
    const bytes_view term = field.TermOf(i);
    const size_t shared = CommonPrefixLength(walked, term);
    walked = term;
    states.resize(std::max(states.size(), term.size() + 1));
    auto state = states[shared];
    size_t alive = shared;
    for (; alive != term.size(); ++alive) {
      state = a.Step(state, term[alive]);
      if (!A::Alive(state)) {
        break;
      }
      states[alive + 1] = state;
    }
    if (alive < std::min(prefix.size(), term.size())) {
      break;
    }
    typename A::PayloadType payload{};
    if (alive == term.size() && a.Accept(state, payload)) {
      matches.push_back(static_cast<uint32_t>(i));
      payloads.push_back(payload);
    }
    ++i;
    if (alive != term.size()) {
      const bytes_view dead = term.substr(0, alive + 1);
      i = GallopIndex(i, field.size(), [&](size_t at) IRS_FORCE_INLINE {
        return field.TermOf(at).starts_with(dead);
      });
    }
  }
  return Only<true>(field, std::move(matches), std::move(payloads));
}

}  // namespace

PieceTermReader::PieceTermReader(const SegmentReader& owner, FieldMeta meta,
                                 uint32_t width) noexcept
  : _owner{&owner}, _meta{std::move(meta)} {
  key_width = width;
}

void PieceTermReader::Add(bytes_view term, const PostingRecord& record) {
  SDB_ASSERT(record.meta.docs_count != 0);
  SDB_ASSERT(_entries.empty() || TermOf(_entries.size() - 1) < term);
  _entries.push_back({.begin = static_cast<uint32_t>(_terms.size()),
                      .size = static_cast<uint32_t>(term.size()),
                      .record = record});
  _terms.append(term);
}

void PieceTermReader::Seal(uint64_t docs, uint64_t total_freq) {
  _docs = docs;
  _total_term_freq = total_freq;
}

size_t PieceTermReader::LowerBound(bytes_view term) const noexcept {
  return SeekTerm(*this, term).offset;
}

size_t PieceTermReader::Find(bytes_view term) const noexcept {
  const auto bound = SeekTerm(*this, term);
  return bound.exact ? bound.offset : _entries.size();
}

SeekTermIterator::ptr PieceTermReader::iterator() const {
  return std::make_unique<PieceTermIterator<false>>(*this);
}

SeekTermIterator::ptr PieceTermReader::iterator(const RegexpAcceptor& a,
                                                const TermWalk& walk) const {
  return Filtered(*this, a, walk);
}

SeekTermIterator::ptr PieceTermReader::iterator(const LevenshteinAcceptor& a,
                                                const TermWalk& walk) const {
  return a.Visit([&](const auto& typed) { return Walk(*this, typed, walk); });
}

SeekTermIterator::ptr PieceTermReader::iterator(
  const LevenshteinPrefixAcceptor& a, const TermWalk& walk) const {
  return a.Visit([&](const auto& typed) { return Walk(*this, typed, walk); });
}

SeekTermIterator::ptr PieceTermReader::iterator(const RegexpConjunction& a,
                                                const TermWalk& walk) const {
  return Filtered(*this, a, walk);
}

SeekTermIterator::ptr PieceTermReader::iterator(const FuzzyConjunction& a,
                                                const TermWalk& walk) const {
  if (a.HasPatterns()) {
    return Filtered(*this, a, walk);
  }
  return a.Visit(
    [&](const auto& dfa) { return Walk(*this, dfa.Fuzzy(), walk); });
}

PostingMeta PieceTermReader::Lookup(bytes_view term) const {
  const auto i = Find(term);
  return i == _entries.size() ? PostingMeta{} : MetaAt(i);
}

void PieceTermReader::LookupBatch(size_t count, TermAt term,
                                  FoundTerm found) const {
  constexpr size_t kNear = 8;
  constexpr size_t kDense = 64;
  SDB_ASSERT(!_entries.empty());
  const bool dense = _entries.size() < count * kDense;
  size_t next = 0;
  bool near = false;
  for (size_t i = 0; i != count; ++i) {
    const auto key = term(i);
    SDB_ASSERT(i == 0 || term(i - 1) <= key);
    const auto order = TermOf(next) <=> key;
    if (order > 0) {
      i = GallopIndex(i + 1, count,
                      [&](size_t j) { return term(j) < TermOf(next); }) -
          1;
      continue;
    }
    if (order < 0) {
      const auto bound = SeekTerm(*this, key, near ? next + 1 : 0);
      near = dense || bound.offset - next < kNear;
      next = bound.offset;
      if (next == _entries.size()) {
        return;
      }
      if (!bound.exact) {
        continue;
      }
    }
    found(i, MetaAt(next), [&] { return PositionsAt(next); });
  }
}

void PieceTermReader::ReadDocs(bytes_view term, Acceptor acceptor) const {
  ReadPostingDocs(*this, Lookup(term), acceptor);
}

void PieceTermReader::ReadDocs(const PostingMeta& meta,
                               Acceptor acceptor) const {
  ReadPostingDocs(*this, meta, acceptor);
}

bool PieceTermReader::CoverRange(bytes_view from, bytes_view to,
                                 TermVisitor visit) const {
  const size_t begin = from.empty() ? 0 : LowerBound(from);
  const size_t end = to.empty() ? _entries.size() : LowerBound(to);
  for (auto i = begin; i < end; ++i) {
    if (!visit(TermOf(i), MetaAt(i))) {
      break;
    }
  }
  return false;
}

void PieceTermReader::SampleTerms(
  uint64_t bytes,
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

void PieceTermReader::SampleKeys(
  uint64_t step, uint64_t offset,
  absl::FunctionRef<void(bytes_view, bytes_view, uint64_t)> visit) const {
  SDB_ASSERT(step != 0);
  const uint64_t terms = _entries.size();
  for (uint64_t at = 0, next = offset; at < terms;) {
    while (next <= at) {
      next += step;
    }
    const auto end = std::min(next, terms);
    visit(at == 0 ? bytes_view{} : TermOf(static_cast<size_t>(at - 1)),
          TermOf(static_cast<size_t>(at)), end - at);
    at = end;
  }
}

PostingsHandles PieceTermReader::Handles() const noexcept {
  return _owner->Postings().Handles();
}

void PieceFieldWriter::prepare(const FlushState& state, uint64_t) {
  SDB_ASSERT(state.clusters.empty());
  _pw.Prepare(state);
}

void PieceFieldWriter::write(DictRef dict, const BasicTermReader& reader) {
  const auto props = reader.properties();
  _pw.SetTermPayloadWriter(reader.PayloadWriter());
  _pw.BeginField(props);
  FieldMeta meta{reader.id(), props.index_features};
  meta.norm = props.norm;
  meta.dict = dict;
  auto& field = _fields->AddPiece(std::move(meta), reader.key_width);
  const bool freq =
    IndexFeatures::None != (props.index_features & IndexFeatures::Freq);
  uint64_t total_freq = 0;
  const auto consume = [&](bytes_view term, const PostingRecord& posting) {
    total_freq += freq ? posting.meta.freq : posting.meta.docs_count;
    if (posting.meta.docs_count != 0) {
      field.Add(term, posting);
    }
  };
  auto& terms = reader.iterator();
  if (_compaction) {
    while (terms.next()) {
      PostingRecord posting;
      _pw.Write(terms.postings(), posting);
      consume(terms.value(), posting);
    }
  } else {
    constexpr size_t kTermBatch = 128;
    bytes_view term_batch[kTermBatch];
    PostingRows posting_batch[kTermBatch];
    while (const size_t n = terms.NextTermsWithPostings(
             term_batch, posting_batch, props.index_features)) {
      for (size_t i = 0; i != n; ++i) {
        PostingRecord posting;
        _pw.WritePostings(posting_batch[i], posting);
        consume(term_batch[i], posting);
      }
    }
  }
  const auto stats = _pw.EndField();
  _fields->SealPiece(field, stats.docs_count, total_freq);
}

void PieceFieldWriter::WriteSlot(field_id id, DictRef dict,
                                 std::span<const doc_id_t> docs) {
  auto& field = BeginSlot(id, dict);
  PostingRecord posting;
  _pw.WritePostings(
    PostingRows{.span = {.docs = docs.data(), .count = docs.size()}}, posting);
  EndSlot(field, posting);
}

void PieceFieldWriter::WriteSlot(field_id id, DictRef dict,
                                 TermPostings& docs) {
  auto& field = BeginSlot(id, dict);
  PostingRecord posting;
  _pw.Write(docs, posting);
  EndSlot(field, posting);
}

PieceTermReader& PieceFieldWriter::BeginSlot(field_id id, DictRef dict) {
  _pw.SetTermPayloadWriter(nullptr);
  _pw.BeginField({});
  FieldMeta meta{id, IndexFeatures::None};
  meta.dict = dict;
  return _fields->AddPiece(std::move(meta), 0);
}

void PieceFieldWriter::EndSlot(PieceTermReader& field,
                               const PostingRecord& posting) {
  if (posting.meta.docs_count != 0) {
    field.Add(kSlotTerm, posting);
  }
  _pw.EndField();
  _fields->SealPiece(field, posting.meta.docs_count, 0);
}

void PieceFieldWriter::end() { _pw.End(); }

}  // namespace irs
