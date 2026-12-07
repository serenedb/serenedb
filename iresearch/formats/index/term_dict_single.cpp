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

#include "iresearch/formats/index/term_dict_single.hpp"

#include <cstring>
#include <limits>
#include <string_view>
#include <utility>

#include "iresearch/formats/index/segment_index.hpp"
#include "iresearch/formats/index/term_dict_cursor.hpp"
#include "iresearch/formats/posting/reader.hpp"
#include "iresearch/utils/assert.hpp"

namespace irs::term_dict {
namespace {

template<bool HasPayload>
class SingleIterator : public SeekTermIterator {
 public:
  SingleIterator(ArenaAllocator& arena, const SingleTermReader& field,
                 byte_type payload = 0) noexcept
    : _field{&field}, _postings{.arena = &arena}, _payload{payload} {
    if constexpr (HasPayload) {
      _pay.value = {&_payload, sizeof(_payload)};
    }
  }

  Attribute* GetMutable(TypeInfo::type_id type) noexcept final {
    if constexpr (HasPayload) {
      if (type == irs::Type<PayAttr>::id()) {
        return &_pay;
      }
    }
    return type == irs::Type<TermAttr>::id() ? &_term : nullptr;
  }

  bytes_view value() const noexcept final { return _term.value; }

  bool next() final {
    if (_position != Position::Before) {
      return End();
    }
    _position = Position::At;
    _term.value = _field->min();
    return true;
  }

  SeekResult seek_ge(bytes_view target) final {
    const auto term = _field->min();
    if (term < target) {
      End();
      return SeekResult::End;
    }
    _position = Position::At;
    _term.value = term;
    return term == target ? SeekResult::Found : SeekResult::NotFound;
  }

  bool seek(bytes_view target) final {
    return seek_ge(target) == SeekResult::Found;
  }

  const PostingMeta& cookie() const final { return _field->SingleMeta(); }

  TermPostings& postings(IndexFeatures features) final {
    return _field->PostingsOf(features, _field->SingleMeta(), _postings);
  }

 private:
  bool End() noexcept {
    _position = Position::After;
    _term.value = {};
    return false;
  }

  const SingleTermReader* _field;
  PostingsSlot _postings;
  TermAttr _term;
  PayAttr _pay;
  byte_type _payload;
  Position _position = Position::Before;
};

template<typename A>
SeekTermIterator::ptr SingleFor(const SingleTermReader& field, const A& a,
                                ArenaAllocator& arena) {
  if constexpr (A::kHasPayload) {
    typename A::PayloadType payload{};
    if (a.Matches(field.min(), payload)) {
      return MakeArenaUnique<SingleIterator<true>>(arena, arena, field,
                                                   payload);
    }
  } else if (a.Matches(field.min())) {
    return MakeArenaUnique<SingleIterator<false>>(arena, arena, field);
  }
  return SeekTermIterator::empty(arena);
}

}  // namespace

SingleTermReader::SingleTermReader(SegmentIndex& owner, const FieldHead& head)
  : _owner{&owner},
    _meta{head.id, head.features},
    _term{ArenaString(owner.Arena(), head.min.AsBytesView())},
    _has_score_bounds{head.text.has_score_bounds} {
  _meta.norm = head.text.norm;
  _meta.dict = {.layout = head.layout, .member = head.member};
  key_width = head.width;
  single_valued = true;
  SDB_ENSURE(head.text.total_freq <= std::numeric_limits<uint32_t>::max(),
             "term dictionary: total frequency ", head.text.total_freq,
             " exceeds uint32_t::max");
  _freq.value = static_cast<uint32_t>(head.text.total_freq);

  const auto corrupted = [&] { Corrupted("record", head.id); };
  const auto size = head.record.GetSize();
  if (head.width > kMaxStride || size > kMaxRecordBytes) {
    corrupted();
  }
  std::array<byte_type, kMaxRecordBytes> record{};
  std::memcpy(record.data(), head.record.GetData(), size);
  if (PostingsReader::decode(record.data(), head.features, _single) != size) {
    corrupted();
  }
}

SeekTermIterator::ptr SingleTermReader::iterator(ArenaAllocator& arena) const {
  return MakeArenaUnique<SingleIterator<false>>(arena, arena, *this);
}

SeekTermIterator::ptr SingleTermReader::iterator(const RegexpAcceptor& a,
                                                 ArenaAllocator& arena) const {
  return SingleFor(*this, a, arena);
}

SeekTermIterator::ptr SingleTermReader::iterator(const LevenshteinAcceptor& a,
                                                 ArenaAllocator& arena) const {
  return a.Visit(
    [&](const auto& typed) { return SingleFor(*this, typed, arena); });
}

SeekTermIterator::ptr SingleTermReader::iterator(
  const LevenshteinPrefixAcceptor& a, ArenaAllocator& arena) const {
  return a.Visit(
    [&](const auto& typed) { return SingleFor(*this, typed, arena); });
}

SeekTermIterator::ptr SingleTermReader::iterator(const RegexpConjunction& a,
                                                 ArenaAllocator& arena) const {
  return SingleFor(*this, a, arena);
}

SeekTermIterator::ptr SingleTermReader::iterator(const FuzzyConjunction& a,
                                                 ArenaAllocator& arena) const {
  return SingleFor(*this, a, arena);
}

void SingleTermReader::LookupBatch(size_t count, TermAt term,
                                   FoundTerm found) const {
  for (size_t i = 0; i != count; ++i) {
    if (term(i) == min()) {
      found(i, _single);
    }
  }
}

bool SingleTermReader::CoverRange(bytes_view from, bytes_view to,
                                  TermVisitor visit) const {
  if ((from.empty() || from <= min()) && (to.empty() || min() < to)) {
    visit(min(), _single);
  }
  return false;
}

PostingsHandles SingleTermReader::Handles() const noexcept {
  return _owner->Postings().Handles();
}

Attribute* SingleTermReader::GetMutable(TypeInfo::type_id type) noexcept {
  return type == irs::Type<FreqAttr>::id() &&
             _meta.dict.member == DictMember::Strings
           ? &_freq
           : nullptr;
}

TermPostings& SingleTermReader::PostingsOf(IndexFeatures features,
                                           const PostingMeta& meta,
                                           PostingsSlot& slot) const {
  return _owner->Postings().Postings(_meta.index_features, features, meta,
                                     _has_score_bounds, slot);
}

void SingleTermReader::VisitPostings(
  IndexFeatures features, const PostingMeta& meta,
  absl::FunctionRef<void(TermPostings&)> visit) const {
  _owner->Postings().VisitPostings(_meta.index_features, features, meta,
                                   _has_score_bounds, visit);
}

}  // namespace irs::term_dict
