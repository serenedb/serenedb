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

#include "iresearch/formats/term_dict/single.hpp"

#include <memory>
#include <utility>

#include "iresearch/formats/posting/reader.hpp"
#include "iresearch/formats/term_dict/cursor.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/lower_bound.hpp"

namespace irs::term_dict {
namespace {

template<bool HasPayload>
class SingleIterator : public SeekTermIterator {
 public:
  explicit SingleIterator(const SingleTermReader& field,
                          byte_type payload = 0) noexcept
    : _field{&field}, _payload{payload} {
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
  PostingPositions positions() const final { return _field->SinglePositions(); }

 private:
  bool End() noexcept {
    _position = Position::After;
    _term.value = {};
    return false;
  }

  const SingleTermReader* _field;
  TermAttr _term;
  PayAttr _pay;
  byte_type _payload;
  Position _position = Position::Before;
};

template<typename A>
SeekTermIterator::ptr SingleFor(const SingleTermReader& field, const A& a) {
  if constexpr (A::kHasPayload) {
    typename A::PayloadType payload{};
    if (a.Matches(field.min(), payload)) {
      return std::make_unique<SingleIterator<true>>(field, payload);
    }
  } else if (a.Matches(field.min())) {
    return std::make_unique<SingleIterator<false>>(field);
  }
  return SeekTermIterator::empty();
}

}  // namespace

SingleTermReader::SingleTermReader(SegmentReader& owner, FieldHead&& head)
  : _has_score_bounds{head.text.has_score_bounds},
    _owner{&owner},
    _meta{head.id, head.features},
    _term{std::move(head.min)},
    _total_term_freq{head.text.total_freq} {
  _meta.norm = head.text.norm;
  _meta.dict = {.layout = head.layout, .member = head.member};
  key_width = head.width;
  single_valued = true;

  const auto& record = head.record;
  if (head.width > kMaxStride ||
      PostingsReader::decode(record.bytes.data(), head.features,
                             _has_score_bounds, _single) != record.size) {
    Corrupted("record", head.id);
  }
}

SeekTermIterator::ptr SingleTermReader::iterator() const {
  return std::make_unique<SingleIterator<false>>(*this);
}

SeekTermIterator::ptr SingleTermReader::iterator(
  const RegexpAcceptor& a) const {
  return SingleFor(*this, a);
}

SeekTermIterator::ptr SingleTermReader::iterator(
  const LevenshteinAcceptor& a) const {
  return a.Visit([&](const auto& typed) { return SingleFor(*this, typed); });
}

SeekTermIterator::ptr SingleTermReader::iterator(
  const LevenshteinPrefixAcceptor& a) const {
  return a.Visit([&](const auto& typed) { return SingleFor(*this, typed); });
}

SeekTermIterator::ptr SingleTermReader::iterator(
  const RegexpConjunction& a) const {
  return SingleFor(*this, a);
}

SeekTermIterator::ptr SingleTermReader::iterator(
  const FuzzyConjunction& a) const {
  return SingleFor(*this, a);
}

void SingleTermReader::LookupBatch(size_t count, TermAt term,
                                   FoundTerm found) const {
  for (auto i =
         PartitionIndex(0, count, [&](size_t j) { return term(j) < min(); });
       i != count && term(i) == min(); ++i) {
    found(i, _single.meta, [&] { return _single.pos; });
  }
}

bool SingleTermReader::CoverRange(bytes_view from, bytes_view to, RangeEnds,
                                  TermVisitor visit_term, RangeVisitor) const {
  if ((from.empty() || from <= min()) && (to.empty() || min() < to)) {
    visit_term(min(), _single.meta);
  }
  return false;
}

TermEstimator::ptr SingleTermReader::Estimator() const {
  class OfOne final : public TermEstimator {
   public:
    explicit OfOne(bytes_view term) noexcept
      : TermEstimator{{.block = 0, .entry = 1}}, _term{term} {}

    Place Find(bytes_view term) final {
      return {.block = 0, .entry = term > _term};
    }

   private:
    bytes_view _term;
  };
  return std::make_unique<OfOne>(min());
}

void SingleTermReader::ReadDocs(bytes_view term, Acceptor acceptor) const {
  ReadPostingDocs(*this, Lookup(term), acceptor);
}

void SingleTermReader::ReadDocs(const PostingMeta& meta,
                                Acceptor acceptor) const {
  ReadPostingDocs(*this, meta, acceptor);
}

PostingsHandles SingleTermReader::Handles() const noexcept {
  return _owner->Postings().Handles();
}

}  // namespace irs::term_dict
