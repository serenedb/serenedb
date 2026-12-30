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

#pragma once

#include <algorithm>
#include <bit>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/leaf/posting_leaf.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

template<typename InputType>
class PostingProbe : public PostingLeaf<InputType, kProbeShape> {
  using Base = PostingLeaf<InputType, kProbeShape>;
  using Kind = block_io::FillLeaf::Kind;

  using Base::_cursor;
  using Base::_doc;
  using Base::_docs;
  using Base::_last;
  using Base::kBits;
  using Base::kBlock;
  using Base::ReadLeafFill;
  using Base::SeekToLeaf;

 public:
  using Base::HintSpans;

  PostingProbe() = default;

  PostingProbe(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               IndexFeatures layout, bool bounds) {
    Prepare(meta, doc_in, layout, bounds);
  }

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               IndexFeatures layout, bool bounds);

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) {
    if (target <= _doc) [[unlikely]] {
      return _doc;
    }

    if (_last < target && !ReadTo(target)) [[unlikely]] {
      return _doc = doc_limits::kEOF;
    }

    if (_kind == Kind::DocsBlock) [[likely]] {
      return _doc = *BranchlessLowerBound<doc_limits::kBlockSize>(
               std::begin(_docs), target);
    }

    if (_kind == Kind::DocsTail) {
      const auto* const end = std::cend(_docs);
      const auto* const it = ScanNotBelow(end - _len, end, target);
      _len = static_cast<uint32_t>(end - it);
      return _doc = it != end ? *it : doc_limits::kEOF;
    }

    const auto first = _cursor.base + 1;
    if (_kind == Kind::Bitset) {
      return ProbeBitset(std::max(target, first));
    }

    SDB_ASSERT(_kind == Kind::Run);
    return _doc = std::max(target, first);
  }

  uint32_t CountMembers(const doc_id_t* docs, uint32_t n);

  uint32_t Drop(doc_id_t* IRS_RESTRICT docs, score_t* IRS_RESTRICT scores,
                uint32_t n);

 private:
  IRS_FORCE_INLINE doc_id_t ProbeBitset(doc_id_t target) noexcept {
    SDB_ASSERT(target > _cursor.base);
    const auto origin = block_codec::BitsetBase(_cursor.base);
    const auto bit = target - origin;
    const auto w = bit / kBits;
    if (const auto word = _bitset[w] >> (bit % kBits); word != 0) {
      return _doc = target + std::countr_zero(word);
    }
    return origin + (w + 1) * kBits;
  }

  void ReadLeaf(doc_id_t prev) {
    const auto read = ReadLeafFill(prev);
    _bitset = read.bitset;
    _kind = read.leaf.kind;
    _len = read.len;
  }

  bool ReadTo(doc_id_t target);

  // Calls visit(i) for the first document of each leaf, which returns the first
  // one behind that leaf. Returns the first one behind the end of the list.
  template<typename Visit>
  IRS_FORCE_INLINE uint32_t ForEachLeafOf(const doc_id_t* docs, uint32_t n,
                                          Visit&& visit) {
    uint32_t blocks[kBlock];
    const auto landings = n != 0 ? this->Landings(docs, n, blocks) : 0;
    uint32_t landed = 0;
    uint32_t i = 0;
    while (i != n) {
      if (docs[i] > _last) {
        if (landed != landings) {
          this->LandOn(blocks[landed++],
                       [this](doc_id_t prev)
                         IRS_FORCE_INLINE { ReadLeaf(prev); });
        } else if (!ReadTo(docs[i])) {
          _doc = doc_limits::kEOF;
          break;
        }
      }
      i = visit(i);
    }
    return i;
  }

  const UnalignedWord* _bitset = nullptr;
  Kind _kind = Kind::DocsTail;
  uint32_t _len = 0;
};

template<typename InputType>
void PostingProbe<InputType>::Prepare(const PostingMeta& meta,
                                      const duckdb::InputFile* doc_in,
                                      IndexFeatures layout, bool bounds) {
  this->SetFreqLen(FeaturesHaveFreq(layout));
  if (!this->OpenList(meta, doc_in, layout, bounds)) {
    this->SetInline(meta);
    _len = meta.docs_count;
    _kind = InlineKindOf(meta);
  }
}

template<typename InputType>
uint32_t PostingProbe<InputType>::CountMembers(const doc_id_t* docs,
                                               uint32_t n) {
  uint32_t hits = 0;
  ForEachLeafOf(docs, n, [&](uint32_t i) IRS_FORCE_INLINE {
    if (docs[i] <= _cursor.base) [[unlikely]] {
      return i + 1;
    }
    SDB_ASSERT(docs[i] <= _last);
    const auto last = _last;
    switch (_kind) {
      case Kind::DocsBlock:
        do {
          const auto doc = docs[i];
          hits += static_cast<uint32_t>(
            *BranchlessLowerBound<kBlock>(std::begin(_docs), doc) == doc);
        } while (++i != n && docs[i] <= last);
        break;
      case Kind::Bitset: {
        const auto origin = block_codec::BitsetBase(_cursor.base);
        do {
          const auto bit = docs[i] - origin;
          hits +=
            static_cast<uint32_t>((_bitset[bit / kBits] >> (bit % kBits)) & 1);
        } while (++i != n && docs[i] <= last);
        break;
      }
      case Kind::Run:
        do {
          ++hits;
        } while (++i != n && docs[i] <= last);
        break;
      default: {
        SDB_ASSERT(_kind == Kind::DocsTail);
        const auto* const end = std::cend(_docs);
        const auto* const first = end - _len;
        do {
          const auto doc = docs[i];
          hits += static_cast<uint32_t>(
            *LeafLowerBound<kBlock>(first, end, doc) == doc);
        } while (++i != n && docs[i] <= last);
      }
    }
    return i;
  });
  return hits;
}

template<typename InputType>
uint32_t PostingProbe<InputType>::Drop(doc_id_t* IRS_RESTRICT docs,
                                       score_t* IRS_RESTRICT scores,
                                       uint32_t n) {
  uint32_t kept = 0;
  auto end = ForEachLeafOf(docs, n, [&](uint32_t i) IRS_FORCE_INLINE {
    const auto last = _last;
    do {
      const auto doc = docs[i];
      const auto next = Probe(doc);
      const auto stop = std::min<doc_id_t>(next, last + 1);
      docs[kept] = doc;
      scores[kept] = scores[i];
      kept += static_cast<uint32_t>(next != doc);
      while (++i != n && docs[i] < stop) {
        docs[kept] = docs[i];
        scores[kept] = scores[i];
        ++kept;
      }
    } while (i != n && docs[i] <= last);
    return i;
  });
  for (; end != n; ++end) {
    docs[kept] = docs[end];
    scores[kept] = scores[end];
    ++kept;
  }
  return kept;
}

template<typename InputType>
bool PostingProbe<InputType>::ReadTo(doc_id_t target) {
  return SeekToLeaf(target,
                    [this](doc_id_t prev) IRS_FORCE_INLINE { ReadLeaf(prev); });
}

extern template class PostingProbe<duckdb::MemoryReader>;
extern template class PostingProbe<duckdb::InputFileReader>;

}  // namespace irs::detail
