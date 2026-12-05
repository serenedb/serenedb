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

#include <bit>
#include <cstdint>

#include "iresearch/formats/posting/block_io.hpp"
#include "iresearch/formats/posting/common.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::detail {

class MaskedLeaf {
  using Kind = block_io::FillLeaf::Kind;

 public:
  static constexpr uint32_t kBlock = doc_limits::kBlockSize;

  void Inline(uint32_t len, bool run) noexcept {
    _len = len;
    _at = kBlock - len;
    _index = kBlock - len;
    _words = 0;
    _kind = run ? Kind::Run : Kind::DocsTail;
  }

  void Reset(const block_io::FillLeaf& leaf, const UnalignedWord* bitset,
             uint32_t len) noexcept {
    _bitset = bitset;
    _len = len;
    _at = kBlock - len;
    _words = leaf.words;
    _kind = leaf.kind;
    auto rank = kBlock - len;
    for (uint32_t w = 0; w != _words; ++w) {
      _ranks[w] = static_cast<uint8_t>(rank);
      rank += static_cast<uint32_t>(std::popcount(bitset[w]));
    }
  }

  uint32_t Index() const noexcept { return _index; }

  uint32_t Len() const noexcept { return _len; }

  PostingBits Bits(doc_id_t prev) const noexcept {
    if (_kind != Kind::Bitset || _len != kBlock) {
      return {};
    }
    return {.words = reinterpret_cast<const byte_type*>(_bitset),
            .count = _words,
            .origin = block_codec::BitsetBase(prev)};
  }

  template<bool Parked>
  void Materialize(doc_id_t base, doc_id_t* out) const noexcept {
    if (block_io::IsDocs(_kind)) {
      return;
    }
    if (_kind == Kind::Run) {
      block_codec::FillProgression(out, _len, base, 1);
      return;
    }
    if constexpr (Parked) {
      uint64_t words[block_codec::kMaxBitsetWords];
      std::memcpy(words, _bitset, size_t{_words} * sizeof(uint64_t));
      block_io::MaterializeBitset(base, words, _words, out);
    } else {
      block_io::MaterializeBitset(base, _bitset, _words, out);
    }
  }

  IRS_FORCE_INLINE doc_id_t Find(const doc_id_t* docs, doc_id_t base,
                                 doc_id_t target) noexcept {
    if (_kind == Kind::DocsBlock) [[likely]] {
      const auto* const it = BranchlessLowerBound<kBlock>(docs, target);
      const auto doc = *it;
      _index = static_cast<uint32_t>(it - docs);
      return doc;
    }
    if (_kind == Kind::DocsTail) {
      const auto* const it = ScanNotBelow(docs + _at, target);
      const auto doc = *it;
      _at = _index = static_cast<uint32_t>(it - docs);
      return doc;
    }
    return FindMasked(base, target);
  }

  IRS_FORCE_INLINE bool Test(const doc_id_t* docs, doc_id_t base,
                             doc_id_t target, doc_id_t& next) noexcept {
    if (block_io::IsDocs(_kind)) [[likely]] {
      next = Find(docs, base, target);
      return next == target;
    }
    const auto lowest = base + 1;
    if (_kind == Kind::Run) {
      next = std::max(target, lowest);
      _index = kBlock - _len + static_cast<uint32_t>(next - lowest);
      return next == target;
    }
    const auto bit = static_cast<uint32_t>(std::max(target, lowest) -
                                           block_codec::BitsetBase(base));
    SDB_ASSERT(bit / kBits < _words);
    const uint64_t word = _bitset[bit / kBits];
    const auto shift = bit % kBits;
    _index =
      _ranks[bit / kBits] +
      static_cast<uint32_t>(std::popcount(word & ((uint64_t{1} << shift) - 1)));
    next = target;
    return ((word >> shift) & uint64_t{target >= lowest}) != 0;
  }

  template<uint32_t N, typename Mask>
  IRS_FORCE_INLINE doc_id_t Match(const doc_id_t* docs, doc_id_t base,
                                  const doc_id_t* targets, uint32_t first,
                                  uint32_t end, Mask& hits,
                                  uint32_t* index) noexcept {
    if (!block_io::IsDocs(_kind)) {
      MatchMasked(base, targets, first, end, hits, index);
      return FindMasked(base, targets[end - 1]);
    }
    const auto from = LowerBound(docs, _at, targets[first]);
    const auto to = LowerBound(docs, from, targets[end - 1] + 1);
    if (to - from < end - first) {
      for (auto at = from; at != to; ++at) {
        const auto doc = docs[at];
        const auto i = CountLess<N>(targets, doc);
        hits |= static_cast<Mask>(targets[i] == doc) << i;
        index[i] = at;
      }
    } else {
      for (auto i = first, at = from; i != end; ++i) {
        at = LowerBound(docs, at, targets[i]);
        hits |= static_cast<Mask>(docs[at] == targets[i]) << i;
        index[i] = at;
      }
    }
    _at = _index = std::min(to, kBlock - 1);
    return docs[_at];
  }

 private:
  static constexpr auto kBits = BitsRequired<uint64_t>();

  template<typename Mask>
  IRS_FORCE_INLINE void MatchMasked(doc_id_t base, const doc_id_t* targets,
                                    uint32_t first, uint32_t end, Mask& hits,
                                    uint32_t* index) const noexcept {
    SDB_ASSERT(first < end);
    const auto lowest = base + 1;
    if (_kind == Kind::Run) {
      const auto rank = kBlock - _len;
      for (auto i = first; i != end; ++i) {
        const auto offset = std::max(targets[i], lowest) - lowest;
        hits |= static_cast<Mask>(targets[i] >= lowest) << i;
        index[i] = rank + static_cast<uint32_t>(offset);
      }
      return;
    }
    SDB_ASSERT(_kind == Kind::Bitset);
    const auto origin = block_codec::BitsetBase(base);
    for (auto i = first; i != end; ++i) {
      const auto bit =
        static_cast<uint32_t>(std::max(targets[i], lowest) - origin);
      SDB_ASSERT(bit / kBits < _words);
      const uint64_t word = _bitset[bit / kBits];
      const auto shift = bit % kBits;
      const auto member = (word >> shift) & uint64_t{targets[i] >= lowest};
      hits |= static_cast<Mask>(member & 1) << i;
      index[i] = _ranks[bit / kBits] + static_cast<uint32_t>(std::popcount(
                                         word & ((uint64_t{1} << shift) - 1)));
    }
  }

  IRS_FORCE_INLINE uint32_t LowerBound(const doc_id_t* docs, uint32_t from,
                                       doc_id_t target) const noexcept {
    return static_cast<uint32_t>(LeafLowerBound<kBlock>(docs + kBlock - _len,
                                                        docs + kBlock,
                                                        docs + from, target) -
                                 docs);
  }

  IRS_NO_INLINE doc_id_t FindMasked(doc_id_t base, doc_id_t target) noexcept {
    const auto first = base + 1;
    if (_kind == Kind::Run) {
      const auto bit = std::max(target, first) - first;
      _index = kBlock - _len + bit;
      return first + bit;
    }
    const auto origin = block_codec::BitsetBase(base);
    const auto bit = static_cast<uint32_t>(std::max(target, first) - origin);
    auto w = bit / kBits;
    const uint64_t word = _bitset[w];
    const auto shift = bit % kBits;
    _index = _ranks[w] + static_cast<uint32_t>(
                           std::popcount(word & ((uint64_t{1} << shift) - 1)));
    if (const auto rest = word >> shift; rest != 0) [[likely]] {
      return origin + bit + static_cast<uint32_t>(std::countr_zero(rest));
    }
    while (++w != _words) {
      if (const uint64_t next = _bitset[w]; next != 0) {
        return static_cast<doc_id_t>(origin + w * kBits +
                                     std::countr_zero(next));
      }
    }
    return doc_limits::kEOF;
  }

  const UnalignedWord* _bitset = nullptr;
  uint32_t _words = 0;
  uint32_t _len = 0;
  uint32_t _at = kBlock;
  uint32_t _index = kBlock - 1;
  Kind _kind = Kind::DocsTail;
  uint8_t _ranks[block_codec::kMaxBitsetWords];
};

}  // namespace irs::detail
