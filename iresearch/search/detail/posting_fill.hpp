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

#include <roaring/bitset_util.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <span>

#include "iresearch/formats/posting/common.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/detail/posting_leaf.hpp"
#include "iresearch/search/detail/window.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::detail {

template<typename InputType>
class PostingFill : public PostingLeaf<InputType, kFillShape> {
  using Base = PostingLeaf<InputType, kFillShape>;
  using Kind = block_io::FillLeaf::Kind;

  using Base::_cursor;
  using Base::_docs;
  using Base::_last;
  using Base::_left_in_list;
  using Base::_walk;
  using Base::HintRuns;
  using Base::InMemory;
  using Base::kBits;
  using Base::kBlock;
  using Base::ReadLeafFill;
  using Base::SeekToLeaf;

 public:
  PostingFill() = default;

  PostingFill(const PostingMeta& meta, const duckdb::InputFile* doc_in,
              IndexFeatures layout, bool has_score_bounds, bool has_freq,
              bool batches = true)
    : _batches{batches} {
    Prepare(meta, doc_in, layout, has_score_bounds, has_freq);
  }

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               IndexFeatures layout, bool has_score_bounds, bool has_freq) {
    this->SetFreqLen(has_freq);
    if (!this->OpenList(meta, doc_in, layout, has_score_bounds)) {
      _cursor.base = this->SetSingle(meta) - 1;
      _at = kBlock - 1;
      _len = 1;
    }
  }

  doc_id_t FillOr(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask) {
    return Walk(
      min, max,
      [&](size_t offset)
        IRS_FORCE_INLINE { SetBit(mask[offset / kBits], offset % kBits); },
      [&](uint32_t lo, uint32_t hi)
        IRS_FORCE_INLINE { roaring::internal::bitset_set_range(mask, lo, hi); },
      [&] {
        if (Inside(min, max)) {
          OrBlock(mask, _cursor.base + 1 - min, _bitset, _words);
          return;
        }
        Bits(min, max, [&](uint32_t w, uint64_t bits) IRS_FORCE_INLINE {
          mask[w] |= bits;
        });
      });
  }

  uint64_t CountIn(doc_id_t min, doc_id_t max,
                   const uint64_t* IRS_RESTRICT live, doc_id_t origin) {
    const uint64_t from = min - origin;
    uint64_t total = 0;
    Walk(
      min, max,
      [&](size_t offset) IRS_FORCE_INLINE {
        const auto bit = from + offset;
        total +=
          static_cast<uint64_t>(CheckBit(live[bit / kBits], bit % kBits));
      },
      [&](uint32_t lo, uint32_t hi) IRS_FORCE_INLINE {
        total += CountBitRange(live, from + lo, from + hi);
      },
      [&] {
        if (Inside(min, max)) {
          total += CountBlock(live, _cursor.base + 1 - origin, _bitset, _words);
          return;
        }
        const auto* const head = live + from / kBits;
        const auto shift = static_cast<uint32_t>(from % kBits);
        Bits(min, max, [&](uint32_t w, uint64_t bits) IRS_FORCE_INLINE {
          auto word = head[w] >> shift;
          if (shift != 0 && (bits >> (kBits - shift)) != 0) {
            word |= head[w + 1] << (kBits - shift);
          }
          total += static_cast<uint64_t>(std::popcount(word & bits));
        });
      });
    return total;
  }

  doc_id_t FillAndNot(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask) {
    return Walk(
      min, max,
      [&](size_t offset)
        IRS_FORCE_INLINE { UnsetBit(mask[offset / kBits], offset % kBits); },
      [&](uint32_t lo, uint32_t hi) IRS_FORCE_INLINE {
        roaring::internal::bitset_reset_range(mask, lo, hi);
      },
      [&] {
        if (Inside(min, max)) {
          ClearBlock(mask, _cursor.base + 1 - min, _bitset, _words);
          return;
        }
        Bits(min, max, [&](uint32_t w, uint64_t bits) IRS_FORCE_INLINE {
          mask[w] &= ~bits;
        });
      });
  }

  template<ScoreMergeType M>
  doc_id_t FillMerge(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
                     score_t* IRS_RESTRICT scores, score_t constant) {
    return FillScored(min, max, mask, [=](size_t offset) IRS_FORCE_INLINE {
      Merge<M>(scores[offset], constant);
    });
  }

  uint32_t Keep(const doc_id_t* in, uint32_t n, doc_id_t* out) {
    return Sift<true>(in, n, out);
  }

  uint32_t Drop(const doc_id_t* in, uint32_t n, doc_id_t* out) {
    return Sift<false>(in, n, out);
  }

  IRS_FORCE_INLINE doc_id_t Seek(doc_id_t target) {
    if (!Reach(target, target)) [[unlikely]] {
      return doc_limits::eof();
    }
    if (block_io::IsDocs(_kind)) [[likely]] {
      _at = SeekIn(_at, target);
      return _docs[_at];
    }
    if (_kind == Kind::Run) {
      return std::max<doc_id_t>(target, _cursor.base + 1);
    }
    return NextBit(target);
  }

  IRS_FORCE_INLINE bool FillCostAbove(uint64_t cost, doc_id_t min,
                                      doc_id_t max) {
    if (!Reach(min, min)) {
      return false;
    }
    if (block_io::IsDocs(_kind)) {
      return (cost + 1) * (_last - _cursor.base) <=
             uint64_t{_len} * (max - min);
    }
    return cost < (max - min + kBits - 1) / kBits;
  }

  IRS_FORCE_INLINE bool Batches() const noexcept {
    return _batches && block_io::IsDocs(_kind) &&
           (_len < kSparseWindow ||
            uint64_t{_len} * kBatchInverse < _last - _cursor.base);
  }

  IRS_FORCE_INLINE std::span<const doc_id_t> Rest(doc_id_t end) const noexcept {
    SDB_ASSERT(block_io::IsDocs(_kind));
    SDB_ASSERT(_at < kBlock);
    const auto stop = _last < end ? kBlock : SeekIn(_at, end);
    return {_docs.data() + _at, _docs.data() + stop};
  }

 private:
  IRS_FORCE_INLINE bool Reach(doc_id_t target, doc_id_t end) {
    if (target <= _last) [[likely]] {
      return true;
    }
    return SeekToLeaf(target, [this, end](doc_id_t prev) IRS_FORCE_INLINE {
      if (prev != _last) [[unlikely]] {
        HintUntil(end);
      }
      Load(prev);
    });
  }

  IRS_NO_INLINE void HintUntil(doc_id_t end) {
    SDB_ASSERT(_left_in_list != 0 && _walk.Armed() && !_walk.Pending());
    const auto& index = _walk.Index();
    const auto n = index.Size();
    const auto first = _walk.NextBlock(_left_in_list);
    if (InMemory(first)) {
      return;
    }
    const BlockRun run{.first = first,
                       .last = std::min(index.Find(first, end), n - 1)};
    HintRuns({&run, 1});
  }

  IRS_FORCE_INLINE void Load(doc_id_t prev) {
    const auto read = ReadLeafFill(prev);
    _kind = read.leaf.kind;
    _bitset = read.bitset;
    _words = read.leaf.words;
    _len = read.len;
    _at = kBlock - read.len;
  }

  IRS_FORCE_INLINE uint32_t SeekIn(uint32_t at,
                                   doc_id_t target) const noexcept {
    SDB_ASSERT(at < kBlock);
    SDB_ASSERT(_docs[kBlock - 1] >= target);
    if (_kind == Kind::DocsBlock) [[likely]] {
      return static_cast<uint32_t>(
        BranchlessLowerBound<kBlock>(_docs.data(), target) - _docs.data());
    }
    return ScanIn(at, target);
  }

  IRS_FORCE_INLINE uint32_t ScanIn(uint32_t at,
                                   doc_id_t target) const noexcept {
    SDB_ASSERT(at < kBlock);
    SDB_ASSERT(_docs[kBlock - 1] >= target);
#ifdef __AVX2__
    for (;; at += 8) {
      if (const auto found = NotBelowLanes(_docs.data() + at, target);
          found != 0) {
        return at + static_cast<uint32_t>(std::countr_zero(found));
      }
    }
#else
    return static_cast<uint32_t>(ScanNotBelow(_docs.data() + at, target) -
                                 _docs.data());
#endif
  }

  IRS_FORCE_INLINE bool HasBit(doc_id_t doc) const noexcept {
    const uint32_t bit = doc - _cursor.base - 1;
    const uint64_t word = _bitset[std::min(bit / kBits, _words - 1)];
    return (bit < _words * kBits) & (((word >> (bit % kBits)) & 1) != 0);
  }

  doc_id_t NextBit(doc_id_t target) const noexcept {
    const auto base = _cursor.base;
    const uint32_t bit = target > base ? target - base - 1 : 0;
    return base + 1 + static_cast<doc_id_t>(NextSetBit(_bitset, bit, _words));
  }

  template<typename Mark, typename OnRun, typename OnBits>
  IRS_FORCE_INLINE doc_id_t Walk(doc_id_t min, doc_id_t max, Mark&& mark,
                                 OnRun&& on_run, OnBits&& on_bits) {
    SDB_ASSERT(min < max);
    if (block_io::IsDocs(_kind) && max <= _last && _docs[_at] >= min) {
      _at = MarkUntil(_at, min, max, mark);
      return _docs[_at];
    }
    return WalkLeaves(min, max, mark, on_run, on_bits);
  }

  template<typename Mark, typename OnRun, typename OnBits>
  IRS_FORCE_INLINE doc_id_t WalkLeaves(doc_id_t min, doc_id_t max, Mark& mark,
                                       OnRun& on_run, OnBits& on_bits) {
    if (!Reach(min, max)) {
      return doc_limits::eof();
    }
    for (;;) {
      const auto base = _cursor.base;
      if (base + 1 >= max) {
        return Seek(max);
      }
      if (block_io::IsDocs(_kind)) {
        const auto first = _docs[_at] >= min ? _at : SeekIn(_at, min);
        if (_last >= max) {
          _at = MarkUntil(first, min, max, mark);
          return _docs[_at];
        }
        Scatter(_docs.data() + first, kBlock - first, min, mark);
        _at = kBlock;
      } else if (_kind == Kind::Bitset) {
        on_bits();
        if (_last >= max) {
          return max;
        }
      } else {
        const doc_id_t lo = std::max<doc_id_t>(min, base + 1);
        const auto hi =
          static_cast<doc_id_t>(std::min<uint64_t>(uint64_t{_last} + 1, max));
        on_run(lo - min, hi - min);
        if (_last >= max) {
          return max;
        }
      }
      if (_left_in_list == 0) {
        return doc_limits::eof();
      }
      Load(_last);
    }
  }

  template<typename Write>
  doc_id_t FillScored(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
                      Write&& write) {
    return Walk(
      min, max,
      [&](size_t offset) IRS_FORCE_INLINE {
        SetBit(mask[offset / kBits], offset % kBits);
        write(offset);
      },
      [&](uint32_t lo, uint32_t hi) IRS_FORCE_INLINE {
        roaring::internal::bitset_set_range(mask, lo, hi);
        for (auto offset = lo; offset != hi; ++offset) {
          write(offset);
        }
      },
      [&] {
        Bits(min, max, [&](uint32_t w, uint64_t bits) IRS_FORCE_INLINE {
          mask[w] |= bits;
          ForEachSetBit(bits, [&](uint32_t bit) IRS_FORCE_INLINE {
            write(size_t{w} * kBits + bit);
          });
        });
      });
  }

  template<typename Mark>
  IRS_FORCE_INLINE uint32_t MarkUntil(uint32_t at, doc_id_t min, doc_id_t max,
                                      Mark& mark) const noexcept {
    for (auto doc = _docs[at]; doc < max; doc = _docs[++at]) {
      mark(size_t{doc - min});
    }
    return at;
  }

  template<typename Mark>
  IRS_FORCE_INLINE static void Scatter(const doc_id_t* IRS_RESTRICT docs,
                                       uint32_t n, doc_id_t min,
                                       Mark& mark) noexcept {
    for (uint32_t i = 0; i != n; ++i) {
      mark(size_t{docs[i] - min});
    }
  }

  IRS_FORCE_INLINE bool Inside(doc_id_t min, doc_id_t max) const noexcept {
    return _cursor.base >= min &&
           uint64_t{_cursor.base} + 1 + uint64_t{_words} * kBits <= max;
  }

  IRS_FORCE_INLINE uint64_t LeafWord(int64_t i) const noexcept {
    const auto clamped =
      static_cast<uint32_t>(std::clamp<int64_t>(i, 0, _words - 1));
    const uint64_t word = _bitset[clamped];
    return i == clamped ? word : 0;
  }

  template<typename Visit>
  IRS_FORCE_INLINE void Bits(doc_id_t min, doc_id_t max,
                             Visit&& visit) const noexcept {
    const auto base = _cursor.base;
    const doc_id_t lo = std::max<doc_id_t>(min, base + 1) - min;
    const auto hi =
      static_cast<uint32_t>(std::min<uint64_t>(uint64_t{_last} + 1, max) - min);
    SDB_ASSERT(lo < hi);
    const auto first = lo / kBits;
    const auto last = (hi - 1) / kBits;
    const auto at = static_cast<int64_t>(uint64_t{first} * kBits) +
                    static_cast<int64_t>(min) - base - 1;
    const auto shift = static_cast<uint32_t>(at & (kBits - 1));
    auto i = at >> 6;
    const auto head = ~uint64_t{0} << (lo % kBits);
    const auto tail = ~uint64_t{0} >> (kBits - 1 - (hi - 1) % kBits);
    const auto clip = [&](uint32_t w, uint64_t bits) IRS_FORCE_INLINE {
      bits &= w == first ? head : ~uint64_t{0};
      bits &= w == last ? tail : ~uint64_t{0};
      return bits;
    };
    if (shift == 0) {
      for (auto w = first; w <= last; ++w, ++i) {
        visit(w, clip(w, LeafWord(i)));
      }
      return;
    }
    auto low = LeafWord(i);
    for (auto w = first; w <= last; ++w) {
      const auto high = LeafWord(++i);
      visit(w, clip(w, (low >> shift) | (high << (kBits - shift))));
      low = high;
    }
  }

  template<bool Keep>
  IRS_FORCE_INLINE uint32_t Sift(const doc_id_t* in, uint32_t n,
                                 doc_id_t* out) {
    uint32_t blocks[kBlock];
    const auto landings = n != 0 ? this->Landings(in, n, blocks) : 0;
    uint32_t landed = 0;
    uint32_t kept = 0;
    uint32_t i = 0;
    while (i != n) {
      if (in[i] > _last && landed != landings) {
        this->LandOn(blocks[landed++],
                     [this](doc_id_t prev) IRS_FORCE_INLINE { Load(prev); });
      } else if (!Reach(in[i], in[i])) [[unlikely]] {
        if constexpr (!Keep) {
          for (; i != n; ++i) {
            out[kept++] = in[i];
          }
        }
        return kept;
      }
      const auto last = _last;
      const auto sweep = [&](auto&& contains) IRS_FORCE_INLINE {
        do {
          const auto doc = in[i];
          out[kept] = doc;
          kept += static_cast<uint32_t>(contains(doc) == Keep);
        } while (++i != n && in[i] <= last);
      };
      if (_kind == Kind::DocsBlock) [[likely]] {
        auto at = _at;
        SDB_ASSERT(at < kBlock);
        auto group = at / kLowerBoundGroup;
        sweep([&](doc_id_t doc) IRS_FORCE_INLINE {
          if (_docs[(group + 1) * kLowerBoundGroup - 1] < doc) {
            group = LowerBoundGroup<kBlock>(_docs.data(), doc);
          }
          const auto base = static_cast<uint32_t>(group * kLowerBoundGroup);
          at = base + CountLess<kLowerBoundGroup>(_docs.data() + base, doc);
          return _docs[at] == doc;
        });
        _at = at;
      } else if (_kind == Kind::DocsTail) {
        auto at = _at;
        sweep([&](doc_id_t doc) IRS_FORCE_INLINE {
          at = ScanIn(at, doc);
          return _docs[at] == doc;
        });
        _at = at;
      } else if (_kind == Kind::Bitset) {
        sweep([&](doc_id_t doc) IRS_FORCE_INLINE { return HasBit(doc); });
      } else {
        const auto base = _cursor.base;
        sweep([&](doc_id_t doc) IRS_FORCE_INLINE { return doc > base; });
      }
    }
    return kept;
  }

  const UnalignedWord* _bitset = nullptr;
  uint32_t _words = 0;
  uint32_t _len = 0;
  uint32_t _at = kBlock;
  Kind _kind = Kind::DocsTail;
  bool _batches = true;
};

}  // namespace irs::detail
