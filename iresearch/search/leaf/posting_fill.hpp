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
#include "iresearch/search/bitset/window.hpp"
#include "iresearch/search/leaf/posting_leaf.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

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
               IndexFeatures layout, bool has_score_bounds, bool has_freq);

  doc_id_t FillOr(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask);

  uint64_t CountIn(doc_id_t min, doc_id_t max,
                   const uint64_t* IRS_RESTRICT live);

  doc_id_t FillAndNot(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask);

  template<ScoreMergeType M>
  doc_id_t FillMerge(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
                     score_t* IRS_RESTRICT scores, score_t constant);

  uint32_t Keep(const doc_id_t* in, uint32_t n, doc_id_t* out);

  uint32_t Drop(const doc_id_t* in, uint32_t n, doc_id_t* out);

  IRS_FORCE_INLINE doc_id_t Seek(doc_id_t target) {
    if (!Reach(target, target)) [[unlikely]] {
      return doc_limits::kEOF;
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
    const uint32_t width = max - min;
    if (block_io::IsDocs(_kind)) {
      const uint32_t span = this->LeafSpan();
      return (cost + 1) * span <= uint64_t{_len} * width;
    }
    return cost < (width + kBits - 1) / kBits;
  }

  IRS_FORCE_INLINE bool Batches() const noexcept {
    if (!_batches || !block_io::IsDocs(_kind)) {
      return false;
    }
    const uint32_t span = this->LeafSpan();
    return _len < kSparseWindow || uint64_t{_len} * kBatchInverse < span;
  }

  IRS_FORCE_INLINE std::span<const doc_id_t> Rest(doc_id_t end) const noexcept {
    SDB_ASSERT(block_io::IsDocs(_kind));
    SDB_ASSERT(_at < kBlock);
    const auto stop = _last < end ? kBlock : SeekIn(_at, end);
    return {_docs.data() + _at, _docs.data() + stop};
  }

 private:
  static constexpr uint32_t kScatterRun = 64;

  IRS_FORCE_INLINE bool Reach(doc_id_t target, doc_id_t end) {
    if (target <= _last) [[likely]] {
      return true;
    }
    return ReadTo(target, end);
  }

  bool ReadTo(doc_id_t target, doc_id_t end);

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
        return at + std::countr_zero(found);
      }
    }
#else
    return static_cast<uint32_t>(ScanNotBelow(_docs.data() + at, target) -
                                 _docs.data());
#endif
  }

  IRS_FORCE_INLINE doc_id_t Origin() const noexcept {
    return block_codec::BitsetBase(_cursor.base);
  }

  doc_id_t NextBit(doc_id_t target) const noexcept {
    const auto origin = Origin();
    const uint32_t bit = target > origin ? target - origin : 0;
    return origin + NextSetBit(_bitset, bit, _words);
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
      return doc_limits::kEOF;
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
        const auto lo = std::max(min, base + 1);
        const auto hi = std::min(_last + 1, max);
        on_run(lo - min, hi - min);
        if (_last >= max) {
          return max;
        }
      }
      if (_left_in_list == 0) {
        return doc_limits::kEOF;
      }
      Load(_last);
    }
  }

  template<typename Write>
  doc_id_t FillScored(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
                      Write&& write) {
    return Walk(
      min, max,
      [&](uint32_t offset) IRS_FORCE_INLINE {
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
    if (at + kScatterRun <= kBlock && _docs[at + kScatterRun - 1] < max) {
      return MarkRun(at, min, max, mark);
    }
    for (auto doc = _docs[at]; doc < max; doc = _docs[++at]) {
      mark(doc - min);
    }
    return at;
  }

  template<typename Mark>
  IRS_NO_INLINE uint32_t MarkRun(uint32_t at, doc_id_t min, doc_id_t max,
                                 Mark& mark) const noexcept {
    const auto end = SeekIn(at, max);
    SDB_ASSERT(at + kScatterRun <= end && _docs[end - 1] < max);
    Interleave(_docs.data() + at, end - at, min, mark);
    return end;
  }

  template<typename Mark>
  IRS_FORCE_INLINE static void Scatter(const doc_id_t* IRS_RESTRICT docs,
                                       uint32_t n, doc_id_t min,
                                       Mark& mark) noexcept {
    if (n >= kScatterRun) {
      Interleave(docs, n, min, mark);
      return;
    }
    for (uint32_t i = 0; i != n; ++i) {
      mark(docs[i] - min);
    }
  }

  template<typename Mark>
  IRS_NO_INLINE static void Interleave(const doc_id_t* IRS_RESTRICT docs,
                                       uint32_t n, doc_id_t min,
                                       Mark& mark) noexcept {
    constexpr uint32_t kStreams = 4;
    const auto stride = n / kStreams;
    for (uint32_t i = 0; i != stride; ++i) {
      for (uint32_t s = 0; s != kStreams; ++s) {
        mark(docs[s * stride + i] - min);
      }
    }
    for (auto i = kStreams * stride; i != n; ++i) {
      mark(docs[i] - min);
    }
  }

  IRS_FORCE_INLINE bool Inside(doc_id_t min, doc_id_t max) const noexcept {
    const auto origin = Origin();
    const doc_id_t end = origin + _words * kBits;
    return origin >= min && end <= max;
  }

  IRS_FORCE_INLINE uint64_t LeafWord(uint32_t i) const noexcept {
    const auto clamped = std::min(i, _words - 1);
    const uint64_t word = _bitset[clamped];
    return i == clamped ? word : 0;
  }

  template<typename Visit>
  IRS_FORCE_INLINE void Bits(doc_id_t min, doc_id_t max,
                             Visit&& visit) const noexcept {
    const auto base = _cursor.base;
    const uint32_t lo = std::max(min, base + 1) - min;
    const uint32_t hi = std::min(_last + 1, max) - min;
    SDB_ASSERT(lo < hi);
    const auto first = lo / kBits;
    const auto last = (hi - 1) / kBits;
    const int32_t at = first * kBits + min - Origin();
    const uint32_t shift = at & (kBits - 1);
    uint32_t i = at >> 6;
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
          kept += contains(doc) == Keep;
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
          const uint32_t base = group * kLowerBoundGroup;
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
        if (const auto base = _cursor.base; in[i] <= base) [[unlikely]] {
          do {
            out[kept] = in[i];
            kept += !Keep;
          } while (++i != n && in[i] <= base);
          continue;
        }
        const auto origin = Origin();
        const auto* const bitset = _bitset;
        SDB_ASSERT(static_cast<uint32_t>(last - origin) < _words * kBits);
        sweep([&](doc_id_t doc) IRS_FORCE_INLINE {
          const uint32_t bit = doc - origin;
          return ((bitset[bit / kBits] >> (bit % kBits)) & 1) != 0;
        });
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

template<typename InputType>
void PostingFill<InputType>::Prepare(const PostingMeta& meta,
                                     const duckdb::InputFile* doc_in,
                                     IndexFeatures layout,
                                     bool has_score_bounds, bool has_freq) {
  this->SetFreqLen(has_freq);
  if (!this->OpenList(meta, doc_in, layout, has_score_bounds)) {
    this->SetInline(meta);
    _len = meta.docs_count;
    _at = kBlock - _len;
    _kind = InlineKindOf(meta);
  }
}

template<typename InputType>
doc_id_t PostingFill<InputType>::FillOr(doc_id_t min, doc_id_t max,
                                        uint64_t* IRS_RESTRICT mask) {
  return Walk(
    min, max,
    [&](uint32_t offset)
      IRS_FORCE_INLINE { SetBit(mask[offset / kBits], offset % kBits); },
    [&](uint32_t lo, uint32_t hi)
      IRS_FORCE_INLINE { roaring::internal::bitset_set_range(mask, lo, hi); },
    [&] {
      if (Inside(min, max)) {
        OrBlock(mask, Origin() - min, _bitset, _words);
        return;
      }
      Bits(min, max, [&](uint32_t w, uint64_t bits) IRS_FORCE_INLINE {
        mask[w] |= bits;
      });
    });
}

template<typename InputType>
uint64_t PostingFill<InputType>::CountIn(doc_id_t min, doc_id_t max,
                                         const uint64_t* IRS_RESTRICT live) {
  const uint32_t from = min;
  uint64_t total = 0;
  Walk(
    min, max,
    [&](uint32_t offset) IRS_FORCE_INLINE {
      const auto bit = from + offset;
      total += CheckBit(live[bit / kBits], bit % kBits);
    },
    [&](uint32_t lo, uint32_t hi)
      IRS_FORCE_INLINE { total += CountBitRange(live, from + lo, from + hi); },
    [&] {
      if (Inside(min, max)) {
        total += CountBlock(live, Origin(), _bitset, _words);
        return;
      }
      const auto* const head = live + from / kBits;
      const auto shift = from % kBits;
      Bits(min, max, [&](uint32_t w, uint64_t bits) IRS_FORCE_INLINE {
        auto word = head[w] >> shift;
        if (shift != 0 && (bits >> (kBits - shift)) != 0) {
          word |= head[w + 1] << (kBits - shift);
        }
        total += std::popcount(word & bits);
      });
    });
  return total;
}

template<typename InputType>
doc_id_t PostingFill<InputType>::FillAndNot(doc_id_t min, doc_id_t max,
                                            uint64_t* IRS_RESTRICT mask) {
  return Walk(
    min, max,
    [&](uint32_t offset)
      IRS_FORCE_INLINE { UnsetBit(mask[offset / kBits], offset % kBits); },
    [&](uint32_t lo, uint32_t hi)
      IRS_FORCE_INLINE { roaring::internal::bitset_reset_range(mask, lo, hi); },
    [&] {
      if (Inside(min, max)) {
        ClearBlock(mask, Origin() - min, _bitset, _words);
        return;
      }
      Bits(min, max, [&](uint32_t w, uint64_t bits) IRS_FORCE_INLINE {
        mask[w] &= ~bits;
      });
    });
}

template<typename InputType>
template<ScoreMergeType M>
doc_id_t PostingFill<InputType>::FillMerge(doc_id_t min, doc_id_t max,
                                           uint64_t* IRS_RESTRICT mask,
                                           score_t* IRS_RESTRICT scores,
                                           score_t constant) {
  return FillScored(min, max, mask, [=](size_t offset) IRS_FORCE_INLINE {
    Merge<M>(scores[offset], constant);
  });
}

template<typename InputType>
uint32_t PostingFill<InputType>::Keep(const doc_id_t* in, uint32_t n,
                                      doc_id_t* out) {
  return Sift<true>(in, n, out);
}

template<typename InputType>
uint32_t PostingFill<InputType>::Drop(const doc_id_t* in, uint32_t n,
                                      doc_id_t* out) {
  return Sift<false>(in, n, out);
}

template<typename InputType>
bool PostingFill<InputType>::ReadTo(doc_id_t target, doc_id_t end) {
  return SeekToLeaf(target, [this, end](doc_id_t prev) IRS_FORCE_INLINE {
    if (prev != _last) [[unlikely]] {
      HintUntil(end);
    }
    Load(prev);
  });
}

extern template class PostingFill<duckdb::MemoryReader>;
extern template class PostingFill<duckdb::InputFileReader>;
extern template doc_id_t
PostingFill<duckdb::MemoryReader>::FillMerge<ScoreMergeType::Sum>(
  doc_id_t, doc_id_t, uint64_t* IRS_RESTRICT, score_t* IRS_RESTRICT, score_t);
extern template doc_id_t
PostingFill<duckdb::MemoryReader>::FillMerge<ScoreMergeType::Max>(
  doc_id_t, doc_id_t, uint64_t* IRS_RESTRICT, score_t* IRS_RESTRICT, score_t);
extern template doc_id_t
PostingFill<duckdb::InputFileReader>::FillMerge<ScoreMergeType::Sum>(
  doc_id_t, doc_id_t, uint64_t* IRS_RESTRICT, score_t* IRS_RESTRICT, score_t);
extern template doc_id_t
PostingFill<duckdb::InputFileReader>::FillMerge<ScoreMergeType::Max>(
  doc_id_t, doc_id_t, uint64_t* IRS_RESTRICT, score_t* IRS_RESTRICT, score_t);

}  // namespace irs::detail
