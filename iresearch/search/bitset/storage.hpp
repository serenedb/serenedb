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
#include <cstdlib>
#include <span>
#include <utility>

#include "iresearch/search/bitset/window.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/memory.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/sync/lazy.hpp"

namespace irs::detail {

class BitsetStorage {
 public:
  static constexpr auto kBits = BitsRequired<uint64_t>();
  static constexpr auto kWordShift = std::countr_zero(kBits);

  static constexpr doc_id_t WindowMin(doc_id_t doc) noexcept {
    static_assert(std::has_single_bit(static_cast<uint32_t>(kWindowDocs)));
    return doc & ~(kWindowDocs - 1);
  }

  BitsetStorage() = default;

  explicit BitsetStorage(doc_id_t docs_count)
    : _end{docs_count},
      _words{static_cast<uint32_t>((docs_count + (kBits - 1)) / kBits)},
      _alloc{_words + kWindowDocs / kBits + 1},
      _bits(_alloc + 1, 0) {}

  BitsetStorage(doc_id_t docs_count, memory::AllocateOnlyTag)
    : _end{docs_count},
      _words{static_cast<uint32_t>((docs_count + (kBits - 1)) / kBits)},
      _alloc{_words + kWindowDocs / kBits + 1},
      _bits(_alloc + 1) {
    _bits[0] = 0;
  }

  uint64_t* Words() noexcept { return _bits.data() + 1; }
  const uint64_t* Words() const noexcept { return _bits.data() + 1; }

  uint32_t WordCount() const noexcept { return _words; }
  uint32_t Alloc() const noexcept { return _alloc; }

  doc_id_t End() const noexcept { return _end; }

  struct Windows {
    uint32_t used = 0;
    uint32_t count = 0;
    TrackedArray<uint64_t> filled;
  };

  const Windows* FilledWindows() const {
    return _windows ? &_windows->Get([&] { return FindFilledWindows(); })
                    : nullptr;
  }

  static std::shared_ptr<const BitsetStorage> Share(BitsetStorage&& set,
                                                    bool finds_windows) {
    if (finds_windows) {
      set._windows = std::make_unique<Lazy<Windows>>();
    }
    return std::make_shared<const BitsetStorage>(std::move(set));
  }

  void Trim() noexcept {
    auto* const words = Words();
    if (const auto tail = _end % kBits; tail != 0) {
      words[_end / kBits] &= ~uint64_t{0} >> (kBits - tail);
    }
    std::fill(words + _words, words + _alloc, uint64_t{0});
  }

 private:
  Windows FindFilledWindows() const {
    const auto* const words = Words();
    auto used = _words;
    while (used != 0 && words[used - 1] == 0) {
      --used;
    }
    Windows found{
      .used = used,
      .count = static_cast<uint32_t>(used / kWindowWords / kBits + 1)};
    found.filled = MakeTrackedArray<uint64_t>(found.count);
    for (uint32_t w = 0, i = 0; w < used; w += kWindowWords, ++i) {
      uint64_t any = 0;
      for (const auto word :
           std::span{words + w, std::min<uint32_t>(kWindowWords, used - w)}) {
        any |= word;
      }
      if (any != 0) {
        SetBit(found.filled[i / kBits], i % kBits);
      }
    }
    return found;
  }

  doc_id_t _end = 0;
  uint32_t _words = 0;
  uint32_t _alloc = 0;
  ScratchVector<uint64_t> _bits;
  std::unique_ptr<Lazy<Windows>> _windows;
};

inline doc_id_t NextBit(const BitsetStorage& set, doc_id_t from) noexcept {
  constexpr auto kBits = BitsetStorage::kBits;
  SDB_ASSERT(doc_limits::valid(from));
  if (from >= set.End()) {
    return doc_limits::kEOF;
  }
  const auto count = set.WordCount();
  const auto at = NextSetBit(set.Words(), from, count);
  if (at == count * kBits) {
    return doc_limits::kEOF;
  }
  return at;
}

template<typename Apply>
IRS_FORCE_INLINE void ApplyWindow(const BitsetStorage& set, doc_id_t min,
                                  doc_id_t max, uint64_t* IRS_RESTRICT mask,
                                  Apply&& apply) noexcept {
  constexpr auto kBits = BitsetStorage::kBits;
  SDB_ASSERT(min < max);
  const auto stop = std::min(max, set.End());
  if (min >= stop) {
    return;
  }
  const auto* const bits = set.Words();
  const auto at = [&](size_t offset) IRS_FORCE_INLINE {
    const auto word = offset / kBits;
    const auto shift = offset % kBits;
    const auto value = bits[word] >> shift;
    if (shift == 0) {
      return value;
    }
    return value | (bits[word + 1] << (kBits - shift));
  };
  const uint32_t len = stop - min;
  const uint32_t full = len / kBits;
  const uint32_t base = min;
  for (uint32_t w = 0; w != full; ++w) {
    apply(mask[w], at(base + size_t{w} * kBits));
  }
  if (const auto rest = len % kBits; rest != 0) {
    apply(mask[full],
          at(base + size_t{full} * kBits) & (~uint64_t{0} >> (kBits - rest)));
  }
}

inline void OrWindow(const BitsetStorage& set, doc_id_t min, doc_id_t max,
                     uint64_t* IRS_RESTRICT mask) noexcept {
  ApplyWindow(set, min, max, mask,
              [](uint64_t& word, uint64_t bits)
                IRS_FORCE_INLINE { word |= bits; });
}

inline void AndNotWindow(const BitsetStorage& set, doc_id_t min, doc_id_t max,
                         uint64_t* IRS_RESTRICT mask) noexcept {
  ApplyWindow(set, min, max, mask,
              [](uint64_t& word, uint64_t bits)
                IRS_FORCE_INLINE { word &= ~bits; });
}

inline IRS_FORCE_INLINE void RetainBlock(uint64_t* IRS_RESTRICT dst,
                                         uint64_t begin, uint64_t first,
                                         const UnalignedWord* IRS_RESTRICT src,
                                         uint32_t words,
                                         uint64_t last) noexcept {
  constexpr auto kBits = BitsetStorage::kBits;
  SDB_ASSERT(words != 0);
  SDB_ASSERT(begin % kBits == 0);
  SDB_ASSERT(begin <= first && first - begin < kBits);
  SDB_ASSERT(last >= first);
  auto* const base = dst + (begin >> BitsetStorage::kWordShift);
  const uint32_t stop = (last - begin) >> BitsetStorage::kWordShift;
  const auto top = last & (kBits - 1);
  const uint64_t above =
    top == kBits - 1 ? uint64_t{0} : (~uint64_t{0} << (top + 1));
  uint64_t keep = (uint64_t{1} << (first - begin)) - 1;
  for (uint32_t i = 0; i <= stop; ++i) {
    uint64_t mask = i < words ? src[i] : uint64_t{0};
    mask |= keep;
    keep = 0;
    if (i == stop) {
      mask |= above;
    }
    base[i] &= mask;
  }
}

}  // namespace irs::detail
