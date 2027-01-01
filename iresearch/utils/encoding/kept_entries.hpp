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
#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs::encoding {

class KeptEntries {
 public:
  bool Known() const noexcept { return !_kept.empty(); }

  void Set(std::vector<uint64_t> kept_entries, size_t size) {
    _kept = std::move(kept_entries);
    _size = size;
    _kept[size / 64] &= (uint64_t{1} << size % 64) - 1;
    if (_kept.size() < kSmallWords) {
      _kept.resize(kSmallWords);
    }
    size_t kept = 0;
    _first = size;
    size_t end = 0;
    for (size_t word = 0; word != _kept.size(); ++word) {
      if (const uint64_t bits = _kept[word]; bits != 0) {
        kept += static_cast<size_t>(std::popcount(bits));
        _first = std::min(_first, word * 64 + std::countr_zero(bits));
        end = word * 64 + 64 - std::countl_zero(bits);
      }
    }
    _count = kept;
    _range = kept == 0 || end - _first == kept;
  }

  template<typename C>
  void Mask(const C* codes, size_t count, uint64_t* mask) const noexcept {
    if (_count == 0) {
      std::fill_n(mask, (count + 63) / 64, uint64_t{0});
      return;
    }
    if (_range) {
      const auto first = static_cast<C>(_first);
      const auto last = static_cast<C>(_count - 1);
      EachWord(codes, count, mask, [&](const C* some) IRS_FORCE_INLINE {
        using Codes = simd::Vec<C, 64>;
        return simd::MoveMask(
          static_cast<Codes>(simd::Load<Codes>(some) - first) <= last);
      });
      return;
    }
    const auto* const kept = _kept.data();
    if (_size <= 128) {
      MaskByBytes<false>(codes, count, mask);
      return;
    }
    if (_size <= 256) {
      MaskByBytes<true>(codes, count, mask);
      return;
    }
    EachWord(codes, count, mask, [&](const C* some) IRS_FORCE_INLINE {
      alignas(64) uint8_t verdicts[64];
#pragma clang loop vectorize(disable) unroll(full)
      for (size_t i = 0; i != 64; ++i) {
        const size_t code = some[i];
        verdicts[i] = static_cast<uint8_t>(kept[code / 64] >> code % 64);
      }
      return simd::MoveMask((simd::Load<simd::U8x64>(verdicts) & uint8_t{1}) !=
                            uint8_t{0});
    });
  }

  void SetRange(size_t first, size_t count, size_t size) {
    _kept.assign(1, 0);
    _size = size;
    _first = first;
    _count = count;
    _range = true;
  }

  bool Keeps(size_t entry) const noexcept {
    return _range ? entry - _first < _count
                  : (_kept[entry / 64] >> entry % 64 & 1) != 0;
  }

  bool KeepsNoneOf(size_t least, size_t most) const noexcept {
    return _range && (most < _first || least >= _first + _count);
  }

  bool KeepsEveryOf(size_t least, size_t most) const noexcept {
    return _range && least >= _first && most < _first + _count;
  }

  bool None() const noexcept { return _count == 0; }

  bool Every() const noexcept { return _count == _size; }

 private:
  static constexpr size_t kSmallWords = 4;

  template<bool kWide, typename C>
  void MaskByBytes(const C* codes, size_t count,
                   uint64_t* mask) const noexcept {
    const auto low = simd::Load<simd::U8x16>(_kept.data());
    const auto high = simd::Load<simd::U8x16>(_kept.data() + 2);
    constexpr simd::U8x16 kBits = {1, 2, 4, 8, 16, 32, 64, 128,
                                   1, 2, 4, 8, 16, 32, 64, 128};
    EachWord(codes, count, mask, [&](const C* some) IRS_FORCE_INLINE {
      const auto halves = simd::Halves(__builtin_convertvector(
        simd::Load<simd::Vec<C, 64>>(some), simd::U8x64));
      const auto verdicts = [&](simd::U8x32 half) IRS_FORCE_INLINE {
        const simd::U8x32 bit = simd::Lookup16(kBits, half & uint8_t{7});
        if constexpr (kWide) {
          const simd::U8x32 place = half >> 3 & uint8_t{15};
          return static_cast<simd::U8x32>(half < uint8_t{128}
                                            ? simd::Lookup16(low, place)
                                            : simd::Lookup16(high, place)) &
                 bit;
        } else {
          return simd::Lookup16(low, half >> 3) & bit;
        }
      };
      return simd::MoveMask(
        simd::Join(verdicts(halves[0]), verdicts(halves[1])) != uint8_t{0});
    });
  }

  template<typename C, typename Keeps>
  IRS_FORCE_INLINE static void EachWord(const C* codes, size_t count,
                                        uint64_t* mask,
                                        Keeps&& keeps) noexcept {
    size_t first = 0;
    for (; first + 64 <= count; first += 64) {
      mask[first / 64] = keeps(codes + first);
    }
    if (const size_t left = count - first; left != 0) {
      alignas(64) C some[64]{};
      std::copy_n(codes + first, left, some);
      mask[first / 64] = keeps(some) & ((uint64_t{1} << left) - 1);
    }
  }

  std::vector<uint64_t> _kept;
  size_t _size = 0;
  size_t _first = 0;
  size_t _count = 0;
  bool _range = false;
};

}  // namespace irs::encoding
