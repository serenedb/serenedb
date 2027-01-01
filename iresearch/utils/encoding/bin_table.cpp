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

#include "iresearch/utils/encoding/bin_table.hpp"

#include <algorithm>
#include <array>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/encoding/lane_bits.hpp"
#include "iresearch/utils/encoding/packed_block.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::encoding {
namespace {

using simd::U32x8;
using simd::U8x16;

inline constexpr size_t kMostRows = bitpack::kBlockValues;

template<typename U>
class PlainLows {
 public:
  static constexpr size_t kSize = std::min<size_t>(32 / sizeof(U), 16);
  using V = simd::Vec<U, kSize>;

  explicit PlainLows(const U* lows) noexcept : _lows{lows} {
    if constexpr (sizeof(U) <= sizeof(uint16_t)) {
      for (size_t part = 0; part != sizeof(U); ++part) {
        for (size_t bin = 0; bin != kMostBins; ++bin) {
          _bytes[part][bin] = static_cast<uint8_t>(lows[bin] >> 8 * part);
        }
      }
    }
  }

  IRS_FORCE_INLINE V At(const uint8_t* ids) const noexcept {
    if constexpr (sizeof(U) == sizeof(uint8_t)) {
      return simd::Lookup16(_bytes[0], simd::Load<U8x16>(ids));
    } else if constexpr (sizeof(U) == sizeof(uint16_t)) {
      const auto id = simd::Load<U8x16>(ids);
      return __builtin_convertvector(simd::Lookup16(_bytes[0], id), V) |
             __builtin_convertvector(simd::Lookup16(_bytes[1], id), V) << 8;
    } else if constexpr (sizeof(U) == sizeof(uint32_t)) {
      const auto id =
        __builtin_convertvector(simd::Load<simd::U8x8>(ids), U32x8);
      const auto near = simd::Permute(simd::Load<U32x8>(_lows), id & 7);
      const auto far = simd::Permute(simd::Load<U32x8>(_lows + 8), id & 7);
      return id > 7 ? far : near;
    } else {
      return V{_lows[ids[0]], _lows[ids[1]], _lows[ids[2]], _lows[ids[3]]};
    }
  }

 private:
  const U* _lows;
  std::array<U8x16, 2> _bytes;
};

template<bool kAdd, typename U, typename In, typename Out>
void MoveByLowsPlain(const U* table, const uint8_t* ids, const In* in,
                     size_t count, Out* out) noexcept {
  using Lows = PlainLows<U>;
  using V = typename Lows::V;
  using To = simd::Vec<Out, Lows::kSize>;
  const Lows lows{table};
  for (size_t i = 0; i < count; i += Lows::kSize) {
    const auto from = __builtin_convertvector(
      (simd::Load<simd::Vec<In, Lows::kSize>>(in + i)), V);
    const auto low = lows.At(ids + i);
    const V moved = kAdd ? from + low : from - low;
    simd::Store(out + i, __builtin_convertvector(moved, To));
  }
}

#if defined(__x86_64__)
template<typename U>
using Wide = simd::Vec<U, 64 / sizeof(U)>;

template<typename U, typename In>
IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline Wide<U> LoadWide(
  const In* from) noexcept {
  if constexpr (sizeof(In) == sizeof(U)) {
    return reinterpret_cast<Wide<U>>(_mm512_loadu_si512(from));
  } else {
    return __builtin_convertvector(
      (simd::Load<simd::Vec<In, 64 / sizeof(U)>>(from)), Wide<U>);
  }
}

template<typename U>
IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline Wide<U> LowsWide(
  __m512i near, __m512i far, const uint8_t* ids) noexcept {
  const auto id = reinterpret_cast<__m512i>(LoadWide<U>(ids));
  if constexpr (sizeof(U) == sizeof(uint16_t)) {
    return reinterpret_cast<Wide<U>>(_mm512_permutexvar_epi16(id, near));
  } else if constexpr (sizeof(U) == sizeof(uint32_t)) {
    return reinterpret_cast<Wide<U>>(_mm512_permutexvar_epi32(id, near));
  } else {
    return reinterpret_cast<Wide<U>>(_mm512_permutex2var_epi64(near, id, far));
  }
}

template<bool kAdd, typename U, typename In, typename Out>
IRS_TARGET_AVX512_VBMI2 void MoveByLowsWide(const U* table, const uint8_t* ids,
                                            const In* in, size_t count,
                                            Out* out) noexcept {
  constexpr size_t kSize = 64 / sizeof(U);
  using To = simd::Vec<Out, kSize>;
  alignas(64) std::array<U, std::max(kSize, kMostBins)> lows{};
  std::copy_n(table, kMostBins, lows.data());
  const auto near = _mm512_loadu_si512(lows.data());
  const auto far = _mm512_loadu_si512(lows.data() + lows.size() - kSize);
  for (size_t i = 0; i < count; i += kSize) {
    const auto from = LoadWide<U>(in + i);
    const auto low = LowsWide<U>(near, far, ids + i);
    const Wide<U> moved = kAdd ? from + low : from - low;
    simd::Store(out + i, __builtin_convertvector(moved, To));
  }
}
#endif

template<bool kAdd, typename U, typename In, typename Out>
void MoveByLows(const U* table, const uint8_t* ids, const In* in, size_t count,
                Out* out) noexcept {
#if defined(__x86_64__)
  if constexpr (sizeof(U) != sizeof(uint8_t)) {
    if (HasAvx512Vbmi2()) {
      MoveByLowsWide<kAdd>(table, ids, in, count, out);
      return;
    }
  }
#endif
  MoveByLowsPlain<kAdd>(table, ids, in, count, out);
}

template<typename U, typename F>
IRS_FORCE_INLINE void WithWord(unsigned widest, const F& f) noexcept {
  if constexpr (sizeof(U) == sizeof(uint64_t)) {
    if (widest > 32) {
      f.template operator()<uint64_t>();
      return;
    }
  }
  if constexpr (sizeof(U) >= sizeof(uint32_t)) {
    if (widest > 16) {
      f.template operator()<uint32_t>();
      return;
    }
  }
  f.template operator()<uint16_t>();
}

}  // namespace

template<typename U>
void BinTable<U>::Set(std::span<const U> lows,
                      std::span<const uint8_t> widths) noexcept {
  std::copy(lows.begin(), lows.end(), _lows.begin());
  std::copy(widths.begin(), widths.end(), _widths.begin());
  _widest = *std::max_element(widths.begin(), widths.end());
}

template<typename U>
void BinTable<U>::Pack(const U* values, const uint8_t* ids, size_t count,
                       byte_type* out, size_t bit) const noexcept {
  if (_widest == 0) {
    return;
  }
  WithWord<U>(_widest, [&]<typename Word> {
    alignas(64) std::array<Word, kMostRows + kWordLanes<Word>> rests;
    MoveByLows<false>(_lows.data(), ids, values, count, rests.data());
    PackLanes(rests.data(), ids, _widths.data(), count, out, bit);
  });
}

template<typename U>
void BinTable<U>::Unpack(const byte_type* in, size_t bit, size_t count,
                         size_t wanted, uint8_t* ids, U* out) const noexcept {
  WithWord<U>(_widest, [&]<typename Word> {
    alignas(64) std::array<Word, kMostRows + kWordLanes<Word>> rests;
    if (_widest == 0) {
      std::fill_n(rests.data(), wanted, Word{0});
    } else {
      UnpackLanes(in, bit, ids, _widths.data(), count, wanted, rests.data());
    }
    MoveByLows<true>(_lows.data(), ids, rests.data(), wanted, out);
  });
}

template class BinTable<uint8_t>;
template class BinTable<uint16_t>;
template class BinTable<uint32_t>;
template class BinTable<uint64_t>;

}  // namespace irs::encoding
