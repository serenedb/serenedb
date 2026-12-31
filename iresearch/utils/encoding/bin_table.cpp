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
#include <bit>

#include "iresearch/utils/bits/simd.hpp"

namespace irs::encoding {
namespace {

inline constexpr unsigned kWindowBits = 57;

template<bool kWide>
IRS_FORCE_INLINE uint64_t RestAt(const byte_type* in, size_t bit) noexcept {
  const auto* at = in + bit / 8;
  const auto shift = static_cast<unsigned>(bit % 8);
  const uint64_t low = ReadAs<uint64_t>(at) >> shift;
  if constexpr (kWide) {
    return low | uint64_t{at[8]} << 1 << (63 - shift);
  } else {
    return low;
  }
}

inline constexpr unsigned kLaneWindow = 25;

#if defined(__x86_64__)
template<typename U>
IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline void StoreLanes(
  __m512i lanes, U* out) noexcept {
  if constexpr (sizeof(U) == 4) {
    _mm512_storeu_si512(out, lanes);
  } else if constexpr (sizeof(U) == 2) {
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(out),
                        _mm512_cvtepi32_epi16(lanes));
  } else {
    _mm_storeu_si128(reinterpret_cast<__m128i*>(out),
                     _mm512_cvtepi32_epi8(lanes));
  }
}

template<typename U>
IRS_TARGET_AVX512_VBMI2 size_t JoinSixteen(const byte_type* in, size_t& bit,
                                           size_t count, const uint8_t* ids,
                                           const uint32_t* lows,
                                           const uint32_t* masks,
                                           const uint8_t* widths,
                                           U* out) noexcept {
  const auto low_table = _mm512_loadu_si512(lows);
  const auto mask_table = _mm512_loadu_si512(masks);
  const auto width_table =
    _mm_loadu_si128(reinterpret_cast<const __m128i*>(widths));
  const auto spread = _mm512_set4_epi32(0x0C0C0C0C, 0x08080808, 0x04040404, 0);
  const auto steps = _mm512_set1_epi32(0x03020100);
  const auto seven = _mm512_set1_epi32(7);
  const auto zero = _mm512_setzero_si512();
  size_t i = 0;
  for (; i + 16 <= count; i += 16) {
    const auto id = _mm_loadu_si128(reinterpret_cast<const __m128i*>(ids + i));
    const auto width = _mm_shuffle_epi8(width_table, id);
    const auto id_lanes = _mm512_cvtepu8_epi32(id);
    const auto each = _mm512_cvtepu8_epi32(width);
    auto sums = _mm512_add_epi32(each, _mm512_alignr_epi32(each, zero, 15));
    sums = _mm512_add_epi32(sums, _mm512_alignr_epi32(sums, zero, 14));
    sums = _mm512_add_epi32(sums, _mm512_alignr_epi32(sums, zero, 12));
    sums = _mm512_add_epi32(sums, _mm512_alignr_epi32(sums, zero, 8));
    const auto place = _mm512_add_epi32(
      _mm512_sub_epi32(sums, each),
      _mm512_set1_epi32(static_cast<int>(bit % 8)));
    const auto bytes = _mm512_add_epi8(
      _mm512_shuffle_epi8(_mm512_srli_epi32(place, 3), spread), steps);
    const auto window = _mm512_loadu_si512(in + bit / 8);
    auto lanes = _mm512_permutexvar_epi8(bytes, window);
    lanes = _mm512_srlv_epi32(lanes, _mm512_and_si512(place, seven));
    lanes = _mm512_and_si512(lanes,
                             _mm512_permutexvar_epi32(id_lanes, mask_table));
    lanes = _mm512_add_epi32(lanes,
                             _mm512_permutexvar_epi32(id_lanes, low_table));
    StoreLanes(lanes, out + i);
    const auto both = _mm_sad_epu8(width, _mm_setzero_si128());
    bit += static_cast<size_t>(_mm_cvtsi128_si64(both)) +
           static_cast<size_t>(_mm_extract_epi64(both, 1));
  }
  return i;
}

IRS_TARGET_AVX512_VBMI2 size_t JoinEight(const byte_type* in, size_t& bit,
                                         size_t count, const uint8_t* ids,
                                         const uint64_t* lows,
                                         const uint64_t* masks,
                                         const uint8_t* widths,
                                         uint64_t* out) noexcept {
  const auto low_a = _mm512_loadu_si512(lows);
  const auto low_b = _mm512_loadu_si512(lows + 8);
  const auto mask_a = _mm512_loadu_si512(masks);
  const auto mask_b = _mm512_loadu_si512(masks + 8);
  const auto width_table =
    _mm_loadu_si128(reinterpret_cast<const __m128i*>(widths));
  const auto spread = _mm512_set4_epi64(0x0808080808080808, 0,
                                        0x0808080808080808, 0);
  const auto steps = _mm512_set1_epi64(0x0706050403020100);
  const auto seven = _mm512_set1_epi64(7);
  const auto zero = _mm512_setzero_si512();
  size_t i = 0;
  for (; i + 8 <= count; i += 8) {
    const auto id = _mm_loadl_epi64(reinterpret_cast<const __m128i*>(ids + i));
    const auto width = _mm_shuffle_epi8(width_table, id);
    const auto id_lanes = _mm512_cvtepu8_epi64(id);
    const auto each = _mm512_cvtepu8_epi64(width);
    auto sums = _mm512_add_epi64(each, _mm512_alignr_epi64(each, zero, 7));
    sums = _mm512_add_epi64(sums, _mm512_alignr_epi64(sums, zero, 6));
    sums = _mm512_add_epi64(sums, _mm512_alignr_epi64(sums, zero, 4));
    const auto place =
      _mm512_add_epi64(_mm512_sub_epi64(sums, each),
                       _mm512_set1_epi64(static_cast<int64_t>(bit % 8)));
    const auto bytes = _mm512_add_epi8(
      _mm512_shuffle_epi8(_mm512_srli_epi64(place, 3), spread), steps);
    const auto window = _mm512_loadu_si512(in + bit / 8);
    auto lanes = _mm512_permutexvar_epi8(bytes, window);
    lanes = _mm512_srlv_epi64(lanes, _mm512_and_si512(place, seven));
    lanes = _mm512_and_si512(lanes,
                             _mm512_permutex2var_epi64(mask_a, id_lanes, mask_b));
    lanes = _mm512_add_epi64(lanes,
                             _mm512_permutex2var_epi64(low_a, id_lanes, low_b));
    _mm512_storeu_si512(out + i, lanes);
    bit += static_cast<size_t>(
      _mm_cvtsi128_si64(_mm_sad_epu8(_mm_move_epi64(width),
                                     _mm_setzero_si128())));
  }
  return i;
}
#endif

using simd::I32x8;
using simd::U32x8;
using simd::U8x16;
using simd::U8x32;

template<typename U>
size_t JoinTwoFours(const byte_type* in, size_t& bit, size_t count,
                    const uint8_t* ids, const uint32_t* lows,
                    const uint8_t* widths, U* out) noexcept {
  const auto low_a = simd::Load<U32x8>(lows);
  const auto low_b = simd::Load<U32x8>(lows + 8);
  const auto width_table = simd::Load<U8x16>(widths);
  const U8x32 spread = std::bit_cast<U8x32>(
    U32x8{0, 0x04040404, 0x08080808, 0x0C0C0C0C, 0, 0x04040404, 0x08080808,
          0x0C0C0C0C});
  size_t i = 0;
  for (; i + 8 <= count; i += 8) {
    const auto id = std::bit_cast<U8x16>(
      simd::U64x2{ReadAs<uint64_t>(ids + i), 0});
    const auto width = simd::Lookup16(width_table, id);
    const auto narrow = std::bit_cast<std::array<simd::U8x8, 2>>(id)[0];
    const auto id_lanes = __builtin_convertvector(narrow, U32x8);
    const auto each = __builtin_convertvector(
      (std::bit_cast<std::array<simd::U8x8, 2>>(width)[0]), U32x8);
    const U32x8 zero{};
    U32x8 before =
      __builtin_shufflevector(each, zero, 8, 0, 1, 2, 8, 4, 5, 6);
    before += __builtin_shufflevector(each, zero, 8, 8, 0, 1, 8, 8, 4, 5);
    before += __builtin_shufflevector(each, zero, 8, 8, 8, 0, 8, 8, 8, 4);
    const size_t next = bit + before[3] + each[3];
    const size_t end = next + before[7] + each[7];
    const auto window = simd::Join(simd::Load<U8x16>(in + bit / 8),
                                   simd::Load<U8x16>(in + next / 8));
    const auto here = static_cast<uint32_t>(bit % 8);
    const auto there = static_cast<uint32_t>(next % 8);
    const U32x8 place =
      before + U32x8{here, here, here, here, there, there, there, there};
    const auto bytes = simd::Lookup16PerHalf(
                         std::bit_cast<U8x32>(place >> 3), spread) +
                       std::bit_cast<U8x32>(zero + 0x03020100U);
    auto lanes =
      std::bit_cast<U32x8>(simd::Lookup16PerHalf(window, bytes)) >> (place & 7);
    lanes &= ~(~zero << each);
    const auto far = std::bit_cast<U32x8>(id_lanes > 7);
    const auto low = (simd::Permute(low_a, id_lanes & 7) & ~far) |
                     (simd::Permute(low_b, id_lanes & 7) & far);
    lanes += low;
    simd::Store(out + i,
                __builtin_convertvector(lanes, simd::Vec<U, 8>));
    bit = end;
  }
  return i;
}

}  // namespace

template<typename U>
void BinTable<U>::Set(std::span<const U> lows,
                      std::span<const uint8_t> widths) noexcept {
  _bins = lows.size();
  _widest = 0;
  for (size_t bin = 0; bin != _bins; ++bin) {
    const unsigned width = widths[bin];
    _lows[bin] = lows[bin];
    _based[bin] = lows[bin];
    _widths[bin] = static_cast<uint8_t>(width);
    _masks[bin] = width == 0 ? 0 : ~uint64_t{0} >> (64 - width);
    _widest = std::max(_widest, width);
  }
}

template<typename U>
void BinTable<U>::Rebase(U base) noexcept {
  for (size_t bin = 0; bin != _based.size(); ++bin) {
    _based[bin] = static_cast<U>(_lows[bin] + base);
  }
}

template<typename U>
void BinTable<U>::Join(const byte_type* in, size_t bit, size_t count,
                       const uint8_t* ids, U* out) const noexcept {
  if (_widest == 0) {
    for (size_t i = 0; i != count; ++i) {
      out[i] = _based[ids[i]];
    }
    return;
  }
  const auto one = [&]<bool kWide>(size_t i) IRS_FORCE_INLINE {
    const size_t id = ids[i];
    out[i] = static_cast<U>(_based[id] + (RestAt<kWide>(in, bit) & _masks[id]));
    bit += _widths[id];
  };
  if (_widest > kWindowBits) {
    for (size_t i = 0; i != count; ++i) {
      one.template operator()<true>(i);
    }
    return;
  }
  size_t i = 0;
  if constexpr (sizeof(U) <= sizeof(uint32_t)) {
    if (_widest <= kLaneWindow) {
      alignas(64) uint32_t lows[kMostBins];
      std::copy(_based.begin(), _based.end(), lows);
#if defined(__x86_64__)
      if (HasAvx512Vbmi2()) {
        alignas(64) uint32_t masks[kMostBins];
        std::copy(_masks.begin(), _masks.end(), masks);
        i = JoinSixteen<U>(in, bit, count, ids, lows, masks, _widths.data(),
                           out);
      } else {
        i = JoinTwoFours<U>(in, bit, count, ids, lows, _widths.data(), out);
      }
#else
      i = JoinTwoFours<U>(in, bit, count, ids, lows, _widths.data(), out);
#endif
    }
  }
#if defined(__x86_64__)
  if constexpr (sizeof(U) == sizeof(uint64_t)) {
    if (HasAvx512Vbmi2()) {
      i = JoinEight(in, bit, count, ids, _based.data(), _masks.data(),
                    _widths.data(), out);
    }
  }
#endif
  if (_widest <= kWindowBits / 4) {
    for (; i + 4 <= count; i += 4) {
      uint64_t word = RestAt<false>(in, bit);
#pragma clang loop unroll(full)
      for (size_t j = 0; j != 4; ++j) {
        const size_t id = ids[i + j];
        const unsigned width = _widths[id];
        out[i + j] = static_cast<U>(_based[id] + (word & _masks[id]));
        word >>= width;
        bit += width;
      }
    }
  } else if (_widest <= kWindowBits / 2) {
    for (; i + 2 <= count; i += 2) {
      const uint64_t word = RestAt<false>(in, bit);
      const size_t a = ids[i];
      const size_t b = ids[i + 1];
      const unsigned width = _widths[a];
      out[i] = static_cast<U>(_based[a] + (word & _masks[a]));
      out[i + 1] = static_cast<U>(_based[b] + (word >> width & _masks[b]));
      bit += width + _widths[b];
    }
  }
  for (; i != count; ++i) {
    one.template operator()<false>(i);
  }
}

template<typename U>
size_t BinTable<U>::BitsBefore(const uint8_t* ids,
                               size_t count) const noexcept {
  size_t bits = 0;
  size_t i = 0;
  if (_bins <= sizeof(simd::U8x16)) {
    const auto widths = simd::Load<simd::U8x16>(_widths.data());
    for (; i + sizeof(simd::U8x32) <= count; i += sizeof(simd::U8x32)) {
      const auto found =
        simd::Lookup16(widths, simd::Load<simd::U8x32>(ids + i));
      const auto wide =
        __builtin_convertvector(found, simd::Vec<uint16_t, 32>);
      bits += static_cast<size_t>(__builtin_reduce_add(wide));
    }
  }
  for (; i != count; ++i) {
    bits += _widths[ids[i]];
  }
  return bits;
}

template<typename U>
U BinTable<U>::Value(const byte_type* in, size_t bit,
                     uint8_t id) const noexcept {
  return static_cast<U>(_based[id] + (RestAt<true>(in, bit) & _masks[id]));
}

template class BinTable<uint8_t>;
template class BinTable<uint16_t>;
template class BinTable<uint32_t>;
template class BinTable<uint64_t>;

}  // namespace irs::encoding
