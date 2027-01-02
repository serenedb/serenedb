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

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>
#include <utility>

#if defined(__x86_64__)
#include <immintrin.h>
#else
#include <arm_neon.h>
#endif

#include <absl/base/dynamic_annotations.h>
#include <absl/base/internal/endian.h>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wpsabi"

namespace irs {

template<typename T>
IRS_FORCE_INLINE T Opaque(T value) noexcept {
  if constexpr (std::is_integral_v<T> || std::is_pointer_v<T>) {
    asm("" : "+r"(value));
  } else {
#if defined(__x86_64__)
    asm("" : "+x"(value));
#else
    if constexpr (sizeof(T) <= 16) {
      asm("" : "+w"(value));
    } else {
      using Part = uint32_t __attribute__((vector_size(16)));
      auto parts =
        std::bit_cast<std::array<Part, sizeof(T) / sizeof(Part)>>(value);
      for (auto& part : parts) {
        asm("" : "+w"(part));
      }
      value = std::bit_cast<T>(parts);
    }
#endif
  }
  return value;
}

}  // namespace irs
namespace irs::simd {

template<typename T, size_t N>
using Vec = T __attribute__((vector_size(sizeof(T) * N)));

template<size_t N>
using Bools = bool __attribute__((ext_vector_type(N)));

using U8x8 = Vec<uint8_t, 8>;
using U8x16 = Vec<uint8_t, 16>;
using U8x32 = Vec<uint8_t, 32>;
using U8x64 = Vec<uint8_t, 64>;
using I8x8 = Vec<int8_t, 8>;
using I8x16 = Vec<int8_t, 16>;
using I8x32 = Vec<int8_t, 32>;
using I8x64 = Vec<int8_t, 64>;
using I16x8 = Vec<int16_t, 8>;
using I16x16 = Vec<int16_t, 16>;
using U16x16 = Vec<uint16_t, 16>;
using U32x4 = Vec<uint32_t, 4>;
using U32x8 = Vec<uint32_t, 8>;
using U32x16 = Vec<uint32_t, 16>;
using I32x4 = Vec<int32_t, 4>;
using I32x8 = Vec<int32_t, 8>;
using U64x2 = Vec<uint64_t, 2>;
using U64x4 = Vec<uint64_t, 4>;
using U64x8 = Vec<uint64_t, 8>;
using F32x4 = Vec<float, 4>;
using F32x8 = Vec<float, 8>;
using F32x16 = Vec<float, 16>;

template<typename V>
inline constexpr size_t kLanes = sizeof(V) / sizeof(std::declval<V>()[0]);

template<typename V>
using Element = std::remove_cvref_t<decltype(std::declval<V>()[0])>;

template<typename V>
using HalfOf = Vec<Element<V>, kLanes<V> / 2>;

template<typename V>
IRS_FORCE_INLINE std::array<HalfOf<V>, 2> Halves(const V& v) noexcept {
  return std::bit_cast<std::array<HalfOf<V>, 2>>(v);
}

template<typename H>
IRS_FORCE_INLINE Vec<Element<H>, 2 * kLanes<H>> Join(const H& lo,
                                                     const H& hi) noexcept {
  return std::bit_cast<Vec<Element<H>, 2 * kLanes<H>>>(
    std::array<H, 2>{lo, hi});
}

template<typename V>
IRS_FORCE_INLINE constexpr V Iota() noexcept {
  return []<size_t... I>(std::index_sequence<I...>) {
    return V{static_cast<Element<V>>(I)...};
  }(std::make_index_sequence<kLanes<V>>{});
}

template<typename V>
IRS_FORCE_INLINE V Load(const void* from) noexcept {
  V v;
  std::memcpy(&v, from, sizeof v);
  return v;
}

template<typename V>
IRS_FORCE_INLINE void Store(void* to, const V& v) noexcept {
  std::memcpy(to, &v, sizeof v);
}

#if defined(__x86_64__)
inline constexpr bool kNativeMoveMask = true;
#else
inline constexpr bool kNativeMoveMask = false;
#endif

template<size_t N>
using MaskBits = std::conditional_t<
  N <= 8, uint8_t,
  std::conditional_t<N == 16, uint16_t,
                     std::conditional_t<N == 32, uint32_t, uint64_t>>>;

template<typename V>
IRS_FORCE_INLINE MaskBits<kLanes<V>> MoveMask(const V& lanes) noexcept {
  constexpr size_t kN = kLanes<V>;
  static_assert(std::has_single_bit(kN) && kN >= 2 && kN <= 64);
  const auto bits =
    std::bit_cast<MaskBits<kN>>(__builtin_convertvector(lanes, Bools<kN>));
  if constexpr (kN < 8) {
    return static_cast<uint8_t>(bits & ((1U << kN) - 1));
  } else {
    return bits;
  }
}

template<typename V>
IRS_FORCE_INLINE uint32_t CountTrue(const V& lanes) noexcept {
  if constexpr (kNativeMoveMask) {
    constexpr size_t kLaneBytes = sizeof(V) / kLanes<V>;
    return static_cast<uint32_t>(std::popcount(
             MoveMask(std::bit_cast<Vec<int8_t, sizeof(V)>>(lanes)))) /
           kLaneBytes;
  } else {
    using Signed = Vec<std::make_signed_t<Element<V>>, kLanes<V>>;
    return static_cast<uint32_t>(
      -__builtin_reduce_add(std::bit_cast<Signed>(lanes)));
  }
}

template<typename V>
IRS_FORCE_INLINE bool AnyLane(const V& lanes) noexcept {
  using Bytes = Vec<uint8_t, sizeof(V)>;
  if constexpr (kNativeMoveMask) {
    return MoveMask(std::bit_cast<Bytes>(lanes) != uint8_t{0}) != 0;
  } else {
    return __builtin_reduce_max(std::bit_cast<Bytes>(lanes)) != 0;
  }
}

template<typename V>
IRS_FORCE_INLINE bool AllLanes(const V& lanes) noexcept {
  if constexpr (kNativeMoveMask) {
    using Bits = MaskBits<sizeof(V)>;
    return MoveMask(std::bit_cast<Vec<int8_t, sizeof(V)>>(lanes) < 0) ==
           static_cast<Bits>(~Bits{0});
  } else {
    return __builtin_reduce_min(
             Opaque(std::bit_cast<Vec<uint8_t, sizeof(V)>>(lanes))) != 0;
  }
}

template<typename V>
IRS_FORCE_INLINE bool AnyHighBit(const V& bytes) noexcept {
  if constexpr (kNativeMoveMask) {
    return MoveMask(std::bit_cast<Vec<int8_t, sizeof(V)>>(bytes) < 0) != 0;
  } else {
    return __builtin_reduce_max(
             std::bit_cast<Vec<uint8_t, sizeof(V)>>(bytes)) >= 0x80;
  }
}

template<typename V>
IRS_FORCE_INLINE MaskBits<kLanes<V>> DenseMoveMask(const V& lanes) noexcept {
  static_assert(kLanes<V> == sizeof(V) &&
                (sizeof(V) == sizeof(U8x32) || sizeof(V) == sizeof(U8x64)));
  const auto bytes = std::bit_cast<Vec<uint8_t, sizeof(V)>>(lanes);
  SDB_ASSERT(AllLanes((bytes == uint8_t{0}) | (bytes == uint8_t{0xFF})));
#if defined(__aarch64__)
  constexpr U8x16 kBits = {1, 2, 4, 8, 16, 32, 64, 128,
                           1, 2, 4, 8, 16, 32, 64, 128};
  const auto add_pairs = [](U8x16 a, U8x16 b) IRS_FORCE_INLINE {
    return std::bit_cast<U8x16>(
      vpaddq_u8(std::bit_cast<uint8x16_t>(a), std::bit_cast<uint8x16_t>(b)));
  };
  const auto parts =
    std::bit_cast<std::array<U8x16, sizeof(V) / sizeof(U8x16)>>(bytes);
  auto sums = add_pairs(parts[0] & kBits, parts[1] & kBits);
  if constexpr (sizeof(V) == sizeof(U8x64)) {
    sums = add_pairs(sums, add_pairs(parts[2] & kBits, parts[3] & kBits));
  } else {
    sums = add_pairs(sums, sums);
  }
  sums = add_pairs(sums, sums);
  using Bits = MaskBits<kLanes<V>>;
  return std::bit_cast<Vec<Bits, sizeof(sums) / sizeof(Bits)>>(sums)[0];
#else
  return MoveMask(bytes);
#endif
}

IRS_FORCE_INLINE inline U8x16 Lookup16(U8x16 table, U8x16 index) noexcept {
#if defined(__x86_64__)
  return std::bit_cast<U8x16>(_mm_shuffle_epi8(std::bit_cast<__m128i>(table),
                                               std::bit_cast<__m128i>(index)));
#else
  return std::bit_cast<U8x16>(vqtbl1q_u8(std::bit_cast<uint8x16_t>(table),
                                         std::bit_cast<uint8x16_t>(index)));
#endif
}

IRS_FORCE_INLINE inline U8x32 Lookup16(U8x16 table, U8x32 index) noexcept {
#if defined(__AVX2__)
  return std::bit_cast<U8x32>(_mm256_shuffle_epi8(
    _mm256_broadcastsi128_si256(std::bit_cast<__m128i>(table)),
    std::bit_cast<__m256i>(index)));
#else
  const auto halves = Halves(index);
  return Join(Lookup16(table, halves[0]), Lookup16(table, halves[1]));
#endif
}

IRS_FORCE_INLINE inline U8x32 Lookup16PerHalf(U8x32 tables,
                                              U8x32 index) noexcept {
#if defined(__AVX2__)
  return std::bit_cast<U8x32>(_mm256_shuffle_epi8(
    std::bit_cast<__m256i>(tables), std::bit_cast<__m256i>(index)));
#else
  const auto t = Halves(tables);
  const auto i = Halves(index);
  return Join(Lookup16(t[0], i[0]), Lookup16(t[1], i[1]));
#endif
}

template<typename V>
IRS_FORCE_INLINE V Permute(const V& lanes, const U32x8& index) noexcept {
  static_assert(sizeof(V) == sizeof(U32x8) && kLanes<V> == kLanes<U32x8>);
#if defined(__AVX2__)
  if constexpr (std::is_floating_point_v<Element<V>>) {
    return std::bit_cast<V>(_mm256_permutevar8x32_ps(
      std::bit_cast<__m256>(lanes), std::bit_cast<__m256i>(index)));
  } else {
    return std::bit_cast<V>(_mm256_permutevar8x32_epi32(
      std::bit_cast<__m256i>(lanes), std::bit_cast<__m256i>(index)));
  }
#else
  const auto table = std::bit_cast<uint8x16x2_t>(lanes);
  const auto bytes =
    Halves(std::bit_cast<U8x32>(index * 0x04040404U + 0x03020100U));
  return std::bit_cast<V>(Join(std::bit_cast<U8x16>(vqtbl2q_u8(
                                 table, std::bit_cast<uint8x16_t>(bytes[0]))),
                               std::bit_cast<U8x16>(vqtbl2q_u8(
                                 table, std::bit_cast<uint8x16_t>(bytes[1])))));
#endif
}

IRS_FORCE_INLINE inline I32x4 MulAddPairs(const I16x8& a,
                                          const I16x8& b) noexcept {
#if defined(__x86_64__)
  return std::bit_cast<I32x4>(
    _mm_madd_epi16(std::bit_cast<__m128i>(a), std::bit_cast<__m128i>(b)));
#else
  const auto sa = std::bit_cast<int16x8_t>(a);
  const auto sb = std::bit_cast<int16x8_t>(b);
  return std::bit_cast<I32x4>(vpaddq_s32(
    vmull_s16(vget_low_s16(sa), vget_low_s16(sb)), vmull_high_s16(sa, sb)));
#endif
}

template<size_t N>
IRS_FORCE_INLINE Vec<int16_t, N / 2> MulAddPairs(
  const Vec<uint8_t, N>& a, const Vec<int8_t, N>& b) noexcept {
  SDB_ASSERT(MoveMask(a > 127) == 0);
  if constexpr (N == 32) {
#if defined(__AVX2__)
    return std::bit_cast<I16x16>(_mm256_maddubs_epi16(
      std::bit_cast<__m256i>(a), std::bit_cast<__m256i>(b)));
#else
    const auto as = Halves(a);
    const auto bs = Halves(b);
    return Join(MulAddPairs<16>(as[0], bs[0]), MulAddPairs<16>(as[1], bs[1]));
#endif
  } else {
    static_assert(N == 16);
#if defined(__x86_64__)
    return std::bit_cast<I16x8>(
      _mm_maddubs_epi16(std::bit_cast<__m128i>(a), std::bit_cast<__m128i>(b)));
#else
    const auto sa = std::bit_cast<int8x16_t>(a);
    const auto sb = std::bit_cast<int8x16_t>(b);
    return std::bit_cast<I16x8>(vpaddq_s16(
      vmull_s8(vget_low_s8(sa), vget_low_s8(sb)), vmull_high_s8(sa, sb)));
#endif
  }
}

template<size_t N>
IRS_FORCE_INLINE Vec<int32_t, N / 2> AddPairs(
  const Vec<int16_t, N>& v) noexcept {
  if constexpr (N == 16) {
#if defined(__AVX2__)
    return std::bit_cast<I32x8>(
      _mm256_madd_epi16(std::bit_cast<__m256i>(v), _mm256_set1_epi16(1)));
#else
    const auto vs = Halves(v);
    return Join(AddPairs<8>(vs[0]), AddPairs<8>(vs[1]));
#endif
  } else {
    static_assert(N == 8);
#if defined(__x86_64__)
    return std::bit_cast<I32x4>(
      _mm_madd_epi16(std::bit_cast<__m128i>(v), _mm_set1_epi16(1)));
#else
    return std::bit_cast<I32x4>(vpaddlq_s16(std::bit_cast<int16x8_t>(v)));
#endif
  }
}

template<size_t N>
IRS_FORCE_INLINE Vec<int32_t, N / 4> DotI8(const Vec<int32_t, N / 4>& acc,
                                           const Vec<int8_t, N>& a,
                                           const Vec<int8_t, N>& b) noexcept {
  SDB_ASSERT(MoveMask((a == -128) | (b == -128)) == 0);
  if constexpr (N == 32) {
#if defined(__AVX2__)
    const auto va = std::bit_cast<__m256i>(a);
    return acc + AddPairs<16>(
                   MulAddPairs<32>(std::bit_cast<U8x32>(_mm256_abs_epi8(va)),
                                   std::bit_cast<I8x32>(_mm256_sign_epi8(
                                     std::bit_cast<__m256i>(b), va))));
#else
    const auto accs = Halves(acc);
    const auto as = Halves(a);
    const auto bs = Halves(b);
    return Join(DotI8<16>(accs[0], as[0], bs[0]),
                DotI8<16>(accs[1], as[1], bs[1]));
#endif
  } else {
    static_assert(N == 16);
#if defined(__x86_64__)
    const auto va = std::bit_cast<__m128i>(a);
    return acc +
           AddPairs<8>(MulAddPairs<16>(std::bit_cast<U8x16>(_mm_abs_epi8(va)),
                                       std::bit_cast<I8x16>(_mm_sign_epi8(
                                         std::bit_cast<__m128i>(b), va))));
#elif defined(__ARM_FEATURE_DOTPROD)
    return std::bit_cast<I32x4>(vdotq_s32(std::bit_cast<int32x4_t>(acc),
                                          std::bit_cast<int8x16_t>(a),
                                          std::bit_cast<int8x16_t>(b)));
#else
    const auto sa = std::bit_cast<int8x16_t>(a);
    const auto sb = std::bit_cast<int8x16_t>(b);
    return std::bit_cast<I32x4>(
      vpadalq_s16(vpadalq_s16(std::bit_cast<int32x4_t>(acc),
                              vmull_s8(vget_low_s8(sa), vget_low_s8(sb))),
                  vmull_high_s8(sa, sb)));
#endif
  }
}

template<size_t N>
IRS_FORCE_INLINE Vec<int32_t, N / 2> DotI16(const Vec<int32_t, N / 2>& acc,
                                            const Vec<int16_t, N>& a,
                                            const Vec<int16_t, N>& b) noexcept {
  if constexpr (N == 16) {
#if defined(__AVX2__)
    return acc + std::bit_cast<I32x8>(_mm256_madd_epi16(
                   std::bit_cast<__m256i>(a), std::bit_cast<__m256i>(b)));
#else
    const auto accs = Halves(acc);
    const auto as = Halves(a);
    const auto bs = Halves(b);
    return Join(DotI16<8>(accs[0], as[0], bs[0]),
                DotI16<8>(accs[1], as[1], bs[1]));
#endif
  } else {
    static_assert(N == 8);
#if defined(__x86_64__)
    return acc + std::bit_cast<I32x4>(_mm_madd_epi16(
                   std::bit_cast<__m128i>(a), std::bit_cast<__m128i>(b)));
#else
    const auto sa = std::bit_cast<int16x8_t>(a);
    const auto sb = std::bit_cast<int16x8_t>(b);
    return std::bit_cast<I32x4>(
      vmlal_high_s16(vmlal_s16(std::bit_cast<int32x4_t>(acc), vget_low_s16(sa),
                               vget_low_s16(sb)),
                     sa, sb));
#endif
  }
}

template<typename V>
IRS_FORCE_INLINE V ShiftEachDown(const V& v, const V& by) noexcept {
#if defined(__AVX2__)
  if constexpr (sizeof(V) == sizeof(U8x32) && sizeof(Element<V>) == 2) {
    const V factors = Opaque<V>((V{} + 1) << (16 - by));
    return std::bit_cast<V>(_mm256_mulhi_epu16(
      std::bit_cast<__m256i>(v), std::bit_cast<__m256i>(factors)));
  }
#endif
  return v >> by;
}

template<typename V>
IRS_FORCE_INLINE V ShiftEachUp(const V& v, const V& by) noexcept {
#if defined(__AVX2__)
  if constexpr (sizeof(V) == sizeof(U8x32) && sizeof(Element<V>) == 2) {
    const V factors = Opaque<V>((V{} + 1) << by);
    return std::bit_cast<V>(_mm256_mullo_epi16(
      std::bit_cast<__m256i>(v), std::bit_cast<__m256i>(factors)));
  }
#endif
  return v << by;
}

template<typename V>
IRS_FORCE_INLINE V LowBits(const V& count) noexcept {
  static_assert(sizeof(V) == sizeof(U8x32) && sizeof(Element<V>) >= 4);
  const V ones = ~V{};
  const V gone = Element<V>{8 * sizeof(Element<V>)} - count;
#if defined(__AVX2__)
  if constexpr (sizeof(Element<V>) == 4) {
    return std::bit_cast<V>(_mm256_srlv_epi32(std::bit_cast<__m256i>(ones),
                                              std::bit_cast<__m256i>(gone)));
  } else {
    return std::bit_cast<V>(_mm256_srlv_epi64(std::bit_cast<__m256i>(ones),
                                              std::bit_cast<__m256i>(gone)));
  }
#else
  const auto all = Halves(ones);
  const auto down = Halves(V{} - gone);
  if constexpr (sizeof(Element<V>) == 4) {
    return Join(
      std::bit_cast<HalfOf<V>>(vshlq_u32(std::bit_cast<uint32x4_t>(all[0]),
                                         std::bit_cast<int32x4_t>(down[0]))),
      std::bit_cast<HalfOf<V>>(vshlq_u32(std::bit_cast<uint32x4_t>(all[1]),
                                         std::bit_cast<int32x4_t>(down[1]))));
  } else {
    return Join(
      std::bit_cast<HalfOf<V>>(vshlq_u64(std::bit_cast<uint64x2_t>(all[0]),
                                         std::bit_cast<int64x2_t>(down[0]))),
      std::bit_cast<HalfOf<V>>(vshlq_u64(std::bit_cast<uint64x2_t>(all[1]),
                                         std::bit_cast<int64x2_t>(down[1]))));
  }
#endif
}

template<typename L>
using DoubleLane =
  std::conditional_t<sizeof(L) == 1, uint16_t,
                     std::conditional_t<sizeof(L) == 2, uint32_t, uint64_t>>;

template<typename L, typename V>
IRS_FORCE_INLINE Vec<L, 2 * kLanes<V>> NarrowInHalves(const V& a,
                                                      const V& b) noexcept {
  static_assert(sizeof(Element<V>) == 2 * sizeof(L));
  using Narrow = Vec<L, 2 * kLanes<V>>;
#if defined(__AVX2__)
  if constexpr (sizeof(V) == sizeof(U8x32) && sizeof(L) == 1) {
    return std::bit_cast<Narrow>(_mm256_packus_epi16(
      std::bit_cast<__m256i>(a), std::bit_cast<__m256i>(b)));
  }
  if constexpr (sizeof(V) == sizeof(U8x32) && sizeof(L) == 2) {
    return std::bit_cast<Narrow>(_mm256_packus_epi32(
      std::bit_cast<__m256i>(a), std::bit_cast<__m256i>(b)));
  }
#endif
  constexpr size_t kN = kLanes<Narrow>;
  constexpr size_t kPart = 8 / sizeof(L);
  return [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
    return __builtin_shufflevector(
      std::bit_cast<Narrow>(a), std::bit_cast<Narrow>(b),
      (I / (2 * kPart) * (2 * kPart) + I % kPart * 2 + I / kPart % 2 * kN)...);
  }(std::make_index_sequence<kN>{});
}

template<typename L, bool kHigh, typename V>
IRS_FORCE_INLINE V ZipInHalves(const V& a, const V& b) noexcept {
  using Units = Vec<L, sizeof(V) / sizeof(L)>;
  constexpr size_t kN = kLanes<Units>;
  constexpr size_t kPart = 8 / sizeof(L);
  return [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
    return std::bit_cast<V>(__builtin_shufflevector(
      std::bit_cast<Units>(a), std::bit_cast<Units>(b),
      (I / (2 * kPart) * (2 * kPart) + size_t{kHigh} * kPart +
       I % (2 * kPart) / 2 + I % 2 * kN)...));
  }(std::make_index_sequence<kN>{});
}

template<uint32_t kBits, typename V>
IRS_FORCE_INLINE Vec<DoubleLane<Element<V>>, kLanes<V> / 2> JoinFields(
  const V& v) noexcept {
  using L = Element<V>;
  using Wide = Vec<DoubleLane<L>, kLanes<V> / 2>;
  constexpr uint32_t kUp = 8 * sizeof(L) - kBits;
#if defined(__AVX2__)
  if constexpr (sizeof(V) == sizeof(U8x32) && sizeof(L) == 1) {
    return std::bit_cast<Wide>(_mm256_maddubs_epi16(
      _mm256_set1_epi16(static_cast<int16_t>(1 | 1 << (8 + kBits))),
      std::bit_cast<__m256i>(v)));
  }
  if constexpr (sizeof(V) == sizeof(U8x32) && sizeof(L) == 2 && kBits < 15) {
    return std::bit_cast<Wide>(_mm256_madd_epi16(
      std::bit_cast<__m256i>(v), _mm256_set1_epi32(1 | 1 << (16 + kBits))));
  }
#endif
  constexpr V kRaise = []<size_t... I>(std::index_sequence<I...>) {
    return V{static_cast<L>(I % 2 == 0 ? kUp : 0)...};
  }(std::make_index_sequence<kLanes<V>>{});
  return std::bit_cast<Wide>(v << kRaise) >> kUp;
}

template<typename V>
IRS_FORCE_INLINE Element<V> ReduceAdd(const V& v) noexcept {
  if constexpr (kLanes<V> > 4) {
    const auto h = Halves(v);
    return ReduceAdd(h[0] + h[1]);
  } else {
    static_assert(kLanes<V> == 4);
    const auto o = Opaque(v);
    const auto s = o + __builtin_shufflevector(o, o, 2, 3, 0, 1);
    return (s + __builtin_shufflevector(s, s, 1, 0, 3, 2))[0];
  }
}

template<typename V>
IRS_FORCE_INLINE Element<V> ReduceAddPairs(const V& v) noexcept {
  if constexpr (kLanes<V> > 4) {
    const auto h = Halves(v);
    return ReduceAddPairs(h[0] + h[1]);
  } else {
    static_assert(kLanes<V> == 4);
    const auto o = Opaque(v);
    const auto s = o + __builtin_shufflevector(o, o, 1, 0, 3, 2);
    return (s + __builtin_shufflevector(s, s, 2, 3, 0, 1))[0];
  }
}

namespace reduce4 {

template<size_t... J, typename V>
IRS_FORCE_INLINE void FoldPair(const V& v, const V& w, V& out,
                               std::index_sequence<J...>) noexcept {
  constexpr size_t kN = sizeof...(J);
  constexpr size_t kH = kN / 2;
  out = __builtin_shufflevector(v, w, (J < kH ? J : kN + J - kH)...) +
        __builtin_shufflevector(v, w, (J < kH ? J + kH : kN + J)...);
}

template<size_t... J, typename V, typename H>
IRS_FORCE_INLINE void FoldQuarters(const V& v, H& out,
                                   std::index_sequence<J...>) noexcept {
  out = __builtin_shufflevector(v, v, (J < 4 ? J : J + 4)...) +
        __builtin_shufflevector(v, v, (J < 4 ? J + 4 : J + 8)...);
}

template<typename H>
IRS_FORCE_INLINE Vec<Element<H>, 4> ReduceQuads(const H& x,
                                                const H& y) noexcept {
  const H t = __builtin_shufflevector(x, y, 0, 1, 4, 5, 8, 9, 12, 13) +
              __builtin_shufflevector(x, y, 2, 3, 6, 7, 10, 11, 14, 15);
  return __builtin_shufflevector(t, t, 0, 2, 4, 6) +
         __builtin_shufflevector(t, t, 1, 3, 5, 7);
}

}  // namespace reduce4

template<typename V>
IRS_FORCE_INLINE Vec<Element<V>, 4> ReduceAdd4(const V& a, const V& b,
                                               const V& c,
                                               const V& d) noexcept {
  constexpr size_t kN = kLanes<V>;
  using Pair = Vec<Element<V>, 8>;
  Pair x;
  Pair y;
  if constexpr (kN == 4) {
    x = __builtin_shufflevector(a, b, 0, 1, 2, 3, 4, 5, 6, 7);
    y = __builtin_shufflevector(c, d, 0, 1, 2, 3, 4, 5, 6, 7);
  } else if constexpr (kN == 8) {
    reduce4::FoldPair(a, b, x, std::make_index_sequence<kN>{});
    reduce4::FoldPair(c, d, y, std::make_index_sequence<kN>{});
  } else {
    static_assert(kN == 16);
    V ab;
    V cd;
    reduce4::FoldPair(a, b, ab, std::make_index_sequence<kN>{});
    reduce4::FoldPair(c, d, cd, std::make_index_sequence<kN>{});
    reduce4::FoldQuarters(ab, x, std::make_index_sequence<8>{});
    reduce4::FoldQuarters(cd, y, std::make_index_sequence<8>{});
  }
  return reduce4::ReduceQuads(x, y);
}

struct PairDots {
  template<size_t N>
  using Sums = Vec<int16_t, N / 2>;

  template<size_t N>
  IRS_FORCE_INLINE static Vec<int32_t, N / 4> Dot(
    const Vec<int32_t, N / 4>& acc, const Vec<int8_t, N>& a,
    const Vec<int8_t, N>& b) noexcept {
    return DotI8<N>(acc, a, b);
  }

  template<size_t N>
  IRS_FORCE_INLINE static Sums<N> MulAdd(const Sums<N>& sums,
                                         const Vec<uint8_t, N>& a,
                                         const Vec<int8_t, N>& b) noexcept {
    return sums + MulAddPairs<N>(a, b);
  }

  template<size_t N>
  IRS_FORCE_INLINE static Vec<int32_t, N / 4> Widen(
    const Sums<N>& sums) noexcept {
    return AddPairs<N / 2>(sums);
  }
};

#if defined(__aarch64__)
struct QuadDots {
  template<size_t N>
  using Sums = Vec<int32_t, N / 4>;

  template<size_t N>
  IRS_TARGET_DOTPROD static inline Vec<int32_t, N / 4> Dot(
    const Vec<int32_t, N / 4>& acc, const Vec<int8_t, N>& a,
    const Vec<int8_t, N>& b) noexcept {
    if constexpr (N == 16) {
      return std::bit_cast<I32x4>(vdotq_s32(std::bit_cast<int32x4_t>(acc),
                                            std::bit_cast<int8x16_t>(a),
                                            std::bit_cast<int8x16_t>(b)));
    } else {
      static_assert(N == 32);
      const auto accs = Halves(acc);
      const auto as = Halves(a);
      const auto bs = Halves(b);
      return Join(Dot<16>(accs[0], as[0], bs[0]),
                  Dot<16>(accs[1], as[1], bs[1]));
    }
  }

  template<size_t N>
  IRS_TARGET_DOTPROD static inline Sums<N> MulAdd(
    const Sums<N>& sums, const Vec<uint8_t, N>& a,
    const Vec<int8_t, N>& b) noexcept {
    SDB_ASSERT(MoveMask(a > 127) == 0);
    return Dot<N>(sums, std::bit_cast<Vec<int8_t, N>>(a), b);
  }

  template<size_t N>
  IRS_FORCE_INLINE static Vec<int32_t, N / 4> Widen(
    const Sums<N>& sums) noexcept {
    return sums;
  }
};
#endif

#if defined(__ARM_FEATURE_DOTPROD)
using Dots = QuadDots;
#else
using Dots = PairDots;
#endif

#if defined(__x86_64__)
struct ByteDot {
  int64_t dot;
  int64_t sum;
  size_t end;
};

IRS_TARGET_AVX512_VNNI IRS_FORCE_INLINE inline ByteDot DotBytes(
  const uint8_t* a, const int8_t* b, size_t n) noexcept {
  const __m512i zero = _mm512_setzero_si512();
  __m512i dot = _mm512_setzero_si512();
  __m512i sum = _mm512_setzero_si512();
  size_t i = 0;
  for (; i + 64 <= n; i += 64) {
    const __m512i av = _mm512_loadu_si512(a + i);
    dot = _mm512_dpbusd_epi32(dot, av, _mm512_loadu_si512(b + i));
    sum = _mm512_add_epi64(sum, _mm512_sad_epu8(av, zero));
  }
  return {_mm512_reduce_add_epi32(dot), _mm512_reduce_add_epi64(sum), i};
}
#endif

IRS_FORCE_INLINE inline U32x8 Gather(const uint32_t* base,
                                     const I32x8& index) noexcept {
#if defined(__AVX2__)
  return std::bit_cast<U32x8>(
    _mm256_i32gather_epi32(reinterpret_cast<const int*>(base),
                           std::bit_cast<__m256i>(index), sizeof(uint32_t)));
#else
  U32x8 out;
  for (size_t i = 0; i != kLanes<U32x8>; ++i) {
    out[i] = base[index[i]];
  }
  return out;
#endif
}

IRS_FORCE_INLINE inline uint64_t PrefixXor(uint64_t bits) noexcept {
#if defined(__PCLMUL__)
  return static_cast<uint64_t>(_mm_cvtsi128_si64(_mm_clmulepi64_si128(
    _mm_set_epi64x(0, static_cast<int64_t>(bits)), _mm_set1_epi8(-1), 0)));
#elif defined(__aarch64__)
  const auto product = vmull_p64(bits, ~uint64_t{0});
  return absl::little_endian::Load64(&product);
#else
  bits ^= bits << 1;
  bits ^= bits << 2;
  bits ^= bits << 4;
  bits ^= bits << 8;
  bits ^= bits << 16;
  bits ^= bits << 32;
  return bits;
#endif
}

#if defined(__x86_64__)
IRS_TARGET_AVX512_VAES IRS_FORCE_INLINE inline U64x8 AesEncRound(
  U64x8 state, U64x8 key) noexcept {
  return __builtin_bit_cast(
    U64x8, _mm512_aesenc_epi128(__builtin_bit_cast(__m512i, state),
                                __builtin_bit_cast(__m512i, key)));
}
#endif

IRS_FORCE_INLINE inline U32x8 SpreadLane(U32x8 v, uint32_t lane) noexcept {
#if defined(__AVX2__)
  return Permute(v, Opaque(U32x8{} + lane));
#else
  return U32x8{} + v[lane];
#endif
}

template<typename V>
IRS_FORCE_INLINE void BroadcastLast(V& out, const V& v) noexcept {
  if constexpr (std::is_same_v<V, U32x8>) {
    out = SpreadLane(v, 7);
  } else {
    [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
      out = __builtin_shufflevector(v, v, (void(I), kLanes<V> - 1)...);
    }(std::make_index_sequence<kLanes<V>>{});
  }
}

template<size_t kShift, typename V>
IRS_FORCE_INLINE V ShiftLanesUp(const V& v) noexcept {
  constexpr size_t kN = kLanes<V>;
  constexpr size_t kHalf = 16 / sizeof(Element<V>);
  return [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
    return __builtin_shufflevector(
      V{}, v, (I % kHalf < kShift ? size_t{0} : kN + I - kShift)...);
  }(std::make_index_sequence<kN>{});
}

template<typename V>
  requires(sizeof(V) == sizeof(U8x32))
IRS_FORCE_INLINE void InclusiveScan(V& v) noexcept {
  constexpr size_t kHalf = kLanes<V> / 2;
  [&]<size_t... S>(std::index_sequence<S...>) IRS_FORCE_INLINE {
    ((v += ShiftLanesUp<size_t{1} << S>(v)), ...);
  }(std::make_index_sequence<std::countr_zero(kHalf)>{});
  if constexpr (std::is_same_v<V, U32x8>) {
    v += SpreadLane(v, 3) & U32x8{0, 0, 0, 0, ~0U, ~0U, ~0U, ~0U};
  } else {
    v += [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
      return __builtin_shufflevector(
        V{}, v, (I < kHalf ? size_t{0} : kLanes<V> + kHalf - 1)...);
    }(std::make_index_sequence<kLanes<V>>{});
  }
}

IRS_FORCE_INLINE inline void InclusiveScan(Vec<uint16_t, 32>& v) noexcept {
  using V = Vec<uint16_t, 32>;
  constexpr size_t kQuarter = 8;
  v += ShiftLanesUp<1>(v);
  v += ShiftLanesUp<2>(v);
  v += ShiftLanesUp<4>(v);
  [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
    v += __builtin_shufflevector(
      V{}, v, (I < kQuarter ? size_t{0} : 31 + I / kQuarter * kQuarter)...);
    v += __builtin_shufflevector(
      V{}, v, (I < 2 * kQuarter ? size_t{0} : 23 + I / kQuarter * kQuarter)...);
  }(std::make_index_sequence<32>{});
}

IRS_FORCE_INLINE inline void InclusiveScan(U32x16& v) noexcept {
  const U32x16 zero{};
  v += __builtin_shufflevector(zero, v, 0, 16, 17, 18, 19, 20, 21, 22, 23, 24,
                               25, 26, 27, 28, 29, 30);
  v += __builtin_shufflevector(zero, v, 0, 1, 16, 17, 18, 19, 20, 21, 22, 23,
                               24, 25, 26, 27, 28, 29);
  v += __builtin_shufflevector(zero, v, 0, 1, 2, 3, 16, 17, 18, 19, 20, 21, 22,
                               23, 24, 25, 26, 27);
  v += __builtin_shufflevector(zero, v, 0, 1, 2, 3, 4, 5, 6, 7, 16, 17, 18, 19,
                               20, 21, 22, 23);
}

IRS_FORCE_INLINE inline void InclusiveScan(U64x8& v) noexcept {
  const U64x8 zero{};
  v += __builtin_shufflevector(zero, v, 0, 8, 9, 10, 11, 12, 13, 14);
  v += __builtin_shufflevector(zero, v, 0, 1, 8, 9, 10, 11, 12, 13);
  v += __builtin_shufflevector(zero, v, 0, 1, 2, 3, 8, 9, 10, 11);
}

IRS_FORCE_INLINE inline void InclusiveScanByQuarters(U32x16& v) noexcept {
  const U32x16 zero{};
  v += __builtin_shufflevector(zero, v, 0, 16, 17, 18, 0, 20, 21, 22, 0, 24, 25,
                               26, 0, 28, 29, 30);
  v += __builtin_shufflevector(zero, v, 0, 0, 16, 17, 0, 0, 20, 21, 0, 0, 24,
                               25, 0, 0, 28, 29);
  v += __builtin_shufflevector(zero, v, 0, 0, 0, 0, 19, 19, 19, 19, 23, 23, 23,
                               23, 27, 27, 27, 27);
  v += __builtin_shufflevector(zero, v, 0, 0, 0, 0, 0, 0, 0, 0, 19, 19, 19, 19,
                               23, 23, 23, 23);
}

template<typename V>
IRS_FORCE_INLINE void AddCarry(V& v, V& carry) noexcept {
  V last;
  BroadcastLast(last, v);
  v += carry;
  carry += last;
}

template<typename V>
IRS_FORCE_INLINE void ScanCarry(V& v, V& carry) noexcept {
  InclusiveScan(v);
  AddCarry(v, carry);
}

#if defined(__x86_64__)
template<int kScale>
IRS_TARGET_AVX512 IRS_FORCE_INLINE inline U64x8 Gather64(const void* base,
                                                         U64x8 index) noexcept {
  return __builtin_bit_cast(
    U64x8,
    _mm512_i64gather_epi64(__builtin_bit_cast(__m512i, index), base, kScale));
}

IRS_TARGET_AVX512 IRS_FORCE_INLINE inline void Scatter64(void* base,
                                                         U64x8 index,
                                                         U64x8 value) noexcept {
  _mm512_i64scatter_epi64(base, __builtin_bit_cast(__m512i, index),
                          __builtin_bit_cast(__m512i, value), 1);
  for (size_t i = 0; i < 8; ++i) {
    ABSL_ANNOTATE_MEMORY_IS_INITIALIZED(static_cast<uint8_t*>(base) + index[i],
                                        sizeof(uint64_t));
  }
}

IRS_TARGET_AVX512 IRS_FORCE_INLINE inline __m512i LoadApart(
  const void* from) noexcept {
  auto lanes = _mm512_loadu_si512(from);
  asm("" : "+v"(lanes));
  return lanes;
}

IRS_TARGET_AVX512 IRS_FORCE_INLINE inline U64x8 ExpandLoad64(
  U64x8 into, uint8_t mask, const uint64_t* from) noexcept {
  return __builtin_bit_cast(
    U64x8, _mm512_mask_expandloadu_epi64(__builtin_bit_cast(__m512i, into),
                                         mask, from));
}

IRS_TARGET_AVX512 IRS_FORCE_INLINE inline void CompressStore64(
  uint64_t* to, uint8_t mask, U64x8 value) noexcept {
  _mm512_mask_compressstoreu_epi64(to, mask,
                                   __builtin_bit_cast(__m512i, value));
}

IRS_TARGET_AVX512 IRS_FORCE_INLINE inline uint8_t EqualMask64(
  U64x8 a, U64x8 b) noexcept {
  return _mm512_cmpeq_epi64_mask(__builtin_bit_cast(__m512i, a),
                                 __builtin_bit_cast(__m512i, b));
}

IRS_TARGET_AVX512 IRS_FORCE_INLINE inline uint8_t LessMask64(U64x8 a,
                                                             U64x8 b) noexcept {
  return _mm512_cmplt_epu64_mask(__builtin_bit_cast(__m512i, a),
                                 __builtin_bit_cast(__m512i, b));
}

IRS_TARGET_AVX512 IRS_FORCE_INLINE inline U64x8 Blend64(uint8_t mask, U64x8 a,
                                                        U64x8 b) noexcept {
  return __builtin_bit_cast(
    U64x8, _mm512_mask_mov_epi64(__builtin_bit_cast(__m512i, a), mask,
                                 __builtin_bit_cast(__m512i, b)));
}
#endif

}  // namespace irs::simd

#pragma clang diagnostic pop
