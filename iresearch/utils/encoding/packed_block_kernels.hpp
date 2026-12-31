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
#include <array>
#include <cstddef>
#include <cstring>
#include <utility>

#include "iresearch/utils/bits/prefix_sum.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compression/bitpack.hpp"
#include "iresearch/utils/compression/bitpacking.hpp"
#include "iresearch/utils/encoding/packed_block.hpp"

namespace irs::bitpack {

inline constexpr size_t kBlockRowBytes = kBlockValues / 8;
inline constexpr size_t kUnitBytes = sizeof(simd::U8x16);
inline constexpr size_t kStepVectors = 64;

template<typename T, unsigned W, size_t kBytes>
inline constexpr size_t kStepLanes =
  std::min(kBlockLanes<T>, (sizeof(T) == sizeof(uint64_t) && W <= 32 ? 2 : 1) *
                             std::max<size_t>(1, kStepVectors / kBlockRows<T>) *
                             kBytes / sizeof(T));

template<typename T, unsigned W, size_t kBytes>
IRS_FORCE_INLINE void PackLanes(const T* IRS_RESTRICT in,
                                byte_type* IRS_RESTRICT out, T base) noexcept {
  constexpr size_t kLanes = kStepLanes<T, 64, kBytes>;
  using Lanes = Row<T, kLanes>;
  for (size_t lane = 0; lane != kBlockLanes<T>; lane += kLanes) {
    PackRows<T, kLanes, W, kBlockRowBytes>(
      out + lane * sizeof(T), [&]<unsigned J>(Lanes& row) IRS_FORCE_INLINE {
        std::memcpy(&row, in + J * kBlockLanes<T> + lane, sizeof(row));
        row -= base;
      });
  }
}

template<typename T, unsigned W, size_t kBytes>
IRS_FORCE_INLINE void UnpackLanes(const byte_type* IRS_RESTRICT in,
                                  T* IRS_RESTRICT out, T base) noexcept {
  constexpr size_t kLanes = kStepLanes<T, W, kBytes>;
  using Lanes = Row<T, kLanes>;
  for (size_t lane = 0; lane != kBlockLanes<T>; lane += kLanes) {
    UnpackRows<T, kLanes, W, kBlockRowBytes>(
      in + lane * sizeof(T),
      [&]<unsigned J>(const Lanes& row) IRS_FORCE_INLINE {
        const Lanes values = row + base;
        simd::Store(out + J * kBlockLanes<T> + lane, values);
      });
  }
}

template<typename V, typename IndexOf>
IRS_FORCE_INLINE void Pick(V& out, const V& a, const V& b, IndexOf) noexcept {
  [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
    out = __builtin_shufflevector(a, b, IndexOf{}(I)...);
  }(std::make_index_sequence<simd::kLanes<V>>{});
}

template<typename T, unsigned W, size_t kBytes>
IRS_FORCE_INLINE void SumLanes(const byte_type* IRS_RESTRICT in,
                               T* IRS_RESTRICT sums, T least, T first,
                               T* IRS_RESTRICT starts) noexcept {
  constexpr size_t kLanes = kStepLanes<T, W, kBytes>;
  using Lanes = Row<T, kLanes>;
  for (size_t lane = 0; lane != kBlockLanes<T>; lane += kLanes) {
    Lanes sum{};
    UnpackRows<T, kLanes, W, kBlockRowBytes>(
      in + lane * sizeof(T),
      [&]<unsigned J>(const Lanes& row) IRS_FORCE_INLINE {
        sum += row + least;
        simd::Store(sums + J * kBlockLanes<T> + lane, sum);
      });
    simd::Store(starts + lane, sum);
  }
  using V = simd::Vec<T, sizeof(simd::U8x32) / sizeof(T)>;
  V carry = V{} + static_cast<T>(first - least);
#pragma clang loop unroll(full)
  for (size_t lane = 0; lane != kBlockLanes<T>; lane += simd::kLanes<V>) {
    const auto totals = simd::Load<V>(starts + lane);
    V ends = totals;
    simd::ScanCarry(ends, carry);
    simd::Store(starts + lane, ends - totals);
  }
}

template<bool kHigh, typename V>
IRS_FORCE_INLINE void ZipUnits(V& out, const V& a, const V& b) noexcept {
  constexpr size_t kUnit = kUnitBytes / sizeof(simd::Element<V>);
  Pick(out, a, b, [](size_t i) consteval {
    return i / kUnit * kUnit + i % kUnit / 2 + (kHigh ? kUnit / 2 : 0) +
           i % 2 * simd::kLanes<V>;
  });
}

template<bool kHigh, typename V>
IRS_FORCE_INLINE void PairUnits(V& out, const V& a, const V& b) noexcept {
  constexpr size_t kUnit = kUnitBytes / sizeof(simd::Element<V>);
  constexpr size_t kHalf = simd::kLanes<V> / kUnit / 2;
  Pick(out, a, b, [](size_t i) consteval {
    const size_t unit = i / kUnit;
    return unit % 2 * simd::kLanes<V> +
           (unit / 2 + (kHigh ? kHalf : 0)) * kUnit + i % kUnit;
  });
}

template<size_t kRows, typename V>
IRS_FORCE_INLINE void TransposeUnits(std::array<V, 8>& rows) noexcept {
#pragma clang loop unroll(full)
  for (size_t zipped = 1; zipped != kRows; zipped *= 2) {
    const auto from = rows;
#pragma clang loop unroll(full)
    for (size_t first = 0; first != rows.size(); first += kRows) {
#pragma clang loop unroll(full)
      for (size_t i = 0; i != kRows / 2; ++i) {
        const V& a = from[first + i];
        const V& b = from[first + i + kRows / 2];
        ZipUnits<false>(rows[first + 2 * i], a, b);
        ZipUnits<true>(rows[first + 2 * i + 1], a, b);
      }
    }
  }
}

template<size_t kBytes, size_t kPart, typename V>
IRS_FORCE_INLINE void StorePart(void* out, const V& v) noexcept {
  [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
    simd::Store(out,
                __builtin_shufflevector(v, v, (kPart * sizeof...(I) + I)...));
  }(std::make_index_sequence<kBytes / sizeof(simd::Element<V>)>{});
}

template<typename V>
IRS_FORCE_INLINE void StoreLaneRows(
  const std::array<V, 8>& rows, simd::Element<V>* IRS_RESTRICT out) noexcept {
  using T = simd::Element<V>;
  constexpr size_t kUnits = sizeof(V) / kUnitBytes;
  constexpr size_t kUnit = kUnitBytes / sizeof(T);
  constexpr size_t kRows = std::min<size_t>(rows.size(), kUnit);
  constexpr size_t kLaneStep =
    sizeof(T) == 1 ? 2 * kBlockRows<T> : kBlockRows<T>;
  if constexpr (kUnits == 4 && sizeof(T) >= sizeof(uint32_t)) {
#pragma clang loop unroll(full)
    for (size_t first = 0; first != rows.size(); first += 2 * kRows) {
#pragma clang loop unroll(full)
      for (size_t lane = 0; lane != kRows; ++lane) {
        const V& a = rows[first + lane];
        const V& b = rows[first + kRows + lane];
        auto* at = out + lane * kLaneStep + first;
        constexpr size_t kHalf = sizeof(V) / 2;
        V pairs;
        PairUnits<false>(pairs, a, b);
        StorePart<kHalf, 0>(at, pairs);
        StorePart<kHalf, 1>(at + kUnit * kLaneStep, pairs);
        PairUnits<true>(pairs, a, b);
        StorePart<kHalf, 0>(at + 2 * kUnit * kLaneStep, pairs);
        StorePart<kHalf, 1>(at + 3 * kUnit * kLaneStep, pairs);
      }
    }
  } else {
    [&]<size_t... U>(std::index_sequence<U...>) IRS_FORCE_INLINE {
      (([&] IRS_FORCE_INLINE {
#pragma clang loop unroll(full)
         for (size_t i = 0; i != rows.size(); ++i) {
           StorePart<kUnitBytes, U>(
             out +
               (U * kUnitBytes / (sizeof(T) * (sizeof(T) == 1 ? 2 : 1)) +
                i % kRows) *
                 kLaneStep +
               i / kRows * kRows,
             rows[i]);
         }
       }()),
       ...);
    }(std::make_index_sequence<kUnits>{});
  }
}

template<typename T, size_t kBytes>
IRS_FORCE_INLINE void OrderLanes(const T* IRS_RESTRICT lanes,
                                 const T* IRS_RESTRICT starts,
                                 T* IRS_RESTRICT out) noexcept {
  constexpr size_t kN = kBytes / sizeof(T);
  using V = simd::Vec<T, kN>;
  for (size_t lane = 0; lane != kBlockLanes<T>; lane += kN) {
    V start;
    std::memcpy(&start, starts + lane, sizeof(start));
    for (size_t first = 0; first != kBlockRows<T>; first += 8) {
      std::array<V, 8> rows;
#pragma clang loop unroll(full)
      for (size_t i = 0; i != rows.size(); ++i) {
        std::memcpy(&rows[i], lanes + (first + i) * kBlockLanes<T> + lane,
                    sizeof(rows[i]));
        rows[i] += start;
      }
      TransposeUnits<std::min<size_t>(rows.size(), kUnitBytes / sizeof(T))>(
        rows);
      StoreLaneRows(rows, out + lane * kBlockRows<T> + first);
    }
  }
}

template<typename T, BlockLevel kLevel>
struct Kernels;

template<typename T>
struct Kernels<T, BlockLevel::Baseline> {
  static constexpr size_t kBytes = sizeof(simd::U8x32);

  template<unsigned W>
  static void Pack(const T* in, byte_type* out, T base) noexcept {
    PackLanes<T, W, kBytes>(in, out, base);
  }

  template<unsigned W>
  static void Unpack(const byte_type* in, T* out, T base) noexcept {
    UnpackLanes<T, W, kBytes>(in, out, base);
  }

  template<unsigned W>
  static void Sum(const byte_type* in, T* sums, T least, T first,
                  T* starts) noexcept {
    SumLanes<T, W, kBytes>(in, sums, least, first, starts);
  }

  static void Order(const T* sums, const T* starts, T* out) noexcept {
    OrderLanes<T, kBytes>(sums, starts, out);
  }
};

#if defined(__x86_64__)
template<typename T>
struct Kernels<T, BlockLevel::Avx512> {
  static constexpr size_t kBytes = sizeof(simd::U8x64);

  template<unsigned W>
  IRS_TARGET_AVX512_VBMI2 static void Pack(const T* in, byte_type* out,
                                           T base) noexcept {
    PackLanes<T, W, kBytes>(in, out, base);
  }

  template<unsigned W>
  IRS_TARGET_AVX512_VBMI2 static void Unpack(const byte_type* in, T* out,
                                             T base) noexcept {
    UnpackLanes<T, W, kBytes>(in, out, base);
  }

  template<unsigned W>
  IRS_TARGET_AVX512_VBMI2 static void Sum(const byte_type* in, T* sums, T least,
                                          T first, T* starts) noexcept {
    SumLanes<T, W, kBytes>(in, sums, least, first, starts);
  }

  IRS_TARGET_AVX512_VBMI2 static void Order(const T* sums, const T* starts,
                                            T* out) noexcept {
    OrderLanes<T, kBytes>(sums, starts, out);
  }
};
#endif

template<typename T, BlockLevel kLevel>
inline constexpr auto kKernels =
  []<unsigned... W>(std::integer_sequence<unsigned, W...>) {
    using Level = Kernels<T, kLevel>;
    return BlockKernels<T>{
      .pack = {&Level::template Pack<W>...},
      .unpack = {&Level::template Unpack<W>...},
      .sum = {&Level::template Sum<W>...},
      .order = &Level::Order,
    };
  }(std::make_integer_sequence<unsigned, kBlockRows<T> + 1>{});

template<typename T>
const BlockKernels<T>& BlockKernelsOf(BlockLevel level) noexcept {
#if defined(__x86_64__)
  if (level == BlockLevel::Avx512) {
    return kKernels<T, BlockLevel::Avx512>;
  }
#endif
  return kKernels<T, BlockLevel::Baseline>;
}

template<typename T>
void PackStream(T (&offsets)[kBlockValues], size_t values, unsigned bits,
                byte_type* out) noexcept {
  SDB_ASSERT(values < kBlockValues);
  const size_t whole = values / kGroup * kGroup;
  duckdb::bitpacking::Pack<T>(offsets, out, bits, whole);
  if (whole != values) {
    std::fill_n(offsets + values, whole + kGroup - values, T{0});
    byte_type packed[kGroup * sizeof(T)];
    duckdb::bitpacking::Pack<T>(offsets + whole, packed, bits, kGroup);
    std::memcpy(out + PackedBytes(whole, bits), packed,
                PackedBytes(values - whole, bits));
  }
}

template<typename T>
void PackBlock(const T* in, size_t values, unsigned bits, T base,
               byte_type* out) noexcept {
  SDB_ASSERT(values <= kBlockValues && bits <= kBlockRows<T>);
  if (bits == 0) {
    return;
  }
  if (values == kBlockValues) {
    kBestBlockKernels<T>.pack[bits](in, out, base);
    return;
  }
  T offsets[kBlockValues];
  for (size_t i = 0; i != values; ++i) {
    offsets[i] = static_cast<T>(in[i] - base);
  }
  PackStream(offsets, values, bits, out);
}

template<typename T>
void UnpackBlock(const byte_type* in, size_t values, unsigned bits, T base,
                 T* out) noexcept {
  SDB_ASSERT(values <= kBlockValues && bits <= kBlockRows<T>);
  if (values == kBlockValues) {
    kBestBlockKernels<T>.unpack[bits](in, out, base);
  } else {
    duckdb::bitpacking::UnpackValues(in, 0, out, values, bits, base);
  }
}

template<typename T>
void PackSteps(const T* in, size_t values, unsigned bits, T least,
               byte_type* out) noexcept {
  SDB_ASSERT(values != 0 && values <= kBlockValues && bits <= kBlockRows<T>);
  if (bits == 0) {
    return;
  }
  T steps[kBlockValues];
  steps[0] = 0;
  for (size_t i = 1; i != values; ++i) {
    steps[i] = static_cast<T>(in[i] - in[i - 1] - least);
  }
  if (values != kBlockValues) {
    PackStream(steps, values, bits, out);
    return;
  }
  T lanes[kBlockValues];
  for (size_t lane = 0; lane != kBlockLanes<T>; ++lane) {
    for (size_t row = 0; row != kBlockRows<T>; ++row) {
      lanes[row * kBlockLanes<T> + lane] = steps[lane * kBlockRows<T> + row];
    }
  }
  kBestBlockKernels<T>.pack[bits](lanes, out, 0);
}

template<typename T>
void SumSteps(const byte_type* in, unsigned bits, T first, T least,
              StepLanes<T>& lanes) noexcept {
  SDB_ASSERT(bits <= kBlockRows<T>);
  kBestBlockKernels<T>.sum[bits](in, lanes.sums.data(), least, first,
                                 lanes.starts.data());
}

template<typename T>
void UnpackSteps(const byte_type* in, size_t values, unsigned bits, T first,
                 T least, T* out) noexcept {
  SDB_ASSERT(values != 0 && values <= kBlockValues && bits <= kBlockRows<T>);
  if (bits == 0) {
    for (size_t i = 0; i != values; ++i) {
      out[i] = static_cast<T>(first + static_cast<T>(i) * least);
    }
    return;
  }
  if (values != kBlockValues) {
    duckdb::bitpacking::UnpackValues(in, 0, out, values, bits);
    PrefixSum<T, T, true>(reinterpret_cast<const uint8_t*>(out), values,
                          static_cast<T>(first - least), least, out);
    return;
  }
  StepLanes<T> lanes;
  SumSteps(in, bits, first, least, lanes);
  kBestBlockKernels<T>.order(lanes.sums.data(), lanes.starts.data(), out);
}

}  // namespace irs::bitpack
