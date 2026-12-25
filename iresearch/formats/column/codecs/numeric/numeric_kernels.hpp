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
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iresearch/common/helper.hpp>
#include <iresearch/common/vector_size.hpp>
#include <limits>
#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/bitpack.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/prefix_sum.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"

namespace irs::codecs::numeric {

template<size_t W>
using Bits = std::conditional_t<
  W == 1, uint8_t,
  std::conditional_t<W == 2, uint16_t,
                     std::conditional_t<W == 4, uint32_t, uint64_t>>>;

template<typename U>
constexpr uint8_t BytesFor(U max) noexcept {
  if (max <= 0xFF) {
    return 1;
  }
  if (max <= 0xFFFF) {
    return 2;
  }
  if (static_cast<uint64_t>(max) <= 0xFFFFFFFFULL) {
    return 4;
  }
  return 8;
}

template<size_t kMax>
consteval auto StoredWidths() noexcept {
  std::array<uint8_t, std::bit_width(kMax)> widths{};
  for (size_t i = 0; i != widths.size(); ++i) {
    widths[i] = static_cast<uint8_t>(size_t{1} << i);
  }
  return widths;
}

template<size_t kMax>
struct StoredAxis : ArrayAxis<StoredWidths<kMax>()> {
  template<uint8_t K, typename F>
  IRS_FORCE_INLINE static decltype(auto) Call(F&& f) {
    return std::forward<F>(f).template operator()<Bits<K>>();
  }
};

template<typename S, typename F>
void NarrowAs(size_t n, uint8_t* out, F value) noexcept {
  for (size_t i = 0; i < n; ++i) {
    duckdb::Store(static_cast<S>(value(i)), out + i * sizeof(S));
  }
}

template<size_t kMax, typename F>
void Narrow(size_t n, uint8_t stored, uint8_t* out, F value) noexcept {
  Resolve<StoredAxis<kMax>>(
    stored, [&]<typename S>() IRS_FORCE_INLINE { NarrowAs<S>(n, out, value); });
}

template<typename U, typename S>
void WidenAs(const uint8_t* in, size_t n, U* out) noexcept {
  for (size_t i = 0; i < n; ++i) {
    out[i] = static_cast<U>(duckdb::Load<S>(in + i * sizeof(S)));
  }
}

template<typename U>
void Widen(const uint8_t* in, size_t n, uint8_t stored, U* out) noexcept {
  Resolve<StoredAxis<sizeof(U)>>(
    stored, [&]<typename S>() IRS_FORCE_INLINE { WidenAs<U, S>(in, n, out); });
}

inline uint64_t ShuffledItem(const uint8_t* in, size_t n, uint8_t stored,
                             size_t at) noexcept {
  uint64_t v = 0;
  for (uint8_t b = 0; b < stored; ++b) {
    v |= uint64_t{in[b * n + at]} << (8 * b);
  }
  return v;
}

inline uint64_t ShuffledSum(const uint8_t* in, size_t n, uint8_t stored,
                            size_t begin, size_t end) noexcept {
  uint64_t sum = 0;
  for (uint8_t b = 0; b < stored; ++b) {
    const auto* lane = in + b * n;
    uint64_t bytes = 0;
    for (size_t i = begin; i < end; ++i) {
      bytes += lane[i];
    }
    sum += bytes << (8 * b);
  }
  return sum;
}

using simd::U8x16;

template<size_t N>
using U8x16s = std::array<U8x16, N>;

inline U8x16 EvenBytes(U8x16 a, U8x16 b) noexcept {
  return simd::Shuffle<0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28,
                       30>(a, b);
}

inline U8x16 OddBytes(U8x16 a, U8x16 b) noexcept {
  return simd::Shuffle<1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21, 23, 25, 27, 29,
                       31>(a, b);
}

template<size_t kStored>
IRS_FORCE_INLINE U8x16s<kStored> ShuffleItems(
  const U8x16s<kStored>& items) noexcept {
  if constexpr (kStored == 1) {
    return items;
  } else {
    constexpr size_t kHalf = kStored / 2;
    U8x16s<kHalf> even;
    U8x16s<kHalf> odd;
    for (size_t k = 0; k < kHalf; ++k) {
      even[k] = EvenBytes(items[2 * k], items[2 * k + 1]);
      odd[k] = OddBytes(items[2 * k], items[2 * k + 1]);
    }
    even = ShuffleItems<kHalf>(even);
    odd = ShuffleItems<kHalf>(odd);
    U8x16s<kStored> lanes;
    for (size_t k = 0; k < kHalf; ++k) {
      lanes[2 * k] = even[k];
      lanes[2 * k + 1] = odd[k];
    }
    return lanes;
  }
}

template<size_t kStored>
size_t ShuffleAs(const uint8_t* in, size_t n, uint8_t* out) noexcept {
  size_t i = 0;
  for (; i + 16 <= n; i += 16) {
    U8x16s<kStored> items;
    std::memcpy(&items, in + kStored * i, sizeof(items));
    const auto lanes = ShuffleItems<kStored>(items);
    for (size_t b = 0; b < kStored; ++b) {
      std::memcpy(out + b * n + i, &lanes[b], sizeof(U8x16));
    }
  }
  return i;
}

inline void Shuffle(const uint8_t* in, size_t n, uint8_t stored,
                    uint8_t* out) noexcept {
  const size_t done =
    Resolve<StoredAxis<8>>(stored, [&]<typename S>() IRS_FORCE_INLINE {
      return ShuffleAs<sizeof(S)>(in, n, out);
    });
  for (size_t i = done; i < n; ++i) {
    for (uint8_t b = 0; b < stored; ++b) {
      out[b * n + i] = in[i * stored + b];
    }
  }
}

template<size_t kStored>
IRS_FORCE_INLINE U8x16s<kStored> UnshuffledItems(const uint8_t* in, size_t n,
                                                 size_t i) noexcept {
  if constexpr (kStored == 1) {
    U8x16s<1> items;
    std::memcpy(&items, in + i, sizeof(items));
    return items;
  } else {
    constexpr size_t kHalf = kStored / 2;
    using Unit = Bits<kHalf>;
    const auto low = UnshuffledItems<kHalf>(in, n, i);
    const auto high = UnshuffledItems<kHalf>(in + kHalf * n, n, i);
    U8x16s<kStored> items;
    for (size_t k = 0; k < kHalf; ++k) {
      items[2 * k] = simd::ZipInHalves<Unit, false>(low[k], high[k]);
      items[2 * k + 1] = simd::ZipInHalves<Unit, true>(low[k], high[k]);
    }
    return items;
  }
}

template<size_t kStored>
size_t UnshuffleAs(const uint8_t* in, size_t n, uint8_t* out) noexcept {
  size_t i = 0;
  for (; i + 16 <= n; i += 16) {
    const auto items = UnshuffledItems<kStored>(in, n, i);
    std::memcpy(out + kStored * i, &items, sizeof(items));
  }
  return i;
}

inline void Unshuffle(const uint8_t* in, size_t n, uint8_t stored,
                      uint8_t* out) noexcept {
  const size_t done =
    Resolve<StoredAxis<8>>(stored, [&]<typename S>() IRS_FORCE_INLINE {
      return UnshuffleAs<sizeof(S)>(in, n, out);
    });
  for (uint8_t b = 0; b < stored; ++b) {
    const auto* lane = in + b * n;
    for (size_t i = done; i < n; ++i) {
      out[i * stored + b] = lane[i];
    }
  }
}

template<typename U, typename S>
void WidenAddAs(const uint8_t* in, size_t n, U base, U* out) noexcept {
  for (size_t i = 0; i < n; ++i) {
    out[i] = static_cast<U>(
      static_cast<U>(duckdb::Load<S>(in + i * sizeof(S))) + base);
  }
}

template<typename U>
void WidenAdd(const uint8_t* in, size_t n, uint8_t stored, U base,
              U* out) noexcept {
  Resolve<StoredAxis<sizeof(U)>>(stored, [&]<typename S>() IRS_FORCE_INLINE {
    WidenAddAs<U, S>(in, n, base, out);
  });
}

template<typename U, typename S>
size_t UnshuffleWidenAddAs(const uint8_t* in, size_t n, U base,
                           U* out) noexcept {
  using Stored = simd::Vec<S, 16 / sizeof(S)>;
  using Wide = simd::Vec<U, 16 / sizeof(S)>;
  size_t i = 0;
  for (; i + 16 <= n; i += 16) {
    const auto items = UnshuffledItems<sizeof(S)>(in, n, i);
    for (size_t k = 0; k < sizeof(S); ++k) {
      const Wide wide =
        __builtin_convertvector(std::bit_cast<Stored>(items[k]), Wide) + base;
      std::memcpy(out + i + k * (16 / sizeof(S)), &wide, sizeof(wide));
    }
  }
  return i;
}

template<typename U>
void UnshuffleWidenAdd(const uint8_t* in, size_t n, uint8_t stored, U base,
                       U* out) noexcept {
  SDB_ASSERT(stored < sizeof(U));
  const size_t done = Resolve<StoredAxis<sizeof(U) / 2>>(
    stored, [&]<typename S>() IRS_FORCE_INLINE {
      return UnshuffleWidenAddAs<U, S>(in, n, base, out);
    });
  for (size_t i = done; i < n; ++i) {
    out[i] =
      static_cast<U>(static_cast<U>(ShuffledItem(in, n, stored, i)) + base);
  }
}

template<typename U>
size_t LocateChangesLanes(const U* values, size_t n, uint32_t first,
                          U* out_values, uint32_t* out_rows,
                          uint32_t& run) noexcept {
  static_assert(sizeof(U) == 4 || sizeof(U) == 8);
  constexpr auto kN = static_cast<uint32_t>(kLaneCount<U>);
  auto rows = simd::U32x8{1, 2, 3, 4, 5, 6, 7, 8} + first;
  size_t i = 1;
  for (; i + kN <= n; i += kN) {
    const auto now = simd::Load<Lanes<U>>(values + i);
    const uint32_t changed =
      simd::MoveMask(now != simd::Load<Lanes<U>>(values + i - 1));
    CompressStore(out_values + run, now, changed);
    run += CompressStore(out_rows + run, rows, changed);
    rows += kN;
  }
  return i;
}

template<bool kWrite, typename U>
U WidenPrefixSum(const uint8_t* in, size_t n, uint8_t stored, U acc, U offset,
                 U* out) noexcept {
  return Resolve<StoredAxis<sizeof(U)>>(
    stored, [&]<typename S>() IRS_FORCE_INLINE {
      return PrefixSum<U, S, kWrite>(in, n, acc, offset, out);
    });
}

inline constexpr uint64_t kBrokenRuns = std::numeric_limits<uint64_t>::max();

struct RunEnds {
  uint64_t total = 0;
  uint32_t shortest = 0;
};

template<typename S>
size_t PrefixRunEndsLanes(const uint8_t* in, size_t n, uint32_t* out,
                          uint32_t& acc, uint32_t& shortest,
                          uint32_t& longest) noexcept {
  using Lengths = Lanes<uint32_t>;
  Lengths carry{};
  Lengths low = ~Lengths{};
  Lengths high{};
  size_t i = 0;
  for (; i + kLaneCount<uint32_t> <= n; i += kLaneCount<uint32_t>) {
    auto ends = ConvertLanes<uint32_t, S>(in + i * sizeof(S));
    low = __builtin_elementwise_min(low, ends);
    high = __builtin_elementwise_max(high, ends);
    simd::ScanCarry(ends, carry);
    simd::Store(out + i, ends);
  }
  shortest = __builtin_reduce_min(low);
  longest = __builtin_reduce_max(high);
  acc = carry[0];
  return i;
}

template<typename S>
RunEnds PrefixRunEndsAs(const uint8_t* in, size_t n, uint32_t* out) noexcept {
  uint32_t acc = 0;
  uint32_t shortest = std::numeric_limits<uint32_t>::max();
  uint32_t longest = 0;
  size_t i = PrefixRunEndsLanes<S>(in, n, out, acc, shortest, longest);
  for (; i < n; ++i) {
    const auto length =
      static_cast<uint32_t>(duckdb::Load<S>(in + i * sizeof(S)));
    shortest = std::min(shortest, length);
    longest = std::max(longest, length);
    acc += length;
    out[i] = acc;
  }
  if (n == 0) {
    return {};
  }
  if (uint64_t{longest} * n > std::numeric_limits<uint32_t>::max()) {
    for (size_t k = 1; k < n; ++k) {
      if (out[k] <= out[k - 1]) {
        return {.total = kBrokenRuns, .shortest = shortest};
      }
    }
  }
  return {.total = acc, .shortest = shortest};
}

inline RunEnds PrefixRunEnds(const uint8_t* in, size_t n, uint8_t width,
                             uint32_t* out) noexcept {
  return Resolve<StoredAxis<sizeof(uint32_t)>>(
    width, [&]<typename S>()
             IRS_FORCE_INLINE { return PrefixRunEndsAs<S>(in, n, out); });
}

template<typename U>
using WideWord = std::conditional_t<(sizeof(U) < 4), uint32_t, U>;

template<typename U>
U OddInverse(U odd) noexcept {
  using W = WideWord<U>;
  W inverse = odd;
  for (int i = 0; i < 5; ++i) {
    inverse = static_cast<W>(inverse * static_cast<W>(2 - odd * inverse));
  }
  return static_cast<U>(inverse);
}

template<bool kSigned, typename U>
void DivideExact(const U* in, size_t n, U divisor, U* out) noexcept {
  using S = std::make_signed_t<U>;
  using W = WideWord<U>;
  const auto shift = std::countr_zero(divisor);
  const W inverse = OddInverse(static_cast<U>(divisor >> shift));
  for (size_t i = 0; i < n; ++i) {
    U x;
    if constexpr (kSigned) {
      x = static_cast<U>(static_cast<S>(in[i]) >> shift);
    } else {
      x = static_cast<U>(in[i] >> shift);
    }
    out[i] = static_cast<U>(static_cast<W>(x) * inverse);
  }
}

template<typename U>
void MultiplyBy(U* v, size_t n, U factor) noexcept {
  using W = WideWord<U>;
  for (size_t i = 0; i < n; ++i) {
    v[i] = static_cast<U>(static_cast<W>(v[i]) * static_cast<W>(factor));
  }
}

inline constexpr size_t kRunPad = 8;

inline constexpr auto kRunPicks = [] {
  std::array<uint64_t, 256> picks{};
  for (uint32_t ended = 0; ended < picks.size(); ++ended) {
    uint64_t run = 0;
    for (uint32_t row = 0; row < 8; ++row) {
      picks[ended] |= run << (8 * row);
      run += (ended >> row) & 1;
    }
  }
  return picks;
}();

inline constexpr auto kRunWordPicks = [] {
  std::array<std::array<uint8_t, 16>, 256> picks{};
  for (uint32_t ended = 0; ended < picks.size(); ++ended) {
    uint8_t run = 0;
    for (uint32_t row = 0; row < 8; ++row) {
      picks[ended][2 * row] = static_cast<uint8_t>(2 * run);
      picks[ended][2 * row + 1] = static_cast<uint8_t>(2 * run + 1);
      run += (ended >> row) & 1;
    }
  }
  return picks;
}();

inline constexpr auto kRunWidePicks = [] {
  std::array<uint64_t, 16> picks{};
  for (uint32_t ended = 0; ended < picks.size(); ++ended) {
    uint64_t run = 0;
    for (uint32_t row = 0; row < 4; ++row) {
      picks[ended] |= (2 * run) << (16 * row);
      picks[ended] |= (2 * run + 1) << (16 * row + 8);
      run += (ended >> row) & 1;
    }
  }
  return picks;
}();

template<typename U>
IRS_FORCE_INLINE void ExpandRunRows(const U* runs, uint32_t ended,
                                    void* out) noexcept {
  const auto picks = [](const uint64_t& lanes) IRS_FORCE_INLINE {
    return __builtin_convertvector(simd::Load<simd::U8x8>(&lanes), simd::U32x8);
  };
  if constexpr (sizeof(U) == 8) {
    const auto low = ended & 15;
    simd::Store(out, simd::Permute(simd::Load<simd::U32x8>(runs),
                                   picks(kRunWidePicks[low])));
    simd::Store(
      static_cast<simd::U32x8*>(out) + 1,
      simd::Permute(simd::Load<simd::U32x8>(runs + std::popcount(low)),
                    picks(kRunWidePicks[ended >> 4])));
  } else if constexpr (sizeof(U) == 4) {
    simd::Store(out, simd::Permute(simd::Load<simd::U32x8>(runs),
                                   picks(kRunPicks[ended])));
  } else if constexpr (sizeof(U) == 2) {
    simd::Store(out, simd::Lookup16(
                       simd::Load<simd::U8x16>(runs),
                       simd::Load<simd::U8x16>(kRunWordPicks[ended].data())));
  } else {
    simd::U8x16 bytes{};
    simd::U8x16 index{};
    std::memcpy(&bytes, runs, sizeof(uint64_t));
    std::memcpy(&index, &kRunPicks[ended], sizeof(uint64_t));
    const auto picked = simd::Lookup16(bytes, index);
    std::memcpy(out, &picked, sizeof(uint64_t));
  }
}

template<typename U, typename T>
void ExpandMarkedRuns(const uint8_t* ended, const U* runs, size_t rows,
                      T* out) noexcept {
  size_t i = 0;
  for (; i + 16 <= rows; i += 16) {
    const uint32_t mask =
      simd::MoveMask(simd::Load<simd::I8x16>(ended + i) < 0);
    const auto low = mask & 0xFF;
    const auto* next = runs + std::popcount(low);
    ExpandRunRows(runs, low, out + i);
    ExpandRunRows(next, mask >> 8, out + i + 8);
    runs = next + std::popcount(mask >> 8);
  }
  if (i + 8 <= rows) {
    simd::I8x16 marks{};
    std::memcpy(&marks, ended + i, sizeof(uint64_t));
    const uint32_t mask = simd::MoveMask(marks < 0);
    ExpandRunRows(runs, mask, out + i);
    runs += std::popcount(mask);
    i += 8;
  }
  for (; i < rows; ++i) {
    out[i] = std::bit_cast<T>(*runs);
    runs += ended[i] & 1;
  }
}

template<typename U, typename T>
uint32_t ExpandRuns(std::span<const uint32_t> ends, const U* values,
                    uint32_t run, uint32_t row, uint64_t count,
                    T* out) noexcept {
  SDB_ASSERT(count == 0 || row + count <= ends.back());
  constexpr uint32_t kMarks = 4;
  uint8_t ended[STANDARD_VECTOR_SIZE + 1];
  while (count != 0) {
    const auto rows =
      static_cast<uint32_t>(std::min<uint64_t>(count, STANDARD_VECTOR_SIZE));
    const auto stop = row + rows;
    std::memset(ended, 0, rows);
    auto next = run;
    for (; next + kMarks <= ends.size() && ends[next + kMarks - 1] < stop;
         next += kMarks) {
      for (uint32_t k = 0; k < kMarks; ++k) {
        ended[ends[next + k] - row - 1] = 0xFF;
      }
    }
    for (uint32_t k = 1; k < kMarks; ++k) {
      const auto end = ends[next];
      const bool inside = end < stop;
      ended[inside ? end - row - 1 : rows] = 0xFF;
      next += inside;
    }
    ExpandMarkedRuns(ended, values + run, rows, out);
    run = next + (ends[next] == stop);
    row = stop;
    out += rows;
    count -= rows;
  }
  return run;
}

inline constexpr size_t kBlockValues = 1024;

template<typename U>
using LaneWord = std::conditional_t<sizeof(U) == 8, uint64_t, uint32_t>;

template<typename U>
inline constexpr unsigned kLanes = 1024 / (8 * sizeof(LaneWord<U>));

template<typename U>
inline constexpr unsigned kMaxBits = 8 * sizeof(U);

constexpr size_t PackedBytes(unsigned bits) noexcept {
  return kBlockValues / 8 * bits;
}

template<typename U>
constexpr size_t PackedBytes(unsigned bits, size_t values) noexcept {
  constexpr size_t kWordBits = 8 * sizeof(LaneWord<U>);
  const size_t rows = (values + kLanes<U> - 1) / kLanes<U>;
  return (rows * bits + kWordBits - 1) / kWordBits * (kBlockValues / 8);
}

template<typename U>
using LaneRow = bitpack::Row<LaneWord<U>, kLanes<U>>;

inline constexpr size_t kUnrolledVectors = 64;

template<typename U, size_t kVector>
inline constexpr size_t kStepLanes =
  std::min<size_t>(kLanes<U>, kUnrolledVectors / (8 * sizeof(LaneWord<U>)) *
                                kVector / sizeof(LaneWord<U>));

template<typename U, unsigned W, size_t kVector>
inline constexpr size_t kUnpackLanes =
  sizeof(U) == sizeof(uint8_t) ? kLanes<U>
  : sizeof(U) == sizeof(uint64_t) && W <= 32
    ? std::max(kStepLanes<U, kVector>, ABSL_CACHELINE_SIZE / sizeof(U))
    : kStepLanes<U, kVector>;

template<typename U>
inline constexpr unsigned kStackRows = sizeof(LaneWord<U>) / sizeof(U);

template<typename U>
inline constexpr unsigned kStacks = kBlockValues / kLanes<U> / kStackRows<U>;

template<typename U, unsigned W, size_t kVector>
IRS_FORCE_INLINE void PackLaneRows(const U* IRS_RESTRICT in,
                                   LaneWord<U>* IRS_RESTRICT out,
                                   U base) noexcept {
  constexpr size_t kChunk = kStepLanes<U, kVector>;
  using Row = bitpack::Row<LaneWord<U>, kChunk>;
  for (size_t lane = 0; lane != kLanes<U>; lane += kChunk) {
    bitpack::PackRows<LaneWord<U>, kChunk, W, sizeof(LaneRow<U>)>(
      reinterpret_cast<byte_type*>(out + lane),
      [&]<unsigned J>(Row& row) IRS_FORCE_INLINE {
        std::memcpy(&row, in + J * kLanes<U> + lane, sizeof(row));
        row -= base;
      });
  }
}

template<unsigned W, typename U>
IRS_FORCE_INLINE simd::U32x8 JoinStack(const bitpack::Lanes<U>& rows) noexcept {
  if constexpr (W == kMaxBits<U>) {
    return std::bit_cast<simd::U32x8>(rows);
  } else if constexpr (sizeof(U) == 1) {
    return simd::JoinFields<2 * W>(simd::JoinFields<W>(rows));
  } else {
    return simd::JoinFields<W>(rows);
  }
}

template<typename U>
consteval size_t ZippedPlace(size_t lane) noexcept {
  constexpr size_t kPart = 4;
  constexpr size_t kHalf = 16 / sizeof(U);
  const size_t zipped = lane / (2 * kHalf) * (kHalf / kPart);
  const size_t half = lane / kHalf % 2;
  return (zipped + lane % kHalf / kPart) * 2 * kPart + half * kPart +
         lane % kPart;
}

template<typename U, unsigned W>
IRS_FORCE_INLINE void PackStacks(const U* IRS_RESTRICT in,
                                 LaneWord<U>* IRS_RESTRICT out,
                                 U base) noexcept {
  using Rows = bitpack::Lanes<U>;
  using Stack = LaneRow<U>;
  constexpr unsigned kRows = kStackRows<U>;
  bitpack::PackRows<LaneWord<U>, kLanes<U>, kRows * W, sizeof(Stack),
                    kStacks<U>>(
    reinterpret_cast<byte_type*>(out),
    [&]<unsigned J>(Stack& stack) IRS_FORCE_INLINE {
      std::array<Rows, 4> rows;
      for (size_t i = 0; i != rows.size(); ++i) {
        rows[i] = simd::Load<Rows>(in + J * kRows * kLanes<U> +
                                   i * bitpack::kLaneCount<U>) -
                  base;
      }
      if constexpr (kRows == 4) {
        rows = {simd::ZipInHalves<U, false>(rows[0], rows[1]),
                simd::ZipInHalves<U, true>(rows[0], rows[1]),
                simd::ZipInHalves<U, false>(rows[2], rows[3]),
                simd::ZipInHalves<U, true>(rows[2], rows[3])};
      }
      const std::array<simd::U32x8, 4> words = {
        JoinStack<W, U>(simd::ZipInHalves<uint16_t, false>(rows[0], rows[2])),
        JoinStack<W, U>(simd::ZipInHalves<uint16_t, true>(rows[0], rows[2])),
        JoinStack<W, U>(simd::ZipInHalves<uint16_t, false>(rows[1], rows[3])),
        JoinStack<W, U>(simd::ZipInHalves<uint16_t, true>(rows[1], rows[3]))};
      std::memcpy(&stack, &words, sizeof(stack));
    },
    [](byte_type* to, const Stack& stack) IRS_FORCE_INLINE {
      [&]<size_t... L>(std::index_sequence<L...>) IRS_FORCE_INLINE {
        const Stack lanes =
          __builtin_shufflevector(stack, stack, ZippedPlace<U>(L)...);
        simd::Store(to, lanes);
      }(std::make_index_sequence<kLanes<U>>{});
    });
}

template<typename U, unsigned W>
inline constexpr bool kPacked = 0 < W && W < kMaxBits<LaneWord<U>>;

template<typename U, typename Map>
IRS_FORCE_INLINE void MapWholeBlock(const U* IRS_RESTRICT in,
                                    U* IRS_RESTRICT out, Map&& map) noexcept {
  constexpr size_t kCount = sizeof(simd::U8x32) / sizeof(U);
#pragma clang loop unroll_count(16)
  for (size_t i = 0; i != kBlockValues; i += kCount) {
    simd::Store(out + i, map(simd::Load<simd::Vec<U, kCount>>(in + i)));
  }
}

template<typename U, unsigned W>
void PackBlock(const U* IRS_RESTRICT in, LaneWord<U>* IRS_RESTRICT out,
               U base) noexcept {
  if constexpr (W == 0) {
  } else if constexpr (!kPacked<U, W>) {
    MapWholeBlock(in, out,
                  [&](const auto& v) IRS_FORCE_INLINE { return v - base; });
  } else if constexpr (kStackRows<U> > 1) {
    PackStacks<U, W>(in, out, base);
  } else {
    PackLaneRows<U, W, sizeof(simd::U32x8)>(in, out, base);
  }
}

#if defined(__x86_64__)
template<typename U, unsigned W>
IRS_TARGET_AVX512 void PackBlockAvx512(const U* IRS_RESTRICT in,
                                       LaneWord<U>* IRS_RESTRICT out,
                                       U base) noexcept {
  PackLaneRows<U, W, sizeof(simd::U32x16)>(in, out, base);
}

template<typename U>
using WideRows = std::array<bitpack::WideLanes<U>, 2>;

template<unsigned W, typename U>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 simd::U32x16 JoinWideStack(
  const bitpack::WideLanes<U>& rows) noexcept {
  if constexpr (W == kMaxBits<U>) {
    return __builtin_bit_cast(simd::U32x16, rows);
  } else if constexpr (sizeof(U) == 1) {
    return bitpack::JoinWideFields<2 * W>(bitpack::JoinWideFields<W>(rows));
  } else {
    return bitpack::JoinWideFields<W>(rows);
  }
}

template<typename U, unsigned W>
IRS_TARGET_AVX512_VBMI2 void PackWideStacks(const U* IRS_RESTRICT in,
                                            LaneWord<U>* IRS_RESTRICT out,
                                            U base) noexcept {
  using Stack = LaneRow<U>;
  constexpr unsigned kRows = kStackRows<U>;
  constexpr size_t kCount = bitpack::kLaneCount<U, bitpack::kWideBytes>;
  std::array<Stack, kStacks<U>> stacks;
  for (size_t j = 0; j != stacks.size(); ++j) {
    WideRows<U> rows;
    std::memcpy(&rows, in + j * kRows * kLanes<U>, sizeof(rows));
    rows[0] -= base;
    rows[1] -= base;
    const auto join =
      [&]<size_t kHalf>() IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
        return [&]<size_t... E>(std::index_sequence<E...>)
                 IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
                   return JoinWideStack<W, U>(__builtin_shufflevector(
                     rows[0], rows[1],
                     (E % kRows * kLanes<U> + kHalf * (kLanes<U> / 2) +
                      E / kRows)...));
                 }(std::make_index_sequence<kCount>{});
      };
    const std::array<simd::U32x16, 2> words = {join.template operator()<0>(),
                                               join.template operator()<1>()};
    std::memcpy(&stacks[j], &words, sizeof(words));
  }
  bitpack::PackRows<LaneWord<U>, kLanes<U>, kRows * W, sizeof(Stack),
                    kStacks<U>>(reinterpret_cast<byte_type*>(out),
                                [&]<unsigned J>(Stack& stack)
                                  IRS_FORCE_INLINE { stack = stacks[J]; });
}
#endif

template<typename U>
using PackBlockKernel = void (*)(const U*, LaneWord<U>*, U) noexcept;

template<typename U, bool kAvx512, uint32_t W>
consteval PackBlockKernel<U> PackBlockOf() noexcept {
#if defined(__x86_64__)
  if constexpr (kAvx512 && kPacked<U, W> && kStackRows<U> > 1) {
    return &PackWideStacks<U, W>;
  } else if constexpr (kAvx512 && kPacked<U, W>) {
    return &PackBlockAvx512<U, W>;
  }
#endif
  return &PackBlock<U, W>;
}

template<typename U, bool kAvx512>
inline constexpr auto kPackBlocksOf =
  []<uint32_t... W>(std::integer_sequence<uint32_t, W...>) {
    return std::array<PackBlockKernel<U>, sizeof...(W)>{
      PackBlockOf<U, kAvx512, W>()...};
  }(std::make_integer_sequence<uint32_t, kMaxBits<U> + 1>{});

template<typename U>
bool PacksWithAvx512() noexcept {
  return kStackRows<U> > 1 ? HasAvx512Vbmi2() : HasAvx512();
}

template<typename U>
inline const PackBlockKernel<U>* const kPackBlocks =
  PacksWithAvx512<U>() ? kPackBlocksOf<U, true>.data()
                       : kPackBlocksOf<U, false>.data();

template<typename U, unsigned W, size_t kVector>
IRS_FORCE_INLINE void UnpackLaneRows(const LaneWord<U>* IRS_RESTRICT in,
                                     U* IRS_RESTRICT out, U base) noexcept {
  constexpr size_t kChunk = kUnpackLanes<U, W, kVector>;
  using Row = bitpack::Row<LaneWord<U>, kChunk>;
  for (size_t lane = 0; lane != kLanes<U>; lane += kChunk) {
    bitpack::UnpackRows<LaneWord<U>, kChunk, W, sizeof(LaneRow<U>)>(
      reinterpret_cast<const byte_type*>(in + lane),
      [&]<unsigned J>(const Row& row) IRS_FORCE_INLINE {
        simd::Store(out + J * kLanes<U> + lane,
                    __builtin_convertvector(row, simd::Vec<U, kChunk>) + base);
      });
  }
}

template<typename U, unsigned W>
void UnpackBlock(const LaneWord<U>* IRS_RESTRICT in, U* IRS_RESTRICT out,
                 U base) noexcept {
  if constexpr (W == 0) {
    std::fill_n(out, kBlockValues, base);
  } else if constexpr (!kPacked<U, W>) {
    MapWholeBlock(in, out,
                  [&](const auto& v) IRS_FORCE_INLINE { return v + base; });
  } else {
    UnpackLaneRows<U, W, sizeof(simd::U32x8)>(in, out, base);
  }
}

#if defined(__x86_64__)
template<typename U, unsigned W>
IRS_TARGET_AVX512_VBMI2 void UnpackBlockAvx512(
  const LaneWord<U>* IRS_RESTRICT in, U* IRS_RESTRICT out, U base) noexcept {
  UnpackLaneRows<U, W, sizeof(simd::U32x16)>(in, out, base);
}

template<typename U, unsigned W>
IRS_TARGET_AVX512_VBMI2 void UnpackWideStacks(
  const LaneWord<U>* IRS_RESTRICT in, U* IRS_RESTRICT out, U base) noexcept {
  using Stack = LaneRow<U>;
  constexpr unsigned kRows = kStackRows<U>;
  constexpr size_t kCount = bitpack::kLaneCount<U, bitpack::kWideBytes>;
  std::array<Stack, kStacks<U>> stacks;
  bitpack::UnpackRows<LaneWord<U>, kLanes<U>, kRows * W, sizeof(Stack),
                      kStacks<U>, false>(
    reinterpret_cast<const byte_type*>(in),
    [&]<unsigned J>(const Stack& stack)
      IRS_FORCE_INLINE { stacks[J] = stack; });
  for (size_t j = 0; j != stacks.size(); ++j) {
    std::array<simd::U8x64, 2> words;
    std::memcpy(&words, &stacks[j], sizeof(words));
    const auto split =
      [&](const simd::U8x64& word) IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
        if constexpr (W == kMaxBits<U>) {
          return __builtin_bit_cast(bitpack::WideLanes<U>, word);
        } else {
          return bitpack::SplitWideGroups<W, U>(word, [](uint32_t k) {
            return k / kRows % 2 * 32 + k % kRows * W;
          });
        }
      };
    const WideRows<U> lanes = {split(words[0]), split(words[1])};
    const auto store =
      [&]<size_t kPart>() IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
        const bitpack::WideLanes<U> rows =
          [&]<size_t... E>(std::index_sequence<E...>)
            IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
              return __builtin_shufflevector(
                lanes[0], lanes[1],
                (E % kLanes<U> * kRows + kPart * (kRows / 2) +
                 E / kLanes<U>)...);
            }(std::make_index_sequence<kCount>{});
        const bitpack::WideLanes<U> values = rows + base;
        simd::Store(out + j * kRows * kLanes<U> + kPart * kCount, values);
      };
    store.template operator()<0>();
    store.template operator()<1>();
  }
}
#endif

template<typename U>
using UnpackBlockKernel = void (*)(const LaneWord<U>*, U*, U) noexcept;

template<typename U, bool kAvx512, uint32_t W>
consteval UnpackBlockKernel<U> UnpackBlockOf() noexcept {
#if defined(__x86_64__)
  if constexpr (kAvx512 && kPacked<U, W> && kStackRows<U> > 1) {
    return &UnpackWideStacks<U, W>;
  } else if constexpr (kAvx512 && kPacked<U, W>) {
    return &UnpackBlockAvx512<U, W>;
  }
#endif
  return &UnpackBlock<U, W>;
}

template<typename U, bool kAvx512>
inline constexpr auto kUnpackBlocksOf =
  []<uint32_t... W>(std::integer_sequence<uint32_t, W...>) {
    return std::array<UnpackBlockKernel<U>, sizeof...(W)>{
      UnpackBlockOf<U, kAvx512, W>()...};
  }(std::make_integer_sequence<uint32_t, kMaxBits<U> + 1>{});

template<typename U>
inline const UnpackBlockKernel<U>* const kUnpackBlocks =
  HasAvx512Vbmi2() ? kUnpackBlocksOf<U, true>.data()
                   : kUnpackBlocksOf<U, false>.data();

template<typename U>
IRS_FORCE_INLINE U UnpackValue(const uint8_t* packed, unsigned bits,
                               uint32_t index, U base) noexcept {
  using Word = LaneWord<U>;
  constexpr unsigned kWordBits = 8 * sizeof(Word);
  if (bits == 0) {
    return base;
  }
  const unsigned bit = index / kLanes<U> * bits;
  const auto* at = packed + (size_t{bit / kWordBits} * kLanes<U> +
                             index % kLanes<U>)*sizeof(Word);
  const unsigned shift = bit % kWordBits;
  const bool split = shift + bits > kWordBits;
  const auto low = duckdb::Load<Word>(at);
  const auto high =
    duckdb::Load<Word>(at + (split ? kLanes<U> * sizeof(Word) : 0));
  const auto carried =
    static_cast<Word>(static_cast<Word>(high << 1) << (kWordBits - 1 - shift));
  const auto v = static_cast<Word>(
    (low >> shift) | (carried & static_cast<Word>(-static_cast<Word>(split))));
  const Word mask =
    bits == kWordBits ? ~Word{0} : static_cast<Word>((Word{1} << bits) - 1);
  return static_cast<U>(static_cast<U>(v & mask) + base);
}

template<typename U>
IRS_FORCE_INLINE void Pack(unsigned bits, const U* IRS_RESTRICT in,
                           LaneWord<U>* IRS_RESTRICT out, U base) noexcept {
  SDB_ASSERT(bits <= kMaxBits<U>);
  if (bits != 0) {
    kPackBlocks<U>[bits](in, out, base);
  }
}

template<typename U>
IRS_FORCE_INLINE void Unpack(unsigned bits, const LaneWord<U>* IRS_RESTRICT in,
                             U* IRS_RESTRICT out, U base) noexcept {
  SDB_ASSERT(bits <= kMaxBits<U>);
  kUnpackBlocks<U>[bits](in, out, base);
}

struct Extension {
  uint64_t base = 0;
  uint64_t scale = 1;
  uint64_t high = 0;
  bool sign_extend = false;
};

inline constexpr unsigned kMostExtendedBits = 32;

template<bool kSignExtend>
IRS_FORCE_INLINE void StoreExtended(uint64_t* out, simd::U64x4 value,
                                    uint64_t high) noexcept {
  const auto highs =
    kSignExtend
      ? std::bit_cast<simd::U64x4>(std::bit_cast<simd::I64x4>(value) < 0)
      : simd::U64x4{} + high;
  simd::Store(out, simd::ZipInHalves<uint64_t, false>(value, highs));
  simd::Store(out + 4, simd::ZipInHalves<uint64_t, true>(value, highs));
}

template<unsigned W, unsigned J, bool kSignExtend>
IRS_FORCE_INLINE void UnpackExtendStep(const uint64_t* IRS_RESTRICT in,
                                       const Extension& extension,
                                       uint64_t* IRS_RESTRICT out) noexcept {
  constexpr unsigned kWordBits = 64;
  constexpr unsigned kBit = J * W;
  constexpr unsigned kWord = kBit / kWordBits;
  constexpr unsigned kShift = kBit % kWordBits;
  constexpr uint64_t kMask = (uint64_t{1} << W) - 1;
  auto v = simd::Load<simd::U64x4>(in + kWord * kLanes<uint64_t>) >> kShift;
  if constexpr (kShift + W > kWordBits) {
    v |= simd::Load<simd::U64x4>(in + (kWord + 1) * kLanes<uint64_t>)
         << (kWordBits - kShift);
  }
  const auto packed = Opaque(simd::Shuffle<0, 2, 1, 3>(v)) & kMask;
  StoreExtended<kSignExtend>(
    out + 2 * J * kLanes<uint64_t>,
    packed * (extension.scale & 0xFFFFFFFF) + extension.base, extension.high);
}

template<unsigned W, bool kSignExtend>
void UnpackExtendBlock(const uint64_t* IRS_RESTRICT in, Extension extension,
                       uint64_t* IRS_RESTRICT out) noexcept {
  constexpr unsigned kRows = kBlockValues / kLanes<uint64_t>;
  constexpr unsigned kHalf = kLanes<uint64_t> / 2;
  for (unsigned l = 0; l < kLanes<uint64_t>; l += kHalf) {
    [&]<unsigned... J>(std::integer_sequence<unsigned, J...>) IRS_FORCE_INLINE {
      ((UnpackExtendStep<W, J, kSignExtend>(in + l, extension, out + 2 * l),
        UnpackExtendStep<W, J, kSignExtend>(in + l + 4, extension,
                                            out + 2 * l + 8)),
       ...);
    }(std::make_integer_sequence<unsigned, kRows>{});
  }
}

consteval auto ExtendedBits() noexcept {
  std::array<unsigned, kMostExtendedBits> bits{};
  for (unsigned i = 0; i != bits.size(); ++i) {
    bits[i] = i + 1;
  }
  return bits;
}

using ExtendedBitsAxis = ArrayAxis<ExtendedBits()>;

inline void UnpackExtend(unsigned bits, const uint64_t* IRS_RESTRICT in,
                         const Extension& extension,
                         uint64_t* IRS_RESTRICT out) noexcept {
  Resolve<BoolAxis>(
    extension.sign_extend, [&]<bool kSignExtend>() IRS_FORCE_INLINE {
      Resolve<ExtendedBitsAxis>(bits, [&]<unsigned kBits>() IRS_FORCE_INLINE {
        UnpackExtendBlock<kBits, kSignExtend>(in, extension, out);
      });
    });
}

}  // namespace irs::codecs::numeric
