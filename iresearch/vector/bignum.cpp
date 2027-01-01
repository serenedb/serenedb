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

#include "iresearch/vector/bignum.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/base/optimization.h>
#include <absl/numeric/int128.h>

#include <algorithm>
#include <bit>
#include <type_traits>
#include <utility>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/math/limbs.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/system/cpu_features.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wpsabi"

namespace duckdb::bignum {
namespace {

namespace limbs = irs::limbs;
namespace simd = irs::simd;

using simd::U8x16;
using simd::U8x32;

template<size_t N>
using Words = std::array<uint64_t, N>;

constexpr uint32_t kInlineBits = 8 * (string_t::INLINE_LENGTH - kHeaderBytes);

constexpr uint32_t MostRankOf(size_t words) {
  return (kPositive | words * sizeof(uint64_t)) << 8 | 0x7F;
}

constexpr size_t WordsFor(uint32_t bits) {
  return std::bit_ceil(bits / size_t{64} + 1);
}

template<size_t... Sizes>
struct SizeAxis : irs::Axis<Sizes...> {
  static constexpr size_t Of(size_t size) { return size; }
};

using WordsAxis = SizeAxis<1, 2, 4, kDivisorWords, kRunWords>;
using DivisorAxis = SizeAxis<1, 2, 4, kDivisorWords>;

constexpr size_t kUsualWords = 4;
constexpr size_t kSumWords = kRunWords / 2;
constexpr size_t kAddendBytes = 7;
constexpr size_t kAddendBits = 8 * kAddendBytes;

template<size_t LaneBytes>
constexpr size_t kMostWords = LaneBytes == kAddendBytes ? kSumWords : kRunWords;

constexpr size_t AddendsFor(uint32_t bits) {
  return bits < 64 ? 1 : std::bit_ceil(irs::math::DivCeil64(bits, kAddendBits));
}

using AddendsAxis =
  SizeAxis<1, 2, 4, kSumWords, AddendsFor(64 * kSumWords - 1)>;

struct ResultAxis : WordsAxis {
  static constexpr size_t Of(uint32_t bits) {
    return std::bit_ceil(irs::math::DivCeil64(bits, 64));
  }
};

template<auto... Keys>
struct CoveringAxis : irs::Axis<Keys...> {
  using Key = irs::Axis<Keys...>::Key;

  static constexpr Key Of(Key value) {
    return *absl::c_lower_bound(irs::Axis<Keys...>::kKeys, value);
  }
};

struct Range {
  uint32_t most_rank;
  uint32_t long_count;
};

struct Run {
  std::span<const bignum_t> values;
  Range range;
  uint32_t most_rank;
  bool has_long;
};

IRS_FORCE_INLINE bignum_t LeftOut() {
  return FromWords(HeadOf(1, ~uint64_t{0}, 0xFF), 0);
}

IRS_FORCE_INLINE uint32_t RankOf(const bignum_t& value) {
  const auto prefix = value.data.GetPrefixIntegerComparable();
  return prefix ^ static_cast<uint32_t>(static_cast<int32_t>(~prefix) >> 31);
}

constexpr uint32_t BitsOf(uint32_t rank) {
  const auto bytes = (rank >> 8) & kMaxBytes;
  return 8 * (bytes - 1) + static_cast<uint32_t>(std::bit_width(rank & 0xFF));
}

IRS_FORCE_INLINE Range RangeOf(const bignum_t* __restrict values,
                               size_t count) {
  uint32_t most_rank = 0;
  uint32_t long_count = 0;
  for (size_t row = 0; row != count; ++row) {
    const auto rank = RankOf(values[row]);
    most_rank = std::max(most_rank, rank);
    long_count += rank > MostRankOf(kUsualWords) ? 1 : 0;
  }
  return {most_rank, long_count};
}

Range RangeOf(std::span<const bignum_t> values) {
  return irs::WithAvx512(
    [&] IRS_FORCE_INLINE { return RangeOf(values.data(), values.size()); });
}

constexpr uint32_t MostRankFor(size_t long_count, size_t count,
                               size_t most_words) {
  constexpr size_t kLongShare = 8;
  return MostRankOf(long_count * kLongShare > count ? most_words : kUsualWords);
}

std::span<const bignum_t> WithoutNulls(std::span<const bignum_t> values,
                                       const ValidityMask& validity,
                                       size_t begin,
                                       std::span<bignum_t, kRunRows> room) {
  if (validity.CheckAllValid(begin + values.size(), begin)) {
    return values;
  }
  for (size_t row = 0; row != values.size(); ++row) {
    room[row] =
      validity.RowIsValidUnsafe(begin + row) ? values[row] : LeftOut();
  }
  return room.first(values.size());
}

std::span<const bignum_t> WithoutLong(std::span<const bignum_t> values,
                                      uint32_t most_rank,
                                      std::span<bignum_t, kRunRows> room) {
  for (size_t row = 0; row != values.size(); ++row) {
    room[row] = RankOf(values[row]) > most_rank ? LeftOut() : values[row];
  }
  return room.first(values.size());
}

Run RunOf(std::span<const bignum_t> values, size_t most_words,
          std::span<bignum_t, kRunRows> room) {
  const auto range = RangeOf(values);
  const auto most_rank =
    MostRankFor(range.long_count, values.size(), most_words);
  if (range.most_rank <= most_rank) {
    return {values, range, most_rank, false};
  }
  const auto rest = WithoutLong(values, most_rank, room);
  return {rest, RangeOf(rest), most_rank, true};
}

void FetchAfter(const void* begin, const void* end) {
  const auto* const next = static_cast<const char*>(end);
  const auto size = next - static_cast<const char*>(begin);
  for (ptrdiff_t offset = 0; offset < size; offset += ABSL_CACHELINE_SIZE) {
    __builtin_prefetch(next + offset);
  }
}

void FetchEntriesAfter(std::span<const bignum_t> values) {
  FetchAfter(values.data(), values.data() + values.size());
}

void FetchTextsAfter(std::span<const bignum_t> values, size_t longest) {
  const auto& first = values.front().data;
  const auto& last = values.back().data;
  if (first.IsInlined() || last.IsInlined()) {
    return;
  }
  const auto* const begin = first.GetPointer();
  const auto* const end = last.GetPointer() + last.GetSize();
  const auto size =
    reinterpret_cast<uintptr_t>(end) - reinterpret_cast<uintptr_t>(begin);
  if (size <= longest * values.size()) {
    FetchAfter(begin, end);
  }
}

IRS_FORCE_INLINE uint64_t WordOf(const bignum_t& value) {
  const auto [head, tail] = std::bit_cast<Words<2>>(value.data);
  const auto sign = ((head >> 39) & 1) - 1;
  const auto payload = (head & uint64_t{0xFF} << 56) | std::byteswap(tail) >> 8;
  const auto shift = (8 * kHeaderBytes - 8 * head) & 63;
  return ((payload ^ sign) >> shift) ^ sign;
}

template<typename V>
IRS_FORCE_INLINE V FlipOf(const bignum_t& value) {
  const auto first = static_cast<int8_t>(*value.data.GetPrefix());
  return std::bit_cast<V>(first - simd::Vec<int8_t, sizeof(V)>{} >= 0);
}

template<size_t LaneBytes>
consteval size_t PayloadByteAt(size_t lane_byte) {
  const auto lane = lane_byte / sizeof(uint64_t);
  const auto byte = lane_byte % sizeof(uint64_t);
  return byte < LaneBytes ? lane * LaneBytes + byte : kMaxBytes;
}

template<size_t LaneBytes>
constexpr size_t kPairBytes = 2 * LaneBytes;

template<size_t LaneBytes>
constexpr size_t BeginOfPair(size_t bytes, size_t pair) {
  const auto end = bytes - std::min(bytes, kPairBytes<LaneBytes> * pair);
  return end - std::min(end, kPairBytes<LaneBytes>);
}

template<size_t LaneBytes>
IRS_FORCE_INLINE U8x16 PairOf(const bignum_t& value, U8x16 flip) {
  constexpr size_t kHalf = sizeof(uint64_t);
  ABSL_CACHELINE_ALIGNED static constexpr auto kBytes = [] {
    std::array<std::array<uint8_t, sizeof(U8x16)>,
               kHeaderBytes + kPairBytes<LaneBytes> + 1>
      bytes{};
    for (size_t size = kHeaderBytes + 1; size != bytes.size(); ++size) {
      const auto payload = size - kHeaderBytes;
      for (size_t i = 0; i != sizeof(U8x16); ++i) {
        const auto at = PayloadByteAt<LaneBytes>(i);
        bytes[size][i] = at >= payload ? 0x80
                         : at < kHalf && payload > kHalf
                           ? sizeof(U8x16) - 1 - at
                           : payload - 1 - at;
      }
    }
    return bytes;
  }();
  const auto size = value.data.GetSize();
  const auto* const data = value.data.GetDataBranchless();
  const auto ends = std::bit_cast<U8x16>(
    simd::U64x2{absl::little_endian::Load64(data + kHeaderBytes),
                absl::little_endian::Load64(data + size - kHalf)});
  return simd::Lookup16(ends ^ flip, simd::Load<U8x16>(kBytes[size].data())) ^
         flip;
}

template<size_t N, size_t LaneBytes>
IRS_FORCE_INLINE simd::Vec<uint64_t, N> PairsOf(const bignum_t& value) {
  constexpr size_t kLeast = kPairBytes<LaneBytes>;
  constexpr size_t kMost =
    std::min(N / 2 * kLeast, sizeof(Words<kMostWords<LaneBytes>>));
  constexpr size_t kBefore = sizeof(U8x16) - kLeast;
  ABSL_CACHELINE_ALIGNED static constexpr auto kLanes = [] {
    std::array<std::array<uint8_t, sizeof(Words<N>)>, kMost - kLeast + 1> lanes;
    for (size_t row = 0; row != lanes.size(); ++row) {
      const auto bytes = kLeast + row;
      for (size_t i = 0; i != sizeof(Words<N>); ++i) {
        const auto at = PayloadByteAt<LaneBytes>(i);
        const auto begin = BeginOfPair<LaneBytes>(bytes, i / sizeof(U8x16));
        lanes[row][i] = at < bytes ? kBefore + bytes - 1 - at - begin : 0x80;
      }
    }
    return lanes;
  }();
  std::array<U8x32, N / 4> parts;
  const size_t size = value.data.GetSize();
  const auto flip = FlipOf<U8x32>(value);
  if (size < kHeaderBytes + kLeast) {
    const auto [low, high] = simd::Halves(flip);
    parts.fill(flip);
    parts[0] = simd::Join(PairOf<LaneBytes>(value, low), high);
    return std::bit_cast<simd::Vec<uint64_t, N>>(parts);
  }
  const auto bytes = size - kHeaderBytes;
  const auto* const first = value.data.GetPointer() + kHeaderBytes - kBefore;
  const auto pair = [&](size_t i) IRS_FORCE_INLINE {
    const auto begin = i + 1 == N / 2 ? 0 : BeginOfPair<LaneBytes>(bytes, i);
    return simd::Load<U8x16>(first + begin);
  };
  const auto* const lanes = kLanes[bytes - kLeast].data();
#pragma clang loop unroll(full)
  for (size_t i = 0; i != parts.size(); ++i) {
    const auto stored = simd::Join(pair(2 * i), pair(2 * i + 1));
    parts[i] = simd::Lookup16PerHalf(
                 stored ^ flip, simd::Load<U8x32>(lanes + sizeof(U8x32) * i)) ^
               flip;
  }
  return std::bit_cast<simd::Vec<uint64_t, N>>(parts);
}

template<size_t N, typename T = uint64_t>
using Lanes = std::conditional_t<N == 1, T, simd::Vec<T, N>>;

template<size_t N, size_t LaneBytes>
IRS_FORCE_INLINE Lanes<N> LanesOf(const bignum_t& value) {
  if constexpr (N == 1) {
    return WordOf(value);
  } else if constexpr (N == 2) {
    return std::bit_cast<Lanes<N>>(
      PairOf<LaneBytes>(value, FlipOf<U8x16>(value)));
  } else {
    return PairsOf<N, LaneBytes>(value);
  }
}

template<size_t N>
IRS_FORCE_INLINE Lanes<N> AddendsOf(const bignum_t& value) {
  const auto lanes = LanesOf<N, kAddendBytes>(value);
  if constexpr (N == 1) {
    return lanes - SignOfTop(lanes);
  } else {
    return lanes - FlipOf<Lanes<N>>(value);
  }
}

template<size_t N, size_t LaneBytes>
IRS_FORCE_INLINE void DecodeRows(const bignum_t* __restrict values,
                                 size_t count, uint64_t* __restrict out) {
#pragma clang loop unroll_count(N == 1 ? 1 : 4)
  for (size_t row = 0; row != count; ++row) {
    if constexpr (LaneBytes == kAddendBytes) {
      simd::Store(out + N * row, AddendsOf<N>(values[row]));
    } else {
      simd::Store(out + N * row, LanesOf<N, LaneBytes>(values[row]));
    }
  }
}

template<size_t LaneBytes>
void DecodeRun(std::span<const bignum_t> values, size_t lanes, uint64_t* out) {
  using Axis =
    std::conditional_t<LaneBytes == kAddendBytes, AddendsAxis, WordsAxis>;
  irs::Resolve<Axis>(lanes, [&]<size_t N>() IRS_FORCE_INLINE {
    if constexpr (N == 1) {
      irs::WithAvx512([&] IRS_FORCE_INLINE {
        DecodeRows<N, LaneBytes>(values.data(), values.size(), out);
      });
    } else {
      FetchTextsAfter(values, kHeaderBytes + N * LaneBytes);
      DecodeRows<N, LaneBytes>(values.data(), values.size(), out);
    }
  });
}

struct Decoded {
  size_t lanes;
  uint32_t bits;
  bool has_long;
};

template<size_t LaneBytes>
Decoded DecodeAll(std::span<const bignum_t> values,
                  const ValidityMask& validity,
                  irs::ScratchVector<uint64_t>& out) {
  std::array<bignum_t, kRunRows> room;
  const auto for_each_run = [&](auto&& f) IRS_FORCE_INLINE {
    for (size_t begin = 0; begin < values.size(); begin += kRunRows) {
      const auto count = std::min(kRunRows, values.size() - begin);
      f(begin,
        WithoutNulls(values.subspan(begin, count), validity, begin, room));
    }
  };
  uint32_t stored_rank = 0;
  size_t long_count = 0;
  for_each_run([&](size_t, std::span<const bignum_t> rows) IRS_FORCE_INLINE {
    FetchEntriesAfter(rows);
    const auto range = RangeOf(rows);
    stored_rank = std::max(stored_rank, range.most_rank);
    long_count += range.long_count;
  });
  const auto most_rank =
    MostRankFor(long_count, values.size(), kMostWords<LaneBytes>);
  const bool has_long = stored_rank > most_rank;
  if (has_long) {
    stored_rank = 0;
    for_each_run([&](size_t, std::span<const bignum_t> rows) IRS_FORCE_INLINE {
      const auto rest = WithoutLong(rows, most_rank, room);
      stored_rank = std::max(stored_rank, RangeOf(rest).most_rank);
    });
  }
  const auto bits = BitsOf(stored_rank);
  const auto lanes =
    LaneBytes == kAddendBytes ? AddendsFor(bits) : WordsFor(bits);
  auto* const numbers = irs::RoomFor(out, lanes * values.size());
  for_each_run(
    [&](size_t begin, std::span<const bignum_t> rows) IRS_FORCE_INLINE {
      DecodeRun<LaneBytes>(has_long ? WithoutLong(rows, most_rank, room) : rows,
                           lanes, numbers + lanes * begin);
    });
  return {lanes, bits, has_long};
}

template<size_t N, typename AddendsAt>
IRS_FORCE_INLINE void SumRows(ArenaAllocator& arena, size_t count, Sum& sum,
                              AddendsAt&& addends_at) {
  static_assert(kRunRows <= size_t{1} << (63 - kAddendBits));
  Lanes<N> low{};
  Lanes<N> high{};
  const auto split = [&](const Lanes<N>& lanes) IRS_FORCE_INLINE {
    low += lanes & 0xFFFFFFFF;
    high +=
      std::bit_cast<Lanes<N>>(std::bit_cast<Lanes<N, int64_t>>(lanes) >> 32);
  };
  if constexpr (N == 1) {
    for (size_t row = 0; row != count; ++row) {
      split(addends_at(row));
    }
  } else {
    for (size_t begin = 0; begin < count; begin += kRunRows) {
      const auto end = std::min(begin + kRunRows, count);
      Lanes<N> even{};
      Lanes<N> odd{};
      auto row = begin;
      for (; row + 2 <= end; row += 2) {
        even += addends_at(row);
        odd += addends_at(row + 1);
      }
      if (row != end) {
        even += addends_at(row);
      }
      split(even + odd);
    }
  }

  constexpr auto kNumberWords =
    irs::math::DivCeil64(std::min(N * kAddendBits, 64 * kSumWords), 64);
  constexpr auto kTotalWords = std::max<size_t>(kNumberWords + 1, 3);
  const auto lows = std::bit_cast<Words<N>>(low);
  const auto highs = std::bit_cast<Words<N>>(high);
  Words<kTotalWords + 1> total;
  auto* const bytes = reinterpret_cast<char*>(total.data());
  absl::int128 carry = 0;
  for (size_t i = 0; kAddendBytes * i < sizeof(Words<kTotalWords>); ++i) {
    if (i < N) {
      carry += (absl::int128{static_cast<int64_t>(highs[i])} << 32) + lows[i];
    }
    absl::little_endian::Store64(bytes + kAddendBytes * i,
                                 absl::Int128Low64(carry));
    carry >>= kAddendBits;
  }
  Sum part;
  if constexpr (kTotalWords == 3) {
    part.small = {total[0], total[1], total[2]};
  } else {
    part.limbs = total.data();
    part.size = kTotalWords;
  }
  part.is_set = true;
  Merge(arena, sum, part);
}

template<size_t N>
IRS_FORCE_INLINE void GatherRows(const uint64_t* __restrict numbers,
                                 std::span<const sel_t> rows,
                                 uint64_t* __restrict out) {
  for (size_t row = 0; row != rows.size(); ++row) {
    simd::Store(out + N * row,
                simd::Load<Words<N>>(numbers + N * size_t{rows[row]}));
  }
}

template<size_t N>
constexpr size_t kPart = std::min<size_t>(N, 4);

template<size_t N>
IRS_FORCE_INLINE void SplitRows(const uint64_t* __restrict rows, size_t count,
                                Column* __restrict columns) {
  if constexpr (N == kPart<N>) {
    for (size_t row = 0; row != count; ++row) {
#pragma clang loop unroll(full)
      for (size_t i = 0; i != N; ++i) {
        columns[i][row] = rows[N * row + i];
      }
    }
  } else {
    using Part = Words<kPart<N>>;
    ABSL_CACHELINE_ALIGNED std::array<Part, kRunRows> parts;
    for (size_t i = 0; i != N; i += kPart<N>) {
      for (size_t row = 0; row != count; ++row) {
        parts[row] = simd::Load<Part>(rows + N * row + i);
      }
      SplitRows<kPart<N>>(parts[0].data(), count, columns + i);
    }
  }
}

template<typename Read>
void ReadColumns(size_t words, size_t count, Column* columns, Read&& read) {
  if (words == 1) {
    read(columns->data());
    return;
  }
  ABSL_CACHELINE_ALIGNED std::array<uint64_t, kRunWords * kRunRows> rows;
  read(rows.data());
  irs::Resolve<SizeAxis<2, 4, kDivisorWords, kRunWords>>(
    words, [&]<size_t N>() IRS_FORCE_INLINE {
      irs::WithAvx512(
        [&] IRS_FORCE_INLINE { SplitRows<N>(rows.data(), count, columns); });
    });
}

template<size_t N>
IRS_FORCE_INLINE Words<N> UsedBits(const Column* __restrict columns,
                                   size_t count) {
  Words<N> used{};
  for (size_t row = 0; row != count; ++row) {
    const auto sign = SignOfTop(columns[N - 1][row]);
#pragma clang loop unroll(full)
    for (size_t i = 0; i != N; ++i) {
      used[i] |= columns[i][row] ^ sign;
    }
  }
  return used;
}

uint32_t BitsIn(std::span<const uint64_t> used) {
  const auto size = limbs::Significant(used);
  return size == 0 ? 0
                   : 64 * (size - 1) +
                       static_cast<uint32_t>(std::bit_width(used[size - 1]));
}

uint32_t UsedBits(std::span<const Column> columns, size_t count) {
  return irs::Resolve<WordsAxis>(
    columns.size(), [&]<size_t N>() IRS_FORCE_INLINE {
      return BitsIn(irs::WithAvx512(
        [&] IRS_FORCE_INLINE { return UsedBits<N>(columns.data(), count); }));
    });
}

template<size_t N>
IRS_FORCE_INLINE Words<N> KeepRows(const Column* __restrict words,
                                   const uint64_t* __restrict signs,
                                   size_t count, Column* __restrict columns) {
  Words<N> used{};
  for (size_t row = 0; row != count; ++row) {
    const auto flip = signs[row];
    uint64_t any = 0;
#pragma clang loop unroll(full)
    for (size_t i = 0; i != N; ++i) {
      any |= words[i][row];
    }
    const auto sign = any != 0 ? flip : 0;
#pragma clang loop unroll(full)
    for (size_t i = 0; i != N; ++i) {
      used[i] |= words[i][row];
      columns[i][row] = words[i][row] ^ sign;
    }
  }
  return used;
}

IRS_FORCE_INLINE void LeaveOutRows(Column* __restrict columns, size_t count) {
  for (size_t row = 0; row != count; ++row) {
    const auto sign = SignOfTop(columns[kRunWords - 1][row]);
    auto above = (columns[kDivisorWords - 1][row] ^ sign) >> 63;
#pragma clang loop unroll(full)
    for (auto i = kDivisorWords; i != kRunWords; ++i) {
      above |= columns[i][row] ^ sign;
    }
    const auto left_out = above != 0 ? ~uint64_t{0} : 0;
#pragma clang loop unroll(full)
    for (size_t i = 0; i != kDivisorWords; ++i) {
      columns[i][row] |= left_out;
    }
  }
}

template<size_t N>
using Payloads =
  std::array<std::array<Words<kPart<N>>, kRunRows>, N / kPart<N>>;

template<bool HasLzcnt>
IRS_FORCE_INLINE uint64_t UnusedBits(uint64_t word) {
  if constexpr (HasLzcnt) {
    return static_cast<uint64_t>(std::countl_zero(word | 1)) & 56;
  } else {
    const auto exponent =
      std::bit_cast<uint64_t>(static_cast<double>(word & ~(word >> 1))) >> 52;
    return ~(exponent + 1) & 56;
  }
}

template<size_t N, bool HasLzcnt>
IRS_FORCE_INLINE void WriteEntries(Column* __restrict words,
                                   const uint64_t* __restrict signs,
                                   size_t count, uintptr_t end_of_first,
                                   size_t stride, bignum_t* __restrict out) {
  static_assert(sizeof(Words<N>) <= 0xFF);
#pragma clang loop vectorize(enable)
  for (size_t row = 0; row != count; ++row) {
    const auto low = words[0][row];
    const auto flip = signs[row];
    auto top = low;
    uint64_t below = 0;
#pragma clang loop unroll(full)
    for (size_t i = 1; i != N; ++i) {
      const auto word = words[i][row];
      const bool is_used = word != 0;
      top = is_used ? word : top;
      below = is_used ? sizeof(uint64_t) * i : below;
    }
    const auto sign = top != 0 ? flip : 0;
    const auto shift = UnusedBits<HasLzcnt>(top);
    const auto bytes = below + sizeof(uint64_t) - shift / 8;
    const auto size = kHeaderBytes + bytes;
    const auto header = uint64_t{kPositive >> 16} << 32 | bytes << 48 |
                        (top << shift & uint64_t{0xFF} << 56);
    const auto unused = 8 * (string_t::INLINE_LENGTH - size);
    const auto tail =
      std::byteswap(unused > 63 ? 0 : (low ^ sign) << (unused & 63));
    const auto text = end_of_first + stride * row - size;
    out[row] = FromWords((header ^ sign << 32) | size,
                         size <= string_t::INLINE_LENGTH ? tail : text);
    if constexpr (N > 1) {
#pragma clang loop unroll(full)
      for (size_t i = 0; i != N; ++i) {
        words[i][row] = std::byteswap(words[i][row] ^ sign);
      }
    }
  }
}

template<size_t N>
IRS_FORCE_INLINE void JoinRows(const Column* __restrict words, size_t count,
                               uint64_t* __restrict out) {
  for (size_t row = 0; row != count; ++row) {
#pragma clang loop unroll(full)
    for (size_t i = 0; i != N; ++i) {
      out[N * row + i] = words[N - 1 - i][row];
    }
  }
}

template<size_t N>
IRS_FORCE_INLINE void WritePayloads(const Payloads<N>& payloads, size_t count,
                                    char* __restrict end_of_first,
                                    size_t stride,
                                    const bignum_t* __restrict out) {
  using Part = simd::Vec<uint64_t, kPart<N>>;
  auto* end = end_of_first + stride * count;
  for (auto row = count; row != 0;) {
    --row;
    end -= stride;
#pragma clang loop unroll(full)
    for (size_t i = 0; i != payloads.size(); ++i) {
      simd::Store(end - sizeof(Part) * (i + 1),
                  simd::Load<Part>(payloads[i][row].data()));
    }
    const auto head = std::bit_cast<Words<2>>(out[row].data)[0];
    absl::little_endian::Store32(end - static_cast<uint32_t>(head),
                                 static_cast<uint32_t>(head >> 32));
  }
}

template<size_t N>
void WriteTexts(ArenaAllocator& arena, Results& results, size_t count,
                bignum_t* out) {
  auto* const words = results.words.data();
  const auto stride = kHeaderBytes + (results.bits + 7) / 8;
  const auto write_entries = [&](const char* end_of_first) {
    irs::Resolve(irs::HasAvx512(), [&]<bool HasLzcnt>() IRS_FORCE_INLINE {
      const auto write = [&] IRS_FORCE_INLINE {
        WriteEntries<N, HasLzcnt>(words, results.signs.data(), count,
                                  reinterpret_cast<uintptr_t>(end_of_first),
                                  stride, out);
      };
      if constexpr (HasLzcnt) {
        irs::CallAvx512(write);
      } else {
        write();
      }
    });
  };
  if constexpr (N > 1) {
    if (results.bits > kInlineBits) {
      const auto margin = sizeof(Words<N>);
      auto* const end_of_first =
        char_ptr_cast(arena.Allocate(margin + count * stride)) + margin +
        stride;
      write_entries(end_of_first);
      ABSL_CACHELINE_ALIGNED Payloads<N> payloads;
      irs::WithAvx512([&] IRS_FORCE_INLINE {
        for (size_t i = 0; i != payloads.size(); ++i) {
          JoinRows<kPart<N>>(words + i * kPart<N>, count,
                             payloads[i][0].data());
        }
      });
      WritePayloads<N>(payloads, count, end_of_first, stride, out);
      return;
    }
  }
  write_entries(nullptr);
}

template<size_t N>
IRS_FORCE_INLINE void NegateRows(const Column* __restrict columns, size_t count,
                                 Column* __restrict words,
                                 uint64_t* __restrict signs) {
  for (size_t row = 0; row != count; ++row) {
    const auto sign = SignOfTop(columns[N - 1][row]);
#pragma clang loop unroll(full)
    for (size_t i = 0; i != N; ++i) {
      words[i][row] = columns[i][row] ^ sign;
    }
    signs[row] = ~sign;
  }
}

IRS_FORCE_INLINE void AddWords(const uint64_t* __restrict lefts,
                               const uint64_t* __restrict rights, uint64_t flip,
                               size_t count, uint64_t* __restrict magnitudes,
                               uint64_t* __restrict signs) {
  for (size_t row = 0; row != count; ++row) {
    const auto right = rights[row] ^ flip;
    const auto left_sign = SignOfTop(lefts[row]);
    const auto right_sign = SignOfTop(right);
    const auto larger = lefts[row] ^ left_sign;
    const auto smaller = right ^ right_sign;
    const auto differs = left_sign ^ right_sign;
    const auto sum = larger + (smaller ^ differs) - differs;
    const auto is_over =
      static_cast<int64_t>(larger) < static_cast<int64_t>(smaller) ? differs
                                                                   : 0;
    magnitudes[row] = (sum ^ is_over) - is_over;
    signs[row] = left_sign ^ is_over;
  }
}

template<size_t N, size_t M>
IRS_FORCE_INLINE void AddRows(const Column* __restrict longer,
                              uint64_t longer_flip,
                              const Column* __restrict shorter,
                              uint64_t shorter_flip, size_t count,
                              Column* __restrict words,
                              uint64_t* __restrict signs) {
  for (size_t row = 0; row != count; ++row) {
    const auto longer_sign = SignOfTop(longer[N - 1][row] ^ longer_flip);
    const auto shorter_sign = SignOfTop(shorter[M - 1][row] ^ shorter_flip);
    Words<N> sum;
    uint64_t carry = 0;
#pragma clang loop unroll(full)
    for (size_t i = 0; i != N; ++i) {
      const auto left = longer[i][row] ^ longer_flip;
      const auto right = i < M ? shorter[i][row] ^ shorter_flip : shorter_sign;
      sum[i] = left + right + carry;
      carry = ((left & right) | ((left | right) & ~sum[i])) >> 63;
    }
    const auto sign = (longer_sign & shorter_sign) |
                      ((longer_sign ^ shorter_sign) & (carry - 1));
#pragma clang loop unroll(full)
    for (size_t i = 0; i != N; ++i) {
      const auto word = sum[i] + carry;
      carry = (sum[i] & ~word) >> 63;
      words[i][row] = word ^ sign;
    }
    signs[row] = sign;
  }
}

IRS_FORCE_INLINE void MultiplyWords(const uint64_t* __restrict lefts,
                                    const uint64_t* __restrict rights,
                                    size_t count,
                                    uint64_t* __restrict magnitudes,
                                    uint64_t* __restrict signs) {
  for (size_t row = 0; row != count; ++row) {
    const auto left_sign = SignOfTop(lefts[row]);
    const auto right_sign = SignOfTop(rights[row]);
    magnitudes[row] = (lefts[row] ^ left_sign) * (rights[row] ^ right_sign);
    signs[row] = left_sign ^ right_sign;
  }
}

template<typename V, uint32_t Bits>
struct Magnitudes {
  std::array<V, irs::math::DivCeil64(Bits, 64)> words;
  V sign;
};

template<typename V, uint32_t Bits>
IRS_FORCE_INLINE Magnitudes<V, Bits> MagnitudesAt(
  const Column* __restrict columns, size_t row) {
  Magnitudes<V, Bits> rows;
  rows.sign = V{} - (simd::Load<V>(&columns[Bits / 64][row]) >> 63);
#pragma clang loop unroll(full)
  for (size_t i = 0; i != rows.words.size(); ++i) {
    rows.words[i] = simd::Load<V>(&columns[i][row]) ^ rows.sign;
  }
  return rows;
}

using FactorAxis = CoveringAxis<uint32_t{52}, uint32_t{63}, uint32_t{104},
                                uint32_t{127}, uint32_t{208}, uint32_t{255},
                                uint32_t{256}, kDivisorBits, kRunBits>;
using ProductAxis = CoveringAxis<kDivisorBits, kRunBits>;

consteval uint32_t MostBitsOfWords(uint32_t bits) {
  return bits % 64 == 0 ? bits : bits | 63;
}

consteval uint32_t LeastBitsOf(uint32_t most) {
  const auto key = absl::c_find(FactorAxis::kKeys, most);
  return key == FactorAxis::kKeys.begin() ? 0 : key[-1] + 1;
}

consteval bool AreFactorsOf(uint32_t bits, uint32_t left, uint32_t right) {
  return right <= left && LeastBitsOf(left) + LeastBitsOf(right) <= bits &&
         (bits == kDivisorBits || left + right > kDivisorBits);
}

template<uint32_t LeftBits, uint32_t RightBits, uint32_t Bits>
size_t MultiplyRows(const Column* __restrict lefts,
                    const Column* __restrict rights, size_t count,
                    Column* __restrict words, uint64_t* __restrict signs) {
  constexpr auto kWritten = std::min<size_t>(
    irs::math::DivCeil64(LeftBits, 64) + irs::math::DivCeil64(RightBits, 64),
    WordsFor(Bits));
#pragma clang loop vectorize(disable) interleave(disable)
  for (size_t row = 0; row != count; ++row) {
    const auto left = MagnitudesAt<uint64_t, LeftBits>(lefts, row);
    const auto right = MagnitudesAt<uint64_t, RightBits>(rights, row);
    const auto product =
      limbs::Multiply(std::span{left.words}, std::span{right.words});
#pragma clang loop unroll(full)
    for (size_t i = 0; i != kWritten; ++i) {
      words[i][row] = product[i];
    }
    signs[row] = left.sign ^ right.sign;
  }
  return kWritten;
}

IRS_FORCE_INLINE void SignsOf(const uint64_t* __restrict tops, size_t count,
                              uint64_t* __restrict signs) {
  for (size_t row = 0; row != count; ++row) {
    signs[row] = SignOfTop(tops[row]);
  }
}

IRS_FORCE_INLINE void SignsOf(const uint64_t* __restrict lefts,
                              const uint64_t* __restrict rights, size_t count,
                              uint64_t* __restrict signs) {
  for (size_t row = 0; row != count; ++row) {
    signs[row] = SignOfTop(lefts[row] ^ rights[row]);
  }
}

template<size_t Bits, size_t K, typename V, size_t N>
IRS_FORCE_INLINE std::array<V, K> DigitsOf(const std::array<V, N>& number) {
  std::array<V, K> digits;
#pragma clang loop unroll(full)
  for (size_t i = 0; i != K; ++i) {
    const auto word = i * Bits / 64;
    const auto shift = i * Bits % 64;
    digits[i] = number[word] >> shift;
    if (shift > 64 - Bits && word + 1 != N) {
      digits[i] |= number[word + 1] << (64 - shift);
    }
    digits[i] &= (uint64_t{1} << Bits) - 1;
  }
  return digits;
}

template<size_t Bits, typename V, size_t N>
IRS_FORCE_INLINE void PutDigit(std::array<V, N>& number, size_t i,
                               const V& bits) {
  const auto word = i * Bits / 64;
  const auto shift = i * Bits % 64;
  const V digit = bits & ((uint64_t{1} << Bits) - 1);
  number[word] |= digit << shift;
  if (shift > 64 - Bits && word + 1 != N) {
    number[word + 1] |= digit >> (64 - shift);
  }
}

#ifdef __x86_64__
constexpr size_t kPieceBits = 52;

template<uint32_t LeftBits, uint32_t RightBits, uint32_t Bits>
IRS_TARGET_AVX512_IFMA size_t MultiplyRowsIfma(const Column* __restrict lefts,
                                               const Column* __restrict rights,
                                               size_t count,
                                               Column* __restrict words,
                                               uint64_t* __restrict signs) {
  using V = simd::U64x8;
  constexpr auto kLeft = irs::math::DivCeil64(LeftBits, kPieceBits);
  constexpr auto kRight = irs::math::DivCeil64(RightBits, kPieceBits);
  constexpr auto kProduct =
    std::min(kLeft + kRight, irs::math::DivCeil64(Bits, kPieceBits));
  constexpr auto kWritten = std::min<size_t>(
    irs::math::DivCeil64(kPieceBits * kProduct, 64), WordsFor(Bits));
  for (size_t row = 0; row < count; row += simd::kLanes<V>) {
    const auto left = MagnitudesAt<V, LeftBits>(lefts, row);
    const auto right = MagnitudesAt<V, RightBits>(rights, row);
    const auto left_pieces = DigitsOf<kPieceBits, kLeft>(left.words);
    const auto right_pieces = DigitsOf<kPieceBits, kRight>(right.words);
    std::array<V, kProduct> sums{};
#pragma clang loop unroll(full)
    for (size_t i = 0; i != kLeft; ++i) {
#pragma clang loop unroll(full)
      for (size_t j = 0; j != std::min(kRight, kProduct - i); ++j) {
        const auto at = i + j;
        sums[at] = simd::MulAddLow52(sums[at], left_pieces[i], right_pieces[j]);
        if (at + 1 != kProduct) {
          sums[at + 1] =
            simd::MulAddHigh52(sums[at + 1], left_pieces[i], right_pieces[j]);
        }
      }
    }
    std::array<V, kWritten> product{};
    V carry{};
#pragma clang loop unroll(full)
    for (size_t i = 0; i != kProduct; ++i) {
      const V piece = sums[i] + carry;
      carry = piece >> kPieceBits;
      PutDigit<kPieceBits>(product, i, piece);
    }
#pragma clang loop unroll(full)
    for (size_t i = 0; i != kWritten; ++i) {
      simd::Store(&words[i][row], product[i]);
    }
    simd::Store(&signs[row], left.sign ^ right.sign);
  }
  return kWritten;
}
#endif

constexpr size_t kDigitBits = 48;
constexpr size_t kNumberDigits = irs::math::DivCeil64(kRunBits, kDigitBits);
constexpr double kBase = 0x1p48;
constexpr double kRound = 0x1.8p52;

using DigitsAxis =
  CoveringAxis<size_t{1}, size_t{2}, size_t{3}, size_t{6}, kDivisorDigits>;

constexpr size_t DigitsFor(uint32_t bits) {
  return std::max<size_t>(irs::math::DivCeil64(bits, kDigitBits), 1);
}

template<size_t N>
constexpr size_t kDigitsOfWords = irs::math::DivCeil64(64 * N, kDigitBits);

template<size_t N>
IRS_FORCE_INLINE void ToDigits(const Column* __restrict words, size_t count,
                               Digits* __restrict digits) {
  constexpr double kShift = 0x1p52;
  for (size_t row = 0; row != count; ++row) {
    const auto number = DigitsOf<kDigitBits, kDigitsOfWords<N>>(
      MagnitudesAt<uint64_t, 64 * N - 1>(words, row).words);
#pragma clang loop unroll(full)
    for (size_t i = 0; i != number.size(); ++i) {
      digits[i][row] =
        std::bit_cast<double>(number[i] | std::bit_cast<uint64_t>(kShift)) -
        kShift;
    }
  }
}

template<size_t N>
IRS_FORCE_INLINE void FromDigits(const Digits* __restrict digits, size_t count,
                                 Column* __restrict words) {
  constexpr auto kCarry = std::bit_cast<uint64_t>(kRound) >> kDigitBits;
  for (size_t row = 0; row != count; ++row) {
    Words<N> number{};
    auto carry = kCarry;
#pragma clang loop unroll(full)
    for (size_t i = 0; i != kDigitsOfWords<N>; ++i) {
      const auto digit =
        std::bit_cast<uint64_t>(digits[i][row] + kRound) + carry - kCarry;
      carry = digit >> kDigitBits;
      PutDigit<kDigitBits>(number, i, digit);
    }
#pragma clang loop unroll(full)
    for (size_t i = 0; i != N; ++i) {
      words[i][row] = number[i];
    }
  }
}

template<size_t L>
IRS_FORCE_INLINE double ValueOf(const Digits* digits, size_t row) {
  auto value = digits[L - 1][row];
#pragma clang loop unroll(full)
  for (auto i = L - 1; i != 0; --i) {
    value = __builtin_fma(value, kBase, digits[i - 1][row]);
  }
  return value;
}

template<size_t L>
IRS_FORCE_INLINE bool Invert(const Digits* __restrict divisor, size_t count,
                             double* __restrict inverse) {
  uint64_t zeros = 0;
  for (size_t row = 0; row != count; ++row) {
    const auto value = ValueOf<L>(divisor, row);
    const bool is_zero = value == 0;
    zeros |= is_zero ? 1 : 0;
    inverse[row] = is_zero ? 0 : 1 / value;
  }
  return zeros != 0;
}

template<size_t L>
IRS_FORCE_INLINE int64_t MostQuotient(const Digits* __restrict number,
                                      const double* __restrict inverse,
                                      size_t count) {
  int64_t most = 0;
  for (size_t row = 0; row != count; ++row) {
    most = std::max(
      most, std::bit_cast<int64_t>(ValueOf<L>(number, row) * inverse[row]));
  }
  return most;
}

template<size_t L>
IRS_FORCE_INLINE void DivideDigit(Digits* __restrict rest,
                                  const Digits* __restrict divisor,
                                  const double* __restrict inverse,
                                  size_t count) {
  constexpr double kHigh = kRound * kBase;
#pragma clang loop vectorize(assume_safety)
  for (size_t row = 0; row != count; ++row) {
    const auto top = rest[L][row];
    const auto quotient =
      __builtin_nearbyint(ValueOf<L + 1>(rest, row) * inverse[row]);
    double borrow = 0;
#pragma clang loop unroll(full)
    for (size_t i = 0; i != L - 1; ++i) {
      const auto by = divisor[i][row];
      const auto high = __builtin_fma(quotient, by, kHigh) - kHigh;
      rest[i][row] = rest[i][row] - __builtin_fma(quotient, by, -high) - borrow;
      borrow = high * (1 / kBase);
    }
    rest[L - 1][row] =
      __builtin_fma(-quotient, divisor[L - 1][row], top * kBase) +
      (rest[L - 1][row] - borrow);
    rest[L][row] = quotient;
  }
}

template<size_t L>
IRS_FORCE_INLINE void Correct(Digits* __restrict number,
                              const Digits* __restrict divisor, size_t count) {
  static_assert(kDivisorBits + 1 < kDigitBits * kDivisorDigits);
#pragma clang loop vectorize(assume_safety)
  for (size_t row = 0; row != count; ++row) {
    const bool is_over = ValueOf<L>(number, row) < 0;
    double carry = 0;
#pragma clang loop unroll(full)
    for (size_t i = 0; i != L; ++i) {
      const auto by = divisor[i][row];
      const auto digit = number[i][row] + (is_over ? by : 0);
      if constexpr (L == kDivisorDigits) {
        const auto sum = digit + carry;
        carry = __builtin_nearbyint(sum * (1 / kBase));
        number[i][row] = __builtin_fma(-carry, kBase, sum);
      } else {
        number[i][row] = digit;
      }
    }
    number[L][row] -= is_over ? 1 : 0;
  }
}

IRS_FORCE_INLINE void FillZeros(Digits* digits, size_t begin, size_t end,
                                size_t count) {
  for (auto i = begin; i < end; ++i) {
    std::fill_n(digits[i].begin(), count, 0.0);
  }
}

IRS_FORCE_INLINE void DivideRows(const Operand& left, const Divisor& right,
                                 bool is_modulo, size_t count,
                                 Results& results) {
  ABSL_CACHELINE_ALIGNED std::array<Digits, kNumberDigits + kDivisorDigits>
    number;
  const auto lefts = left.Words();
  const auto divisor = right.NumberDigits();
  const auto* const inverse = right.Inverse().data();
  const auto most =
    irs::Resolve<WordsAxis>(lefts.size(), [&]<size_t N>() IRS_FORCE_INLINE {
      ToDigits<N>(lefts.data(), count, number.data());
      return MostQuotient<kDigitsOfWords<N>>(number.data(), inverse, count);
    });
  constexpr int64_t kMargin = int64_t{1} << 12;
  constexpr int64_t kBias = 1022;
  const auto quotient_bits = static_cast<uint32_t>(
    std::clamp<int64_t>(((most + kMargin) >> 52) - kBias, 0, left.Bits()));
  const auto quotient_digits = DigitsFor(quotient_bits);
  FillZeros(number.data(), irs::math::DivCeil64(64 * lefts.size(), kDigitBits),
            quotient_digits + divisor.size(), count);
  irs::Resolve<DigitsAxis>(divisor.size(), [&]<size_t L>() IRS_FORCE_INLINE {
    for (auto at = quotient_digits; at != 0;) {
      DivideDigit<L>(number.data() + --at, divisor.data(), inverse, count);
    }
    Correct<L>(number.data(), divisor.data(), count);
  });
  auto* const digits = number.data() + (is_modulo ? 0 : divisor.size());
  results.bits =
    is_modulo ? std::min(left.Bits(), right.Bits()) : quotient_bits;
  irs::Resolve<ResultAxis>(results.bits, [&]<size_t N>() IRS_FORCE_INLINE {
    FillZeros(digits, is_modulo ? divisor.size() : quotient_digits,
              kDigitsOfWords<N>, count);
    FromDigits<N>(digits, count, results.words.data());
  });
  if (is_modulo) {
    SignsOf(lefts.back().data(), count, results.signs.data());
  } else {
    SignsOf(lefts.back().data(), right.Signs().data(), count,
            results.signs.data());
  }
}

}  // namespace

void Numbers::Decode(std::span<const bignum_t> values,
                     const ValidityMask& validity) {
  const auto decoded = DecodeAll<sizeof(uint64_t)>(values, validity, _numbers);
  _words = decoded.lanes;
  _bits = decoded.bits;
  _has_long = decoded.has_long;
}

void Numbers::Gather(std::span<const sel_t> rows, uint64_t* out) const {
  irs::Resolve<WordsAxis>(_words, [&]<size_t N>() IRS_FORCE_INLINE {
    GatherRows<N>(_numbers.data(), rows, out);
  });
}

void Addends::Decode(std::span<const bignum_t> values,
                     const ValidityMask& validity) {
  const auto decoded = DecodeAll<kAddendBytes>(values, validity, _addends);
  _per_number = decoded.lanes;
  _has_long = decoded.has_long;
}

void Addends::AddTo(ArenaAllocator& arena, Sum& sum, const sel_t* entries,
                    const sel_t* rows, size_t count) const {
  SDB_ASSERT(!_has_long);
  const auto* const addends = _addends.data();
  irs::Resolve<AddendsAxis>(_per_number, [&]<size_t N>() IRS_FORCE_INLINE {
    SumRows<N>(arena, count, sum, [&](size_t row) IRS_FORCE_INLINE {
      const size_t entry = entries[rows ? rows[row] : row];
      return simd::Load<Lanes<N>>(addends + N * entry);
    });
  });
}

void Operand::Load(const bignum_t* values, const sel_t* rows, size_t begin,
                   size_t count) {
  std::array<bignum_t, kRunRows> room;
  const auto in_order = RowsInOrder(values, rows, begin, count, room.data());
  if (!rows) {
    FetchEntriesAfter(in_order);
  }
  const auto run = RunOf(in_order, kRunWords, room);
  _has_long = run.has_long;
  _bits = BitsOf(run.range.most_rank);
  _words = WordsFor(_bits);
  ReadColumns(_words, count, _columns.data(), [&](uint64_t* out) {
    DecodeRun<sizeof(uint64_t)>(run.values, _words, out);
  });
}

void Operand::Load(const Numbers& numbers, std::span<const sel_t> rows) {
  constexpr uint32_t kFewBits = 32;
  const auto words = numbers.Words();
  _has_long = numbers.HasLong();
  ReadColumns(words, rows.size(), _columns.data(),
              [&](uint64_t* out) { numbers.Gather(rows, out); });
  _bits = numbers.Bits() <= kFewBits
            ? numbers.Bits()
            : UsedBits(std::span{_columns}.first(words), rows.size());
  _words = WordsFor(_bits);
}

void Operand::Load(Results& results, size_t count) {
  SDB_ASSERT(results.bits <= kRunBits);
  const auto words = WordsFor(results.bits);
  for (auto i = ResultAxis::Of(results.bits); i < words; ++i) {
    std::fill_n(results.words[i].begin(), count, 0);
  }
  _has_long = false;
  _bits = irs::Resolve<WordsAxis>(words, [&]<size_t N>() IRS_FORCE_INLINE {
    return BitsIn(irs::WithAvx512([&] IRS_FORCE_INLINE {
      return KeepRows<N>(results.words.data(), results.signs.data(), count,
                         _columns.data());
    }));
  });
  _bits = std::min(_bits, results.bits);
  _words = WordsFor(_bits);
}

void Operand::LeaveOutLong(size_t count) {
  if (_bits <= kDivisorBits) {
    return;
  }
  irs::WithAvx512(
    [&] IRS_FORCE_INLINE { LeaveOutRows(_columns.data(), count); });
  _has_long = true;
  _bits = UsedBits(std::span{_columns}.first(kDivisorWords), count);
  _words = WordsFor(_bits);
}

void Divisor::Load(const Operand& value, size_t count) {
  SDB_ASSERT(value.Bits() <= kDivisorBits);
  const auto words = value.Words();
  _bits = value.Bits();
  _size = DigitsAxis::Of(DigitsFor(_bits));
  _has_zero = irs::WithAvx512([&] IRS_FORCE_INLINE {
    irs::Resolve<DivisorAxis>(words.size(), [&]<size_t N>() IRS_FORCE_INLINE {
      ToDigits<N>(words.data(), count, _digits.data());
    });
    SignsOf(words.back().data(), count, _signs.data());
    return irs::Resolve<DigitsAxis>(_size, [&]<size_t L>() IRS_FORCE_INLINE {
      return Invert<L>(_digits.data(), count, _inverse.data());
    });
  });
}

void NegateRun(const Operand& value, size_t count, Results& results) {
  const auto columns = value.Words();
  irs::Resolve<WordsAxis>(columns.size(), [&]<size_t N>() IRS_FORCE_INLINE {
    irs::WithAvx512([&] IRS_FORCE_INLINE {
      NegateRows<N>(columns.data(), count, results.words.data(),
                    results.signs.data());
    });
  });
  results.bits = value.Bits();
}

void AddRun(const Operand& left, const Operand& right, bool is_subtract,
            size_t count, Results& results) {
  const auto flip = uint64_t{0} - is_subtract;
  const bool is_swapped = left.Words().size() < right.Words().size();
  const auto longer = (is_swapped ? right : left).Words();
  const auto shorter = (is_swapped ? left : right).Words();
  const auto longer_flip = is_swapped ? flip : 0;
  const auto shorter_flip = is_swapped ? 0 : flip;
  auto* const words = results.words.data();
  auto* const signs = results.signs.data();
  irs::Resolve<WordsAxis>(longer.size(), [&]<size_t N>() IRS_FORCE_INLINE {
    irs::Resolve<WordsAxis>(shorter.size(), [&]<size_t M>() IRS_FORCE_INLINE {
      if constexpr (N == 1 && M == 1) {
        irs::WithAvx512([&] IRS_FORCE_INLINE {
          AddWords(longer[0].data(), shorter[0].data(), flip, count,
                   words->data(), signs);
        });
      } else if constexpr (M <= N) {
        irs::WithAvx512([&] IRS_FORCE_INLINE {
          AddRows<N, M>(longer.data(), longer_flip, shorter.data(),
                        shorter_flip, count, words, signs);
        });
      }
    });
  });
  results.bits = std::max(left.Bits(), right.Bits()) + 1;
}

void MultiplyRun(const Operand& left, const Operand& right, size_t count,
                 Results& results) {
  const bool is_swapped = left.Bits() < right.Bits();
  const auto& longer = is_swapped ? right : left;
  const auto& shorter = is_swapped ? left : right;
  const auto lefts = longer.Words();
  const auto rights = shorter.Words();
  auto* const words = results.words.data();
  auto* const signs = results.signs.data();
  results.bits = left.Bits() + right.Bits();
  SDB_ASSERT(results.bits <= kRunBits);
  const auto written = [&] -> size_t {
    if (results.bits <= 64) {
      irs::WithAvx512([&] IRS_FORCE_INLINE {
        MultiplyWords(lefts[0].data(), rights[0].data(), count, words->data(),
                      signs);
      });
      return 1;
    }
    return irs::Resolve<FactorAxis>(
      longer.Bits(), [&]<uint32_t Left>() IRS_FORCE_INLINE {
        return irs::Resolve<FactorAxis>(
          shorter.Bits(), [&]<uint32_t Right>() IRS_FORCE_INLINE {
            return irs::Resolve<ProductAxis>(
              results.bits, [&]<uint32_t Bits>() IRS_FORCE_INLINE -> size_t {
                if constexpr (AreFactorsOf(Bits, Left, Right)) {
#ifdef __x86_64__
                  if (irs::HasAvx512Ifma()) {
                    return MultiplyRowsIfma<Left, Right, Bits>(
                      lefts.data(), rights.data(), count, words, signs);
                  }
#endif
                  return MultiplyRows<MostBitsOfWords(Left),
                                      MostBitsOfWords(Right), Bits>(
                    lefts.data(), rights.data(), count, words, signs);
                } else {
                  SDB_UNREACHABLE();
                }
              });
          });
      });
  }();
  for (auto i = written; i < ResultAxis::Of(results.bits); ++i) {
    std::fill_n(words[i].begin(), count, 0);
  }
}

void DivideRun(const Operand& left, const Divisor& right, bool is_modulo,
               size_t count, Results& results) {
  irs::WithAvx512([&] IRS_FORCE_INLINE {
    DivideRows(left, right, is_modulo, count, results);
  });
}

void WriteRun(ArenaAllocator& arena, Results& results, size_t count,
              bignum_t* out) {
  irs::Resolve<ResultAxis>(results.bits, [&]<size_t N>() IRS_FORCE_INLINE {
    WriteTexts<N>(arena, results, count, out);
  });
}

void SumRun(ArenaAllocator& arena, const bignum_t* values, const sel_t* rows,
            size_t begin, size_t count, Sum& sum) {
  constexpr size_t kFewRows = 16;
  std::array<bignum_t, kRunRows> room;
  const auto in_order = RowsInOrder(values, rows, begin, count, room.data());
  if (count < kFewRows) {
    for (const auto& value : in_order) {
      Add(arena, sum, value);
    }
    return;
  }
  const auto run = RunOf(in_order, kSumWords, room);
  if (run.has_long) {
    for (auto row = begin; row != begin + count; ++row) {
      const auto& value = values[rows ? rows[row] : row];
      if (RankOf(value) > run.most_rank) {
        Add(arena, sum, value);
      }
    }
  }
  const auto addends = AddendsFor(BitsOf(run.range.most_rank));
  irs::Resolve<AddendsAxis>(addends, [&]<size_t N>() IRS_FORCE_INLINE {
    const auto add = [&] IRS_FORCE_INLINE {
      const auto* const numbers = run.values.data();
      SumRows<N>(arena, count, sum, [&](size_t row) IRS_FORCE_INLINE {
        return AddendsOf<N>(numbers[row]);
      });
    };
    if constexpr (N == 1) {
      irs::WithAvx512(add);
    } else {
      add();
    }
  });
}

}  // namespace duckdb::bignum

#pragma clang diagnostic pop
