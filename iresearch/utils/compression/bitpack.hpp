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
#include <numeric>
#include <type_traits>
#include <utility>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs::bitpack {

static_assert(std::endian::native == std::endian::little);

template<typename Word, unsigned W>
consteval Word LowMask() noexcept {
  static_assert(W <= 8 * sizeof(Word));
  if constexpr (W == 8 * sizeof(Word)) {
    return static_cast<Word>(~Word{0});
  } else {
    return static_cast<Word>((Word{1} << W) - 1);
  }
}

template<typename Word>
inline constexpr unsigned kWordBits = 8 * sizeof(Word);

template<typename Word, size_t kLanes>
using Row = simd::Vec<Word, kLanes>;

struct StoreRow {
  template<typename V>
  IRS_FORCE_INLINE void operator()(byte_type* out,
                                   const V& row) const noexcept {
    simd::Store(out, row);
  }
};

template<typename Word, size_t kLanes, unsigned W,
         size_t kRowBytes = kLanes * sizeof(Word),
         unsigned kRows = kWordBits<Word>, typename Source,
         typename Sink = StoreRow>
IRS_FORCE_INLINE void PackRows(byte_type* IRS_RESTRICT out, Source&& source,
                               Sink&& sink = {}) noexcept {
  using V = Row<Word, kLanes>;
  constexpr unsigned kBits = kWordBits<Word>;
  static_assert(W <= kBits && kRows * W % kBits == 0);
  if constexpr (W != 0) {
    V word{};
    [&]<unsigned... J>(std::integer_sequence<unsigned, J...>) IRS_FORCE_INLINE {
      (([&] IRS_FORCE_INLINE {
         constexpr unsigned kBit = J * W;
         constexpr unsigned kShift = kBit % kBits;
         V v;
         source.template operator()<J>(v);
         if constexpr (kShift == 0) {
           word = v;
         } else {
           word |= v << kShift;
         }
         if constexpr (kShift + W >= kBits) {
           sink(out + kBit / kBits * kRowBytes, word);
           if constexpr (kShift + W > kBits) {
             word = v >> (kBits - kShift);
           }
         }
       }()),
       ...);
    }(std::make_integer_sequence<unsigned, kRows>{});
  }
}

template<typename Word, size_t kLanes, unsigned W,
         size_t kRowBytes = kLanes * sizeof(Word),
         unsigned kRows = kWordBits<Word>, bool kMask = true, typename Visit>
IRS_FORCE_INLINE void UnpackRows(const byte_type* IRS_RESTRICT in,
                                 Visit&& visit) noexcept {
  using V = Row<Word, kLanes>;
  constexpr unsigned kBits = kWordBits<Word>;
  static_assert(W <= kBits && kRows * W % kBits == 0);
  if constexpr (W == 0) {
    const V zero{};
    [&]<unsigned... J>(std::integer_sequence<unsigned, J...>) IRS_FORCE_INLINE {
      (visit.template operator()<J>(zero), ...);
    }(std::make_integer_sequence<unsigned, kRows>{});
  } else {
    V word;
    std::memcpy(&word, in, sizeof(word));
    [&]<unsigned... J>(std::integer_sequence<unsigned, J...>) IRS_FORCE_INLINE {
      (([&] IRS_FORCE_INLINE {
         constexpr unsigned kBit = J * W;
         constexpr unsigned kShift = kBit % kBits;
         V v = word >> kShift;
         if constexpr (kShift + W >= kBits && J + 1 != kRows) {
           std::memcpy(&word, in + (kBit / kBits + 1) * kRowBytes,
                       sizeof(word));
         }
         if constexpr (kShift + W > kBits) {
           v |= word << (kBits - kShift);
         }
         if constexpr (kMask && kShift + W != kBits) {
           v &= LowMask<Word, W>();
         }
         visit.template operator()<J>(v);
       }()),
       ...);
    }(std::make_integer_sequence<unsigned, kRows>{});
  }
}

inline constexpr uint32_t kWindow = 8;
inline constexpr uint32_t kGroup = 32;
inline constexpr uint32_t kHalfBytes = sizeof(simd::U8x16);
inline constexpr uint32_t kVectorBytes = sizeof(simd::U8x32);

template<typename L, uint32_t kBytes = kVectorBytes>
inline constexpr uint32_t kLaneCount = kBytes / sizeof(L);

template<typename L, uint32_t kBytes = kVectorBytes>
using Lanes = simd::Vec<L, kLaneCount<L, kBytes>>;

template<typename L>
using DoubleLane = simd::DoubleLane<L>;

template<uint32_t W, typename T>
inline constexpr bool kWholeLanes =
  (W == 8 || W == 16 || W == 32) && W < kWordBits<T>;

template<uint32_t W>
using WholeLane =
  std::conditional_t<W == 8, uint8_t,
                     std::conditional_t<W == 16, uint16_t, uint32_t>>;

consteval uint32_t SpanBits(uint32_t width) noexcept {
  return width + 8 - std::gcd(width, 8U);
}

template<typename L, uint32_t kBytes = kVectorBytes, typename F>
consteval Lanes<L, kBytes> LaneValues(F f) noexcept {
  return [&]<uint32_t... K>(std::integer_sequence<uint32_t, K...>) {
    return Lanes<L, kBytes>{static_cast<L>(f(K))...};
  }(std::make_integer_sequence<uint32_t, kLaneCount<L, kBytes>>{});
}

inline constexpr uint32_t kZeroByte = kVectorBytes;

template<typename L, typename ByteOf>
IRS_FORCE_INLINE Lanes<L> PickBytes(const simd::U8x32& bytes, ByteOf) noexcept {
  return [&]<uint32_t... J>(std::integer_sequence<uint32_t, J...>)
           IRS_FORCE_INLINE {
             return std::bit_cast<Lanes<L>>(
               __builtin_shufflevector(bytes, simd::U8x32{}, ByteOf{}(J)...));
           }(std::make_integer_sequence<uint32_t, kVectorBytes>{});
}

template<typename V, typename LaneOf>
IRS_FORCE_INLINE V PickLanes(const V& a, const V& b, LaneOf) noexcept {
  return [&]<uint32_t... K>(std::integer_sequence<uint32_t, K...>)
           IRS_FORCE_INLINE {
             return __builtin_shufflevector(a, b, LaneOf{}(K)...);
           }(std::make_integer_sequence<uint32_t, simd::kLanes<V>>{});
}

enum class Reads : uint8_t {
  kOwn,
  kPast,
  kAround,
};

struct StepReach {
  uint32_t before = 0;
  uint32_t past = 0;
};

template<uint32_t W, typename T, uint32_t kFirst, Reads kReads,
         uint32_t kValues>
struct StepBytes {
  static constexpr int32_t kStep = kValues * W / 8;
  static constexpr uint32_t kCount = kLaneCount<T>;
  static constexpr uint32_t kMiddle = (kFirst + kCount / 2) * W;
  static constexpr int32_t kEnd =
    (std::min(kFirst + kCount, kValues) * W + 7) / 8;
  static constexpr int32_t kHalf = kHalfBytes;
  static constexpr int32_t kLast = std::max(0, kStep - kHalf);
  static constexpr int32_t kBegin =
    std::min(static_cast<int32_t>(kFirst * W / 8), kLast);
  static constexpr bool kOneHalf = kEnd - kBegin <= kHalf;
  static constexpr int32_t kCentered =
    static_cast<int32_t>(kMiddle / 8) - kHalf;
  static constexpr bool kOneLoad =
    !kOneHalf && kMiddle % 8 == 0 &&
    (kReads == Reads::kAround ||
     (0 <= kCentered && kCentered + 2 * kHalf <= kStep));
  static constexpr int32_t kLow = kOneLoad ? kCentered : kBegin;
  static constexpr int32_t kHigh =
    kOneLoad   ? kLow + kHalf
    : kOneHalf ? kLow
               : std::min(static_cast<int32_t>(kMiddle / 8), kLast);
  static constexpr int32_t kWord = sizeof(uint64_t);
  static constexpr bool kTwoWords =
    kReads == Reads::kOwn && kWord < kStep && kStep < kHalf;

  static constexpr uint32_t Bit(uint32_t k) noexcept {
    return (kFirst + k) * W;
  }

  static consteval StepReach Reach() noexcept {
    const int32_t end = kReads == Reads::kOwn ? kStep
                        : kStep <= kWord      ? kWord
                                              : kHigh + kHalf;
    return {static_cast<uint32_t>(std::max(0, -kLow)),
            static_cast<uint32_t>(std::max(0, end - kStep))};
  }

  IRS_FORCE_INLINE static simd::U8x16 LoadHalf(
    const byte_type* IRS_RESTRICT in) noexcept {
    if constexpr (kStep <= kWord) {
      uint64_t word = 0;
      std::memcpy(&word, in, kReads == Reads::kOwn ? kStep : kWord);
      return std::bit_cast<simd::U8x16>(simd::U64x2{word, word});
    } else if constexpr (kTwoWords) {
      uint64_t first;
      uint64_t last;
      std::memcpy(&first, in, sizeof(first));
      std::memcpy(&last, in + kStep - kWord, sizeof(last));
      return std::bit_cast<simd::U8x16>(simd::U64x2{first, last});
    } else {
      return simd::Load<simd::U8x16>(in);
    }
  }

  IRS_FORCE_INLINE static simd::U8x32 Load(
    const byte_type* IRS_RESTRICT in) noexcept {
    if constexpr (kOneLoad) {
      return simd::Load<simd::U8x32>(in + kLow);
    } else {
      const auto low = LoadHalf(in + kLow);
      const auto high = kHigh == kLow ? low : LoadHalf(in + kHigh);
      return __builtin_shufflevector(
        low, high, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17,
        18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31);
    }
  }

  static constexpr uint32_t Index(uint32_t j, uint32_t i, uint32_t lead,
                                  uint32_t bit, uint32_t bits) noexcept {
    const uint32_t byte = bit / 8 + i - lead;
    if (bit >= kValues * W || i < lead || byte > (bit + bits - 1) / 8) {
      return kZeroByte;
    }
    const bool high = j >= kHalfBytes;
    const int32_t at = static_cast<int32_t>(byte) - (high ? kHigh : kLow);
    return (high ? kHalfBytes : 0) +
           static_cast<uint32_t>(kTwoWords && at >= kWord ? at + kHalf - kStep
                                                          : at);
  }
};

template<uint32_t W, typename L>
constexpr uint32_t LeadBytes(uint32_t bit) noexcept {
  return sizeof(L) == sizeof(uint16_t) && W < 8 && bit % 8 == 0;
}

template<uint32_t W, typename L>
constexpr uint32_t FieldStart(uint32_t bit) noexcept {
  return bit % 8 + 8 * LeadBytes<W, L>(bit);
}

template<uint32_t W, typename T, typename StartOf>
IRS_FORCE_INLINE Lanes<T> TakeFields(const Lanes<T>& lanes, StartOf) noexcept {
  constexpr uint32_t kBits = kWordBits<T>;
  constexpr bool kDown =
    sizeof(T) > sizeof(uint16_t) ||
    []<uint32_t... K>(std::integer_sequence<uint32_t, K...>) {
      return ((StartOf{}(K) != 0) && ...);
    }(std::make_integer_sequence<uint32_t, kLaneCount<T>>{});
  if constexpr (kDown) {
    constexpr auto kStarts = LaneValues<T>(StartOf{});
    return simd::ShiftEachDown(lanes, kStarts) & LowMask<T, W>();
  } else {
    constexpr auto kUp =
      LaneValues<T>([](uint32_t k) { return kBits - W - StartOf{}(k); });
    return simd::ShiftEachUp(lanes, kUp) >> (kBits - W);
  }
}

template<uint32_t W, typename T, uint32_t kFirst, uint32_t kValues>
inline constexpr uint32_t kWordAt =
  kValues * W / 8 < sizeof(T)
    ? 0
    : std::min<uint32_t>(kFirst * W / 8, kValues* W / 8 - sizeof(T));

template<uint32_t W, typename T>
inline constexpr bool kInWord = SpanBits(kLaneCount<T> * W) <= kWordBits<T>;

template<uint32_t kStep, typename T>
using StepWord = std::conditional_t<
  kStep == 1, uint8_t,
  std::conditional_t<
    (kStep == 2 && sizeof(T) > 2), uint16_t,
    std::conditional_t<(kStep == 4 && sizeof(T) > 4), uint32_t, T>>>;

template<uint32_t W, typename T>
inline constexpr bool kInPairs =
  sizeof(T) < sizeof(uint64_t) && SpanBits(2 * W) <= 2 * kWordBits<T>;

template<uint32_t W, typename T, uint32_t kFirst, Reads kReads,
         uint32_t kValues>
struct AcrossLanes {
  static constexpr bool kSpills = SpanBits(W) > kWordBits<T>;
  static constexpr bool kHalves = sizeof(T) == sizeof(uint16_t);
  static constexpr uint32_t kBits = kWordBits<T>;
  static constexpr uint32_t kStep = kValues * W / 8;
  static constexpr uint32_t kLoad = kHalves ? kHalfBytes : kVectorBytes;
  static constexpr bool kOwnBytes = kStep >= kLoad;
  static constexpr bool kUsed =
    kSpills &&
    (!kInPairs<W, T> || (sizeof(T) == sizeof(uint32_t) && W >= 29)) &&
    (kOwnBytes || kReads != Reads::kOwn);

  static constexpr uint32_t At(uint32_t half) noexcept {
    const uint32_t first = kFirst + half * (kLaneCount<T> / 2);
    return kOwnBytes ? std::min(first * W / 8, kStep - kLoad) : first * W / 8;
  }
  static constexpr uint32_t Bit(uint32_t k) noexcept {
    const uint32_t half = kHalves ? k / (kLaneCount<T> / 2) : 0;
    return (kFirst + k) * W - 8 * At(half) + half * 8 * kHalfBytes;
  }
  static constexpr uint32_t Start(uint32_t k) noexcept {
    return Bit(k) % kBits;
  }
  static constexpr uint32_t Low(uint32_t k) noexcept {
    return kHalves && Start(k) == 0 ? kLaneCount<T> : Bit(k) / kBits;
  }
  static constexpr uint32_t High(uint32_t k) noexcept {
    return Start(k) + W > kBits ? Bit(k) / kBits + 1 : k;
  }
  static constexpr uint32_t Down(uint32_t k) noexcept {
    return kHalves && Start(k) == 0 ? 1 : Start(k);
  }
  static constexpr uint32_t Up(uint32_t k) noexcept {
    return Start(k) != 0 ? kBits - Start(k) : kHalves ? 0 : kBits - 1;
  }

  static consteval StepReach Reach() noexcept {
    return {.past = kOwnBytes ? 0
                    : kHalves ? W + kLoad - kStep
                              : kLoad - kStep};
  }

  IRS_FORCE_INLINE static Lanes<T> Unpack(
    const byte_type* IRS_RESTRICT in) noexcept {
    Lanes<T> lanes;
    if constexpr (kHalves) {
      using Half = simd::HalfOf<Lanes<T>>;
      lanes =
        simd::Join(simd::Load<Half>(in + At(0)), simd::Load<Half>(in + At(1)));
    } else {
      lanes = simd::Load<Lanes<T>>(in + At(0));
    }
    constexpr auto kDown = LaneValues<T>([](uint32_t k) { return Down(k); });
    constexpr auto kUp = LaneValues<T>([](uint32_t k) { return Up(k); });
    const auto low =
      PickLanes(lanes, Lanes<T>{}, [](uint32_t k) { return Low(k); });
    const auto high =
      PickLanes(lanes, Lanes<T>{}, [](uint32_t k) { return High(k); });
    return (simd::ShiftEachDown(low, kDown) | simd::ShiftEachUp(high, kUp)) &
           LowMask<T, W>();
  }
};

template<uint32_t W, typename T, uint32_t kFirst = 0,
         Reads kReads = Reads::kPast, uint32_t kValues = kWindow>
IRS_FORCE_INLINE Lanes<T> UnpackLanes(
  const byte_type* IRS_RESTRICT in) noexcept {
  static_assert(sizeof(T) > 1 && 0 < W && W < kWordBits<T>);
  using Bytes = StepBytes<W, T, kFirst, kReads, kValues>;
  using Across = AcrossLanes<W, T, kFirst, kReads, kValues>;
  constexpr uint32_t kBits = kWordBits<T>;
  if constexpr (kWholeLanes<W, T>) {
    constexpr uint32_t kCount = std::min(kLaneCount<T>, kValues - kFirst);
    simd::Vec<WholeLane<W>, kLaneCount<T>> lanes{};
    std::memcpy(&lanes, in + kFirst * W / 8, kCount * W / 8);
    return __builtin_convertvector(lanes, Lanes<T>);
  } else if constexpr (kInWord<W, T>) {
    constexpr size_t kStep = kValues * W / 8;
    using Word = StepWord<kStep, T>;
    Word word{};
    std::memcpy(
      &word, in + kWordAt<W, T, kFirst, kValues>,
      kReads == Reads::kOwn ? std::min(kStep, sizeof(Word)) : sizeof(Word));
    return TakeFields<W, T>(
      std::bit_cast<Lanes<T>>(Lanes<Word>{} + word), [](uint32_t k) {
        return Bytes::Bit(k) - 8 * kWordAt<W, T, kFirst, kValues>;
      });
  } else if constexpr (SpanBits(W) <= kBits) {
    const auto lanes = PickBytes<T>(Bytes::Load(in), [](uint32_t j) {
      const uint32_t bit = Bytes::Bit(j / sizeof(T));
      return Bytes::Index(j, j % sizeof(T), LeadBytes<W, T>(bit), bit, W);
    });
    return TakeFields<W, T>(
      lanes, [](uint32_t k) { return FieldStart<W, T>(Bytes::Bit(k)); });
  } else if constexpr (Across::kUsed) {
    return Across::Unpack(in);
  } else if constexpr (kInPairs<W, T>) {
    using Pair = DoubleLane<T>;
    constexpr auto kStarts =
      LaneValues<Pair>([](uint32_t k) { return Bytes::Bit(2 * k) % 8; });
    const Lanes<Pair> pairs =
      PickBytes<Pair>(Bytes::Load(in),
                      [](uint32_t j) {
                        return Bytes::Index(j, j % sizeof(Pair), 0,
                                            Bytes::Bit(j / sizeof(Pair) * 2),
                                            2 * W);
                      }) >>
      kStarts;
    return PickLanes(std::bit_cast<Lanes<T>>(pairs),
                     std::bit_cast<Lanes<T>>(pairs << (kBits - W)),
                     [](uint32_t k) { return k + k % 2 * kLaneCount<T>; }) &
           LowMask<T, W>();
  } else {
    const auto bytes = Bytes::Load(in);
    constexpr auto kDown =
      LaneValues<T>([](uint32_t k) { return 8 + Bytes::Bit(k) % 8; });
    constexpr auto kUp =
      LaneValues<T>([](uint32_t k) { return 8 - Bytes::Bit(k) % 8; });
    const auto low = PickBytes<T>(bytes, [](uint32_t j) {
      return Bytes::Index(j, j % sizeof(T), 1, Bytes::Bit(j / sizeof(T)), W);
    });
    const auto high = PickBytes<T>(bytes, [](uint32_t j) {
      return Bytes::Index(j, j % sizeof(T) + 1, 0, Bytes::Bit(j / sizeof(T)),
                          W);
    });
    return (simd::ShiftEachDown(low, kDown) | simd::ShiftEachUp(high, kUp)) &
           LowMask<T, W>();
  }
}

template<uint32_t W, Reads kReads, uint32_t kValues>
IRS_FORCE_INLINE simd::U8x32 UnpackBytes(
  const byte_type* IRS_RESTRICT in) noexcept {
  static_assert(0 < W && W < 8);
  using Bytes = StepBytes<W, uint8_t, 0, kReads, kValues>;
  if constexpr (W == 1) {
    uint32_t word = 0;
    std::memcpy(&word, in, kValues / 8);
    const auto spread = PickBytes<uint8_t>(
      std::bit_cast<simd::U8x32>(simd::U32x8{} + word),
      [](uint32_t j) { return j / kHalfBytes * kHalfBytes + j / 8; });
    constexpr auto kBit =
      LaneValues<uint8_t>([](uint32_t j) { return 1U << (j % 8); });
    return std::bit_cast<simd::U8x32>((spread & kBit) == kBit) & 1;
  } else if constexpr (W == 4) {
    const auto pairs =
      __builtin_convertvector(Bytes::LoadHalf(in), Lanes<uint16_t>);
    return std::bit_cast<simd::U8x32>((pairs | (pairs << 4)) & 0x0F0F);
  } else {
    const auto bytes = Bytes::Load(in);
    constexpr auto kDown = LaneValues<uint16_t>(
      [](uint32_t k) { return FieldStart<W, uint16_t>(Bytes::Bit(2 * k)); });
    constexpr auto kUp = LaneValues<uint16_t>(
      [](uint32_t k) { return 8 - Bytes::Bit(2 * k + 1) % 8; });
    const auto even = PickBytes<uint16_t>(bytes, [](uint32_t j) {
      const uint32_t bit = Bytes::Bit(j / 2 * 2);
      return Bytes::Index(j, j % 2, LeadBytes<W, uint16_t>(bit), bit, W);
    });
    const auto odd = PickBytes<uint16_t>(bytes, [](uint32_t j) {
      return Bytes::Index(j, j % 2, 0, Bytes::Bit(j / 2 * 2 + 1), W);
    });
    constexpr uint16_t kMask = LowMask<uint16_t, W>();
    return std::bit_cast<simd::U8x32>(
      (simd::ShiftEachDown(even, kDown) & kMask) |
      (simd::ShiftEachUp(odd, kUp) & static_cast<uint16_t>(kMask << 8)));
  }
}

template<uint32_t W, typename T, uint32_t kFirst, Reads kReads,
         uint32_t kValues>
consteval StepReach LanesReach() noexcept {
  using Across = AcrossLanes<W, T, kFirst, kReads, kValues>;
  if constexpr (kReads == Reads::kOwn || kWholeLanes<W, T> ||
                (sizeof(T) == 1 && W == 1)) {
    return {};
  } else if constexpr (sizeof(T) > 1 && kInWord<W, T>) {
    constexpr uint32_t kStep = kValues * W / 8;
    constexpr uint32_t kLoad = sizeof(StepWord<kStep, T>);
    return {.past = kStep < kLoad ? kLoad - kStep : 0};
  } else if constexpr (sizeof(T) > 1 && Across::kUsed) {
    return Across::Reach();
  } else {
    return StepBytes<W, T, kFirst, kReads, kValues>::Reach();
  }
}

template<uint32_t W, typename T, Reads kReads, uint32_t kValues = kGroup>
consteval StepReach ReachOf() noexcept {
  constexpr uint32_t kLast = (kValues - 1) / kLaneCount<T> * kLaneCount<T>;
  return {LanesReach<W, T, 0, kReads, kValues>().before,
          std::max(LanesReach<W, T, 0, kReads, kValues>().past,
                   LanesReach<W, T, kLast, kReads, kValues>().past)};
}

template<uint32_t W, typename T, Reads kReads, uint32_t kValues, typename Visit>
IRS_FORCE_INLINE void UnpackStep(const byte_type* IRS_RESTRICT in,
                                 Visit&& visit) noexcept {
  if constexpr (sizeof(T) == 1) {
    visit.template operator()<0>(UnpackBytes<W, kReads, kValues>(in));
  } else {
    constexpr uint32_t kVectors = (kValues + kLaneCount<T> - 1) / kLaneCount<T>;
    [&]<uint32_t... V>(std::integer_sequence<uint32_t, V...>) IRS_FORCE_INLINE {
      (visit.template operator()<V * kLaneCount<T>>(
         UnpackLanes<W, T, V * kLaneCount<T>, kReads, kValues>(in)),
       ...);
    }(std::make_integer_sequence<uint32_t, kVectors>{});
  }
}

template<uint32_t W>
using PackLane = std::conditional_t<
  (W <= 8), uint8_t,
  std::conditional_t<(W <= 16), uint16_t,
                     std::conditional_t<(W <= 32), uint32_t, uint64_t>>>;

template<uint32_t W>
inline constexpr uint32_t kPackValues =
  std::max(kWindow, kLaneCount<PackLane<W>>);

template<uint32_t W>
inline constexpr uint32_t kPackBytes = kPackValues<W> * W / 8;

template<uint32_t kBytes>
IRS_FORCE_INLINE void StoreBytes(const simd::U8x16& bytes,
                                 byte_type* IRS_RESTRICT out) noexcept {
  static_assert(0 < kBytes && kBytes <= kHalfBytes);
  if constexpr (kBytes == kHalfBytes) {
    simd::Store(out, bytes);
  } else {
    const uint64_t first = std::bit_cast<simd::U64x2>(bytes)[0];
    std::memcpy(out, &first, std::min<size_t>(kBytes, sizeof(first)));
    if constexpr (kBytes > sizeof(first)) {
      const auto end =
        [&]<uint32_t... J>(std::integer_sequence<uint32_t, J...>)
          IRS_FORCE_INLINE {
            return __builtin_shufflevector(
              bytes, bytes, ((J + kBytes - sizeof(first)) % kHalfBytes)...);
          }(std::make_integer_sequence<uint32_t, kHalfBytes>{});
      const uint64_t last = std::bit_cast<simd::U64x2>(end)[0];
      std::memcpy(out + kBytes - sizeof(last), &last, sizeof(last));
    }
  }
}

template<uint32_t kMiddle, uint32_t kEnd, bool kExact>
IRS_FORCE_INLINE void StoreHalves(const simd::U8x32& bytes,
                                  byte_type* IRS_RESTRICT out) noexcept {
  const auto halves = simd::Halves(bytes);
  if constexpr (kEnd <= kHalfBytes) {
    StoreBytes<kExact || kEnd <= sizeof(uint64_t) ? kEnd : kHalfBytes>(
      halves[0] | halves[1], out);
  } else {
    simd::Store(out, halves[0]);
    StoreBytes<kExact ? kEnd - kMiddle : kHalfBytes>(halves[1], out + kMiddle);
  }
}

template<uint32_t G, uint32_t kBit>
struct Granules {
  static constexpr uint32_t kEnd = (kBit + 4 * G + 7) / 8;
  static constexpr bool kOneHalf = kEnd <= kHalfBytes;
  static constexpr bool kShareBytes = G % 8 != 0;
  static constexpr bool kShareHalves =
    !kOneHalf && (kBit != 0 || 2 * G % 8 != 0);

  static constexpr int32_t Bit(int32_t k) noexcept {
    return static_cast<int32_t>(kBit) + k * static_cast<int32_t>(G);
  }
  static constexpr int32_t Byte(int32_t k) noexcept { return Bit(k) >> 3; }
  static constexpr int32_t Last(int32_t k) noexcept {
    return (Bit(k + 1) - 1) >> 3;
  }
  static constexpr uint32_t Shift(int32_t k) noexcept {
    return static_cast<uint32_t>(Bit(k) & 7);
  }
  static constexpr uint32_t kMiddle = static_cast<uint32_t>(Byte(2));

  static constexpr uint32_t Index(uint32_t j, bool odd, bool even) noexcept {
    const auto half = static_cast<int32_t>(j / kHalfBytes);
    const int32_t byte =
      static_cast<int32_t>(j % kHalfBytes) + (kOneHalf ? 0 : Byte(2 * half));
    const auto at = [&](int32_t k, int32_t lane) {
      return static_cast<uint32_t>(half * 16 + lane * 8 + byte - Byte(k));
    };
    const auto has = [&](int32_t k) {
      return Byte(k) <= byte && byte <= Last(k);
    };
    if (even && has(2 * half)) {
      return at(2 * half, 0);
    }
    if (odd && has(2 * half + 1)) {
      return at(2 * half + 1, 1);
    }
    if (odd && kShareHalves && Bit(2 * half) > 0 && has(2 * half - 1)) {
      return at(2 * half - 1, 0);
    }
    return kZeroByte;
  }
};

template<uint32_t G, uint32_t kBit, bool kExact>
IRS_FORCE_INLINE void StoreGranules(const simd::U64x4& even,
                                    const simd::U64x4& odd,
                                    byte_type* IRS_RESTRICT out) noexcept {
  using At = Granules<G, kBit>;
  auto bytes = PickBytes<uint8_t>(
    std::bit_cast<simd::U8x32>(even),
    [](uint32_t j) { return At::Index(j, !At::kShareBytes, true); });
  if constexpr (At::kShareBytes) {
    bytes |=
      PickBytes<uint8_t>(std::bit_cast<simd::U8x32>(odd),
                         [](uint32_t j) { return At::Index(j, true, false); });
  }
  StoreHalves<At::kMiddle, At::kEnd, kExact>(bytes, out);
}

template<uint32_t G, uint32_t kBit>
IRS_FORCE_INLINE simd::U64x4 OddGranules(const simd::U64x4& granules) noexcept {
  if constexpr (Granules<G, kBit>::kShareHalves) {
    return __builtin_shufflevector(granules, granules, 1, 1, 1, 3);
  } else {
    return granules;
  }
}

inline constexpr uint32_t kPackAcrossFrom = 23;

template<uint32_t F, bool kExact>
IRS_FORCE_INLINE void StoreFields(const simd::U32x8& fields,
                                  byte_type* IRS_RESTRICT out) noexcept {
  static_assert(0 < F && F < 32);
  if constexpr (F % 8 == 0) {
    const auto bytes =
      PickBytes<uint8_t>(std::bit_cast<simd::U8x32>(fields), [](uint32_t j) {
        constexpr uint32_t kLane = F / 8;
        const uint32_t half = j / kHalfBytes;
        const uint32_t skip = F <= kHalfBytes ? half * F / 2 : 0;
        const uint32_t i = j % kHalfBytes - skip;
        return j % kHalfBytes < skip || i >= F / 2
                 ? kZeroByte
                 : half * kHalfBytes + i / kLane * 4 + i % kLane;
      });
    StoreHalves<F / 2, F, kExact>(bytes, out);
  } else {
    constexpr uint32_t kUp = 32 - F;
    constexpr auto kRaise =
      LaneValues<uint32_t>([](uint32_t k) { return k % 2 == 0 ? kUp : 0; });
    const auto raised = std::bit_cast<simd::U64x4>(fields << kRaise);
    if constexpr (F % 4 == 0 || F < kPackAcrossFrom) {
      constexpr auto kDown = LaneValues<uint64_t>([](uint32_t k) {
        return kUp - Granules<2 * F, 0>::Shift(static_cast<int32_t>(k));
      });
      const simd::U64x4 granules = raised >> kDown;
      StoreGranules<2 * F, 0, kExact>(granules, OddGranules<2 * F, 0>(granules),
                                      out);
    } else {
      constexpr auto kDown =
        LaneValues<uint64_t>([](uint32_t k) { return kUp + k * (64 - 2 * F); });
      constexpr auto kNextUp = LaneValues<uint64_t>([](uint32_t k) {
        return k == 3 ? 63 : 2 * F * (k + 1) - 64 * k - kUp;
      });
      const simd::U64x4 words =
        (raised >> kDown) |
        (__builtin_shufflevector(raised, raised, 1, 2, 3, 3) << kNextUp);
      if constexpr (kExact) {
        const auto halves = simd::Halves(std::bit_cast<simd::U8x32>(words));
        simd::Store(out, halves[0]);
        StoreBytes<F - kHalfBytes>(halves[1], out + kHalfBytes);
      } else {
        simd::Store(out, words);
      }
    }
  }
}

inline constexpr uint32_t kPackWordsFrom = 55;

template<uint32_t W, bool kExact>
IRS_FORCE_INLINE void PackWords(const uint64_t* IRS_RESTRICT in,
                                byte_type* IRS_RESTRICT out) noexcept {
  static_assert(32 < W && W < 64);
  using simd::U64x4;
  constexpr uint64_t kMask = LowMask<uint64_t, W>();
  constexpr uint32_t kHalf = kWindow / 2;
  const auto first = simd::Load<U64x4>(in);
  const auto last = simd::Load<U64x4>(in + kHalf);
  if constexpr (W % 8 == 0 && W < 56) {
    StoreGranules<W, 0, false>(first, first, out);
    StoreGranules<W, 0, kExact>(last, last, out + W / 2);
  } else if constexpr (W >= kPackWordsFrom) {
    constexpr uint32_t kGap = 64 - W;
    const auto store = [&]<uint32_t kAt>(const U64x4& values,
                                         const U64x4& next) IRS_FORCE_INLINE {
      constexpr auto kDown =
        LaneValues<uint64_t>([](uint32_t k) { return (kAt + k) * kGap; });
      constexpr auto kUp =
        LaneValues<uint64_t>([](uint32_t k) { return W - (kAt + k) * kGap; });
      return ((values & kMask) >> kDown) | (next << kUp);
    };
    simd::Store(out, store.template operator()<0>(
                       first, simd::Load<U64x4>(in + 1) & kMask));
    const U64x4 words = store.template operator()<kHalf>(
      last, __builtin_shufflevector(last, last, 1, 2, 3, 3) &
              U64x4{kMask, kMask, kMask, 0});
    if constexpr (kExact) {
      const auto halves = simd::Halves(std::bit_cast<simd::U8x32>(words));
      simd::Store(out + kVectorBytes, halves[0]);
      StoreBytes<W - kVectorBytes - kHalfBytes>(
        halves[1], out + kVectorBytes + kHalfBytes);
    } else {
      simd::Store(out + kVectorBytes, words);
    }
  } else {
    constexpr uint32_t kBit = 4 * W % 8;
    using First = Granules<W, 0>;
    using Last = Granules<W, kBit>;
    constexpr auto kFirstUp = LaneValues<uint64_t>(
      [](uint32_t k) { return First::Shift(static_cast<int32_t>(k)); });
    constexpr auto kLastUp = LaneValues<uint64_t>(
      [](uint32_t k) { return Last::Shift(static_cast<int32_t>(k)); });
    const U64x4 low = (first & kMask) << kFirstUp;
    StoreGranules<W, 0, false>(low, OddGranules<W, 0>(low), out);
    const U64x4 high = (last & kMask) << kLastUp;
    if constexpr (kBit == 0) {
      StoreGranules<W, 0, kExact>(high, OddGranules<W, 0>(high), out + W / 2);
    } else {
      constexpr U64x4 kOddUp = {Last::Shift(-1), Last::Shift(1), Last::Shift(1),
                                Last::Shift(3)};
      const U64x4 odd =
        (__builtin_shufflevector(simd::Load<U64x4>(in + kHalf - 1), last, 0, 5,
                                 2, 7) &
         kMask)
        << kOddUp;
      StoreGranules<W, kBit, kExact>(high, odd, out + W / 2);
    }
  }
}

template<uint32_t W>
inline constexpr uint32_t kPackPast = std::has_single_bit(W) ? 0
                                      : W == 3 ? kHalfBytes - kPackBytes<W>
                                               : kHalfBytes - 1;

template<uint32_t W, typename L, typename T>
IRS_FORCE_INLINE Lanes<L> LoadInHalves(const T* IRS_RESTRICT in) noexcept {
  constexpr bool kMasks = W < kWordBits<L> && sizeof(L) < sizeof(uint64_t);
  if constexpr (sizeof(L) == sizeof(T)) {
    const auto lanes = simd::Load<Lanes<L>>(in);
    return kMasks ? lanes & LowMask<L, W % kWordBits<L>>() : lanes;
  } else {
    using D = DoubleLane<L>;
    const auto lanes = simd::NarrowInHalves<L>(
      LoadInHalves<W, D>(in), LoadInHalves<W, D>(in + kLaneCount<D>));
    return kMasks && sizeof(D) == sizeof(uint64_t)
             ? lanes & LowMask<L, W % kWordBits<L>>()
             : lanes;
  }
}

template<uint32_t W, typename L, typename T>
IRS_FORCE_INLINE Lanes<L> LoadFields(const T* IRS_RESTRICT in) noexcept {
  const auto lanes = LoadInHalves<W, L>(in);
  constexpr uint32_t kParts = sizeof(T) / sizeof(L);
  if constexpr (kParts == 1) {
    return lanes;
  } else {
    return PickLanes(lanes, lanes, [](uint32_t k) {
      constexpr uint32_t kHalf = kLaneCount<L> / 2;
      constexpr uint32_t kPart = kHalf / kParts;
      return k / kPart % 2 * kHalf + k / (2 * kPart) * kPart + k % kPart;
    });
  }
}

template<uint32_t W, typename T, bool kExact>
IRS_FORCE_INLINE void PackStep(const T* IRS_RESTRICT in,
                               byte_type* IRS_RESTRICT out) noexcept {
  static_assert(0 < W && W < kWordBits<T>);
  if constexpr (W > 32) {
    PackWords<W, kExact>(in, out);
  } else {
    using L = PackLane<W>;
    const auto lanes = LoadFields<W, L>(in);
    if constexpr (W == kWordBits<L>) {
      simd::Store(out, lanes);
    } else if constexpr (W == 1) {
      const uint32_t bits = simd::MoveMask(lanes != 0);
      std::memcpy(out, &bits, sizeof(bits));
    } else if constexpr (sizeof(L) == 1) {
      StoreFields<4 * W, kExact>(
        simd::JoinFields<2 * W>(simd::JoinFields<W>(lanes)), out);
    } else if constexpr (sizeof(L) == 2) {
      StoreFields<2 * W, kExact>(simd::JoinFields<W>(lanes), out);
    } else {
      StoreFields<W, kExact>(lanes, out);
    }
  }
}

template<uint32_t W, typename T, bool kExact>
IRS_FORCE_INLINE void PackGroup(const T* IRS_RESTRICT in,
                                byte_type* IRS_RESTRICT out) noexcept {
  constexpr uint32_t kSteps = kGroup / kPackValues<W>;
  [&]<uint32_t... S>(std::integer_sequence<uint32_t, S...>) IRS_FORCE_INLINE {
    (
      [&] IRS_FORCE_INLINE {
        constexpr bool kLast = S + 1 == kSteps;
        PackStep<W, T, kExact && kLast>(in + S * kPackValues<W>,
                                        out + S * kPackBytes<W>);
      }(),
      ...);
  }(std::make_integer_sequence<uint32_t, kSteps>{});
}

template<uint32_t W>
IRS_FORCE_INLINE void PackWindow(const uint32_t* IRS_RESTRICT in,
                                 byte_type* IRS_RESTRICT out) noexcept {
  static_assert(0 < W && W < 32);
  const auto fields = simd::Load<simd::U32x8>(in) & LowMask<uint32_t, W>();
  if constexpr (W == 1) {
    *out = simd::MoveMask(fields != 0);
  } else {
    StoreFields<W, true>(fields, out);
  }
}

#if defined(__x86_64__)
inline constexpr uint32_t kWideBytes = sizeof(simd::U8x64);

template<typename L>
using WideLanes = Lanes<L, kWideBytes>;

template<typename L, typename ByteOf>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 WideLanes<L> PickWideBytes(
  const simd::U8x64& bytes, ByteOf) noexcept {
  return
    [&]<uint32_t... J>(std::integer_sequence<uint32_t, J...>)
      IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
        constexpr uint64_t kKept =
          (... | (uint64_t{ByteOf{}(J) < kWideBytes} << J));
        if constexpr (kKept == LowMask<uint64_t, kWideBytes>()) {
          return __builtin_bit_cast(
            WideLanes<L>,
            __builtin_shufflevector(bytes, bytes, ByteOf{}(J)...));
        } else {
          simd::U8x64 from = {
            static_cast<uint8_t>(ByteOf{}(J) % kWideBytes)...};
          asm("" : "+v"(from));
          return __builtin_bit_cast(
            WideLanes<L>, _mm512_maskz_permutexvar_epi8(
                            Opaque(kKept), __builtin_bit_cast(__m512i, from),
                            __builtin_bit_cast(__m512i, bytes)));
        }
      }(std::make_integer_sequence<uint32_t, kWideBytes>{});
}

template<uint32_t W, typename T, uint32_t kFirst, uint32_t kValues>
struct WideStepBytes {
  static constexpr uint32_t kCount = kLaneCount<T, kWideBytes>;
  static constexpr uint32_t kStep = kValues * W / 8;
  static constexpr uint32_t kBegin = kFirst * W / 8;
  static constexpr uint32_t kEnd =
    (std::min(kFirst + kCount, kValues) * W + 7) / 8;
  static constexpr bool kInWord = SpanBits(kCount * W) <= kWordBits<T>;
  static constexpr uint32_t kSize =
    kInWord ? static_cast<uint32_t>(sizeof(T))
            : std::max(std::bit_ceil(kEnd - kBegin), kHalfBytes);
  static constexpr bool kOwnBytes = kSize <= kStep;
  static constexpr uint32_t kAt =
    kOwnBytes ? std::min(kBegin, kStep - kSize) : 0;
  static constexpr uint32_t kPast =
    kOwnBytes || kWholeLanes<W, T> ? 0 : kSize - kStep;

  static constexpr uint32_t Bit(uint32_t k) noexcept {
    return (kFirst + k) * W - 8 * kAt;
  }

  static constexpr uint32_t Word(uint32_t k) noexcept {
    return Bit(k) / kWordBits<T>;
  }

  static constexpr uint32_t WordAbove(uint32_t k) noexcept {
    return Bit(k) % kWordBits<T> + W <= kWordBits<T> ? k : Word(k) + 1;
  }

  template<bool kExact>
  IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 static simd::U8x64 Load(
    const byte_type* IRS_RESTRICT in) noexcept {
    constexpr bool kPlain = kOwnBytes || !kExact;
    constexpr uint64_t kKeep = LowMask<uint64_t, std::min(kStep, 64U)>();
    const auto* from = in + kAt;
    if constexpr (kSize == kHalfBytes) {
      return __builtin_bit_cast(
        simd::U8x64,
        _mm512_zextsi128_si512(
          kPlain ? _mm_loadu_si128(reinterpret_cast<const __m128i*>(from))
                 : _mm_maskz_loadu_epi8(kKeep, from)));
    } else if constexpr (kSize == kVectorBytes) {
      return __builtin_bit_cast(
        simd::U8x64,
        _mm512_zextsi256_si512(
          kPlain ? _mm256_loadu_si256(reinterpret_cast<const __m256i*>(from))
                 : _mm256_maskz_loadu_epi8(kKeep, from)));
    } else {
      return __builtin_bit_cast(simd::U8x64,
                                kPlain ? _mm512_loadu_si512(from)
                                       : _mm512_maskz_loadu_epi8(kKeep, from));
    }
  }
};

template<uint32_t W, typename T, typename StartOf>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 WideLanes<T> SplitWideGroups(
  const simd::U8x64& groups, StartOf) noexcept {
  constexpr auto kStarts = LaneValues<uint8_t, kWideBytes>([](uint32_t j) {
    return (StartOf{}(j / sizeof(T)) + j % sizeof(T) * 8) % 64;
  });
  return __builtin_bit_cast(
           WideLanes<T>,
           _mm512_multishift_epi64_epi8(__builtin_bit_cast(__m512i, kStarts),
                                        __builtin_bit_cast(__m512i, groups))) &
         LowMask<T, W>();
}

template<uint32_t W, typename T, uint32_t kFirst, uint32_t kValues, bool kExact>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 WideLanes<T> UnpackWideLanes(
  const byte_type* IRS_RESTRICT in) noexcept {
  static_assert(0 < W && W < kWordBits<T>);
  using Bytes = WideStepBytes<W, T, kFirst, kValues>;
  constexpr uint32_t kBits = kWordBits<T>;
  constexpr uint32_t kCount = Bytes::kCount;
  constexpr uint32_t kFields = sizeof(uint64_t) / sizeof(T);
  if constexpr (kWholeLanes<W, T>) {
    simd::Vec<WholeLane<W>, kCount> lanes{};
    std::memcpy(&lanes, in + Bytes::kBegin, Bytes::kEnd - Bytes::kBegin);
    return __builtin_convertvector(lanes, WideLanes<T>);
  } else if constexpr (Bytes::kInWord) {
    T word{};
    std::memcpy(&word, in + Bytes::kAt,
                kExact ? std::min<size_t>(Bytes::kStep, sizeof(T)) : sizeof(T));
    constexpr auto kStarts = LaneValues<T, kWideBytes>(
      [](uint32_t k) { return Bytes::Bit(k) % kBits; });
    return ((WideLanes<T>{} + word) >> kStarts) & LowMask<T, W>();
  } else {
    const auto bytes = Bytes::template Load<kExact>(in);
    if constexpr (sizeof(T) > 1 && W % 8 == 0) {
      return PickWideBytes<T>(bytes, [](uint32_t j) {
        return j % sizeof(T) < W / 8
                 ? Bytes::Bit(j / sizeof(T)) / 8 + j % sizeof(T)
                 : kWideBytes;
      });
    } else if constexpr (sizeof(T) > 1 && SpanBits(W) <= kBits) {
      constexpr auto kStarts =
        LaneValues<T, kWideBytes>([](uint32_t k) { return Bytes::Bit(k) % 8; });
      const auto lanes = PickWideBytes<T>(bytes, [](uint32_t j) {
        return (Bytes::Bit(j / sizeof(T)) / 8 + j % sizeof(T)) % kWideBytes;
      });
      return (lanes >> kStarts) & LowMask<T, W>();
    } else if constexpr (SpanBits(kFields * W) <= 64) {
      const auto groups = PickWideBytes<uint8_t>(bytes, [](uint32_t j) {
        return (Bytes::Bit(j / 8 * kFields) / 8 + j % 8) % kWideBytes;
      });
      return SplitWideGroups<W, T>(groups, [](uint32_t k) {
        return Bytes::Bit(k / kFields * kFields) % 8 + k % kFields * W;
      });
    } else {
      constexpr auto kStarts = LaneValues<T, kWideBytes>(
        [](uint32_t k) { return Bytes::Bit(k) % kBits; });
      const auto lanes = __builtin_bit_cast(WideLanes<T>, bytes);
      return
        [&]<uint32_t... K>(std::integer_sequence<uint32_t, K...>)
          IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
            return __builtin_elementwise_fshr(
                     __builtin_shufflevector(lanes, lanes,
                                             Bytes::WordAbove(K)...),
                     __builtin_shufflevector(lanes, lanes, Bytes::Word(K)...),
                     kStarts) &
                   LowMask<T, W>();
          }(std::make_integer_sequence<uint32_t, kCount>{});
    }
  }
}

template<typename T>
inline constexpr uint32_t kWideStep =
  std::max(kGroup, kLaneCount<T, kWideBytes>);

template<uint32_t W, typename T, uint32_t kValues>
inline constexpr uint32_t kWidePast = WideStepBytes<W, T, 0, kValues>::kPast;

template<uint32_t W, typename T, uint32_t kValues, bool kExact, typename Visit>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 void UnpackWideStep(
  const byte_type* IRS_RESTRICT in, Visit&& visit) noexcept {
  constexpr uint32_t kCount = kLaneCount<T, kWideBytes>;
  [&]<uint32_t... V>(std::integer_sequence<uint32_t, V...>)
    IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
      (visit.template operator()<V * kCount>(
         UnpackWideLanes<W, T, V * kCount, kValues, kExact>(in)),
       ...);
    }(std::make_integer_sequence<uint32_t, (kValues + kCount - 1) / kCount>{});
}

template<uint32_t kBits, typename V>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 auto JoinWideFields(
  const V& v) noexcept {
  using L = simd::Element<V>;
  using Wide = WideLanes<DoubleLane<L>>;
  if constexpr (sizeof(L) == sizeof(uint8_t)) {
    return __builtin_bit_cast(
      Wide, _mm512_maddubs_epi16(
              _mm512_set1_epi16(static_cast<int16_t>(1 | 1 << (8 + kBits))),
              __builtin_bit_cast(__m512i, v)));
  } else if constexpr (sizeof(L) == sizeof(uint16_t) && kBits < 15) {
    return __builtin_bit_cast(
      Wide, _mm512_madd_epi16(__builtin_bit_cast(__m512i, v),
                              _mm512_set1_epi32(1 | 1 << (16 + kBits))));
  } else {
    constexpr uint32_t kUp = kWordBits<L> - kBits;
    constexpr auto kRaise = LaneValues<L, kWideBytes>(
      [](uint32_t k) { return k % 2 == 0 ? kUp : 0; });
    const V raised = v << kRaise;
    return __builtin_bit_cast(Wide, raised) >> kUp;
  }
}

template<typename L, typename T>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 WideLanes<L> NarrowWide(
  const T* IRS_RESTRICT in) noexcept {
  if constexpr (sizeof(L) == sizeof(T)) {
    WideLanes<L> lanes;
    std::memcpy(&lanes, in, sizeof(lanes));
    return lanes;
  } else {
    using D = DoubleLane<L>;
    constexpr uint32_t kCount = kLaneCount<L, kWideBytes>;
    const auto low = __builtin_bit_cast(WideLanes<L>, NarrowWide<D>(in));
    const auto high =
      __builtin_bit_cast(WideLanes<L>, NarrowWide<D>(in + kCount / 2));
    return [&]<uint32_t... K>(std::integer_sequence<uint32_t, K...>)
             IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
               return __builtin_shufflevector(low, high, (2 * K)...);
             }(std::make_integer_sequence<uint32_t, kCount>{});
  }
}

template<uint32_t W>
inline constexpr uint32_t kPackWideValues = kLaneCount<PackLane<W>, kWideBytes>;

template<uint32_t W>
inline constexpr uint32_t kPackWideBytes = kPackWideValues<W> * W / 8;

template<uint32_t G>
constexpr uint32_t WideGranuleByte(uint32_t j, bool odd, bool even) noexcept {
  if (j >= G) {
    return j;
  }
  for (uint32_t k = 8 * j / G; k <= 8 * j / G + 1 && k < 8; ++k) {
    const uint32_t byte = k * G / 8;
    if ((k % 2 == 0 ? even : odd) && byte <= j && j <= (k * G + G - 1) / 8) {
      return 8 * k + j - byte;
    }
  }
  return kWideBytes;
}

template<uint32_t G>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 simd::U8x64 PlaceWideGranules(
  const simd::U64x8& granules) noexcept {
  const auto bytes = __builtin_bit_cast(simd::U8x64, granules);
  if constexpr (G % 8 == 0) {
    return PickWideBytes<uint8_t>(
      bytes, [](uint32_t j) { return WideGranuleByte<G>(j, true, true); });
  } else {
    return PickWideBytes<uint8_t>(
             bytes,
             [](uint32_t j) { return WideGranuleByte<G>(j, false, true); }) |
           PickWideBytes<uint8_t>(bytes, [](uint32_t j) {
             return WideGranuleByte<G>(j, true, false);
           });
  }
}

template<uint32_t G, uint32_t kUp>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 simd::U8x64 JoinWideWords(
  const simd::U64x8& raised) noexcept {
  constexpr auto kDown = LaneValues<uint64_t, kWideBytes>(
    [](uint32_t k) { return kUp + k * (64 - G); });
  constexpr auto kNextUp = LaneValues<uint64_t, kWideBytes>(
    [](uint32_t k) { return G - k * (64 - G) - kUp; });
  const simd::U64x8 next =
    __builtin_shufflevector(raised, simd::U64x8{}, 1, 2, 3, 4, 5, 6, 7, 8);
  return __builtin_bit_cast(simd::U8x64, (raised >> kDown) | (next << kNextUp));
}

inline constexpr uint32_t kWideWordsFrom = 57;

template<uint32_t W, typename T>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 void PackWideStep(
  const T* IRS_RESTRICT in, byte_type* IRS_RESTRICT out) noexcept {
  static_assert(0 < W && W < kWordBits<T>);
  using L = PackLane<W>;
  auto lanes = NarrowWide<L>(in);
  if constexpr (W == kWordBits<L>) {
    simd::Store(out, lanes);
  } else {
    lanes &= LowMask<L, W>();
    if constexpr (W == 1) {
      const uint64_t bits = _mm512_test_epi8_mask(
        __builtin_bit_cast(__m512i, lanes), __builtin_bit_cast(__m512i, lanes));
      std::memcpy(out, &bits, sizeof(bits));
    } else {
      simd::U8x64 bytes;
      if constexpr (sizeof(L) == sizeof(uint64_t)) {
        if constexpr (W >= kWideWordsFrom) {
          bytes = JoinWideWords<W, 0>(lanes);
        } else {
          constexpr auto kUp = LaneValues<uint64_t, kWideBytes>(
            [](uint32_t k) { return k * W % 8; });
          bytes = PlaceWideGranules<W>(lanes << kUp);
        }
      } else {
        constexpr uint32_t F = W * sizeof(uint32_t) / sizeof(L);
        simd::U32x16 fields;
        if constexpr (sizeof(L) == sizeof(uint8_t)) {
          fields = JoinWideFields<2 * W>(JoinWideFields<W>(lanes));
        } else if constexpr (sizeof(L) == sizeof(uint16_t)) {
          fields = JoinWideFields<W>(lanes);
        } else {
          fields = lanes;
        }
        constexpr uint32_t G = 2 * F;
        constexpr uint32_t kUp = 32 - F;
        constexpr auto kRaise = LaneValues<uint32_t, kWideBytes>(
          [](uint32_t k) { return k % 2 == 0 ? kUp : 0; });
        const auto raised = __builtin_bit_cast(simd::U64x8, fields << kRaise);
        if constexpr (G >= kWideWordsFrom) {
          bytes = JoinWideWords<G, kUp>(raised);
        } else if constexpr (SpanBits(G) - G <= kUp) {
          constexpr auto kDown = LaneValues<uint64_t, kWideBytes>(
            [](uint32_t k) { return kUp - k * G % 8; });
          bytes = PlaceWideGranules<G>(raised >> kDown);
        } else {
          constexpr auto kShift = LaneValues<uint64_t, kWideBytes>(
            [](uint32_t k) { return k * G % 8; });
          bytes = PlaceWideGranules<G>((raised >> kUp) << kShift);
        }
      }
      _mm512_mask_storeu_epi8(out, LowMask<uint64_t, kPackWideBytes<W>>(),
                              __builtin_bit_cast(__m512i, bytes));
    }
  }
}
#endif

}  // namespace irs::bitpack
