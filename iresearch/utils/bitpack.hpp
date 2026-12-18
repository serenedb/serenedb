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
#include <numeric>
#include <type_traits>
#include <utility>

#include "iresearch/types.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"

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

template<typename Word, size_t kLanes, unsigned W,
         size_t kRowBytes = kLanes * sizeof(Word), typename Source>
IRS_FORCE_INLINE void PackRows(byte_type* IRS_RESTRICT out,
                               Source&& source) noexcept {
  using V = Row<Word, kLanes>;
  constexpr unsigned kBits = kWordBits<Word>;
  static_assert(W <= kBits);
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
           simd::Store(out + kBit / kBits * kRowBytes, word);
           if constexpr (kShift + W > kBits) {
             word = v >> (kBits - kShift);
           }
         }
       }()),
       ...);
    }(std::make_integer_sequence<unsigned, kBits>{});
  }
}

template<typename Word, size_t kLanes, unsigned W,
         size_t kRowBytes = kLanes * sizeof(Word), typename Visit>
IRS_FORCE_INLINE void UnpackRows(const byte_type* IRS_RESTRICT in,
                                 Visit&& visit) noexcept {
  using V = Row<Word, kLanes>;
  constexpr unsigned kBits = kWordBits<Word>;
  static_assert(W <= kBits);
  if constexpr (W == 0) {
    const V zero{};
    [&]<unsigned... J>(std::integer_sequence<unsigned, J...>) IRS_FORCE_INLINE {
      (visit.template operator()<J>(zero), ...);
    }(std::make_integer_sequence<unsigned, kBits>{});
  } else {
    V word;
    std::memcpy(&word, in, sizeof(word));
    [&]<unsigned... J>(std::integer_sequence<unsigned, J...>) IRS_FORCE_INLINE {
      (([&] IRS_FORCE_INLINE {
         constexpr unsigned kBit = J * W;
         constexpr unsigned kShift = kBit % kBits;
         V v = word >> kShift;
         if constexpr (kShift + W >= kBits && J + 1 != kBits) {
           std::memcpy(&word, in + (kBit / kBits + 1) * kRowBytes,
                       sizeof(word));
         }
         if constexpr (kShift + W > kBits) {
           v |= word << (kBits - kShift);
         }
         if constexpr (kShift + W != kBits) {
           v &= LowMask<Word, W>();
         }
         visit.template operator()<J>(v);
       }()),
       ...);
    }(std::make_integer_sequence<unsigned, kBits>{});
  }
}

inline constexpr uint32_t kWindow = 8;
inline constexpr uint32_t kMaxPackWindowBits = 16;
inline constexpr uint32_t kMaxWindowBits = 32;

using Window = simd::U32x8;

template<uint32_t W, typename T>
IRS_FORCE_INLINE simd::U64x4 PackPairs(const T* IRS_RESTRICT in) noexcept {
  static_assert(W <= 32);
  simd::Vec<T, kWindow> values;
  std::memcpy(&values, in, sizeof(values));
  const Window v = __builtin_convertvector(values, Window);
  const auto x = std::bit_cast<simd::U64x4>(v & LowMask<uint32_t, W>());
  return ((x >> 32) << W) | (x & 0xFFFFFFFF);
}

template<uint32_t W, bool kSpill, uint32_t kNth>
consteval uint32_t PairSlot(uint32_t word) noexcept {
  uint32_t seen = 0;
  for (uint32_t k = 0; k != kWindow / 2; ++k) {
    const uint32_t bit = 2 * k * W;
    const bool spills = bit % 64 != 0 && bit % 64 + 2 * W > 64;
    const bool here =
      kSpill ? spills && bit / 64 + 1 == word : bit / 64 == word;
    if (here && seen++ == kNth) {
      return k;
    }
  }
  return kWindow / 2;
}

template<uint32_t W, bool kSpill, uint32_t kNth>
IRS_FORCE_INLINE simd::U64x4 PairWords(simd::U64x4 parts) noexcept {
  return __builtin_shufflevector(
    parts, simd::U64x4{}, PairSlot<W, kSpill, kNth>(0),
    PairSlot<W, kSpill, kNth>(1), PairSlot<W, kSpill, kNth>(2),
    PairSlot<W, kSpill, kNth>(3));
}

template<uint32_t W, uint32_t kTerm>
consteval uint32_t TermValue(uint32_t word) noexcept {
  const uint32_t k = word * 64 / W + kTerm;
  const bool starts = kTerm == 0 || k * W < word * 64 + 64;
  return word * 64 < kWindow * W && k < kWindow && starts ? k : kWindow;
}

template<uint32_t W, uint32_t kTerm>
consteval uint64_t TermShift(uint32_t word) noexcept {
  const uint32_t k = TermValue<W, kTerm>(word);
  if (k == kWindow) {
    return 0;
  }
  return kTerm == 0 ? word * 64 - k * W : k * W - word * 64;
}

template<uint32_t W, uint32_t kTerm>
consteval uint64_t TermKeep(uint32_t word) noexcept {
  return TermValue<W, kTerm>(word) == kWindow ? 0 : LowMask<uint64_t, W>();
}

template<uint32_t W, uint32_t kTerm, uint32_t kWord>
IRS_FORCE_INLINE simd::U64x4 TermWords(simd::U64x4 a, simd::U64x4 b) noexcept {
  constexpr simd::U64x4 kKeep = {
    TermKeep<W, kTerm>(kWord), TermKeep<W, kTerm>(kWord + 1),
    TermKeep<W, kTerm>(kWord + 2), TermKeep<W, kTerm>(kWord + 3)};
  constexpr simd::U64x4 kShift = {
    TermShift<W, kTerm>(kWord), TermShift<W, kTerm>(kWord + 1),
    TermShift<W, kTerm>(kWord + 2), TermShift<W, kTerm>(kWord + 3)};
  const simd::U64x4 picked =
    __builtin_shufflevector(a, b, TermValue<W, kTerm>(kWord) % kWindow,
                            TermValue<W, kTerm>(kWord + 1) % kWindow,
                            TermValue<W, kTerm>(kWord + 2) % kWindow,
                            TermValue<W, kTerm>(kWord + 3) % kWindow) &
    kKeep;
  if constexpr (kTerm == 0) {
    return picked >> kShift;
  } else {
    return picked << kShift;
  }
}

template<uint32_t W, uint32_t kWord>
IRS_FORCE_INLINE simd::U64x4 WindowWords(simd::U64x4 a,
                                         simd::U64x4 b) noexcept {
  return TermWords<W, 0, kWord>(a, b) | TermWords<W, 1, kWord>(a, b) |
         TermWords<W, 2, kWord>(a, b);
}

template<uint32_t W>
inline constexpr bool kGatherPack = 39 <= W && W <= 47;

template<uint32_t W, typename T, bool kExact = true>
IRS_FORCE_INLINE void PackWindow(const T* IRS_RESTRICT in,
                                 byte_type* IRS_RESTRICT out) noexcept {
  static_assert(0 < W && W <= 8 * sizeof(T));
  if constexpr (W == 1) {
    simd::Vec<T, kWindow> values;
    std::memcpy(&values, in, sizeof(values));
    *out = simd::MoveMask((values & 1) != 0);
  } else if constexpr (W <= kMaxPackWindowBits) {
    const simd::U64x4 pairs = PackPairs<W>(in);
    const simd::U64x4 shifted = pairs << simd::U64x4{0, 2 * W, 0, 2 * W};
    const uint64_t low = shifted[0] | shifted[1];
    const uint64_t high = shifted[2] | shifted[3];
    if constexpr (W == kMaxPackWindowBits) {
      std::memcpy(out, &low, sizeof(low));
      std::memcpy(out + sizeof(low), &high, sizeof(high));
    } else if constexpr (W > 8) {
      const uint64_t first = low | (high << (4 * W));
      const uint64_t rest = high >> (64 - 4 * W);
      std::memcpy(out, &first, sizeof(first));
      std::memcpy(out + sizeof(first), &rest, W - sizeof(first));
    } else {
      const uint64_t all = low | (high << (4 * W));
      std::memcpy(out, &all, W);
    }
  } else if constexpr (W <= 32) {
    const simd::U64x4 pairs = PackPairs<W>(in);
    constexpr simd::U64x4 kShifts = {0, 2 * W % 64, 4 * W % 64, 6 * W % 64};
    const simd::U64x4 low = pairs << kShifts;
    const simd::U64x4 high = (pairs >> 1) >> (63 - kShifts);
    const simd::U64x4 words =
      PairWords<W, false, 0>(low) | PairWords<W, false, 1>(low) |
      PairWords<W, true, 0>(high) | PairWords<W, true, 1>(high);
    std::memcpy(out, &words, kExact ? W : sizeof(words));
  } else if constexpr (kGatherPack<W>) {
    simd::U64x4 a;
    simd::U64x4 b;
    std::memcpy(&a, in, sizeof(a));
    std::memcpy(&b, in + 4, sizeof(b));
    const simd::U64x4 low = WindowWords<W, 0>(a, b);
    const simd::U64x4 high = WindowWords<W, 4>(a, b);
    std::memcpy(out, &low, sizeof(low));
    std::memcpy(out + sizeof(low), &high,
                (kExact ? W : (W + 7) / 8 * 8) - sizeof(low));
  } else {
    std::array<uint64_t, (W + 7) / 8> words{};
    [&]<uint32_t... K>(std::integer_sequence<uint32_t, K...>) IRS_FORCE_INLINE {
      (([&] IRS_FORCE_INLINE {
         constexpr uint32_t kBit = K * W;
         const uint64_t value = uint64_t{in[K]} & LowMask<uint64_t, W>();
         words[kBit / 64] |= value << (kBit % 64);
         if constexpr (kBit % 64 + W > 64) {
           words[kBit / 64 + 1] |= value >> (64 - kBit % 64);
         }
       }()),
       ...);
    }(std::make_integer_sequence<uint32_t, kWindow>{});
    std::memcpy(out, words.data(), kExact ? W : sizeof(words));
  }
}

template<uint32_t W>
inline constexpr uint32_t kPackWindowWrites = W <= kMaxPackWindowBits ? W
                                              : W <= 32 ? sizeof(simd::U64x4)
                                                        : (W + 7) / 8 * 8;

template<uint32_t W, uint32_t K>
IRS_FORCE_INLINE uint64_t
ExtractWindowValue(const byte_type* IRS_RESTRICT window) noexcept {
  static_assert(0 < W && W <= 64 && K < kWindow);
  constexpr uint32_t kBit = K * W;
  if constexpr (W < 8) {
    uint64_t bytes = 0;
    std::memcpy(&bytes, window, W);
    return (bytes >> kBit) & LowMask<uint64_t, W>();
  } else {
    constexpr uint32_t kAt = kBit / 8 < W - 8 ? kBit / 8 : W - 8;
    constexpr uint32_t kShift = kBit - 8 * kAt;
    uint64_t word = 0;
    std::memcpy(&word, window + kAt, sizeof(word));
    if constexpr (kShift + W <= 64) {
      return (word >> kShift) & LowMask<uint64_t, W>();
    } else {
      uint64_t next = 0;
      std::memcpy(&next, window + kAt + sizeof(word), 1);
      return ((word >> kShift) | (next << (64 - kShift))) &
             LowMask<uint64_t, W>();
    }
  }
}

template<typename L, uint32_t kBytes = sizeof(Window)>
inline constexpr uint32_t kLaneCount = kBytes / sizeof(L);

template<typename L, uint32_t kBytes = sizeof(Window)>
using Lanes = simd::Vec<L, kLaneCount<L, kBytes>>;

template<uint32_t W, typename L>
inline constexpr bool kLanesSpill = W + 8 - std::gcd(W, 8U) > kWordBits<L>;

template<uint32_t W, typename L>
inline constexpr bool kLanesWiden =
  (W == 8 || W == 16 || W == 32) && W < kWordBits<L>;

template<uint32_t W>
using WidenFrom =
  std::conditional_t<W == 8, uint8_t,
                     std::conditional_t<W == 16, uint16_t, uint32_t>>;

template<typename L, uint32_t kCount, uint32_t W, uint32_t kFirst>
consteval simd::Vec<L, kCount> LaneShifts() noexcept {
  return []<uint32_t... K>(std::integer_sequence<uint32_t, K...>) {
    return simd::Vec<L, kCount>{static_cast<L>((kFirst + K) * W % 8)...};
  }(std::make_integer_sequence<uint32_t, kCount>{});
}

template<uint32_t W, uint32_t kFirst>
consteval uint32_t LowByte() noexcept {
  return kFirst * W / 8;
}

template<uint32_t W, typename L, uint32_t kFirst>
consteval uint32_t HighByte() noexcept {
  constexpr uint32_t kCount = kLaneCount<L>;
  return ((kFirst + kCount) * W - 1) / 8 - LowByte<W, kFirst>() < 16
           ? LowByte<W, kFirst>()
           : (kFirst + kCount / 2) * W / 8;
}

template<uint32_t W, typename L, uint32_t kFirst = 0>
inline constexpr bool kLanesFit =
  0 < W && W < kWordBits<L> &&
  ((kFirst + kLaneCount<L> / 2) * W - 1) / 8 - LowByte<W, kFirst>() < 16 &&
  ((kFirst + kLaneCount<L>)*W - 1) / 8 - HighByte<W, L, kFirst>() < 16;

template<uint32_t W, typename L, uint32_t kFirst = 0>
inline constexpr uint32_t kLanesReads =
  kLanesWiden<W, L> ? LowByte<W, kFirst>() + kLaneCount<L> * W / 8
                    : HighByte<W, L, kFirst>() + 16;

template<uint32_t W, typename L, uint32_t kFirst>
consteval uint32_t HighEnd() noexcept {
  return ((kFirst + kLaneCount<L>)*W + 7) / 8;
}

template<uint32_t W, typename L, uint32_t kFirst>
consteval uint32_t LowEnd() noexcept {
  return HighByte<W, L, kFirst>() == LowByte<W, kFirst>()
           ? HighEnd<W, L, kFirst>()
           : ((kFirst + kLaneCount<L> / 2) * W + 7) / 8;
}

template<uint32_t W, typename L, uint32_t kFirst = 0>
inline constexpr bool kLanesExact =
  kLanesWiden<W, L> ||
  HighEnd<W, L, kFirst>() - LowByte<W, kFirst>() <= sizeof(uint64_t);

template<uint32_t W, typename L, uint32_t kFirst = 0>
inline constexpr uint32_t kLanesTailBefore =
  kLanesExact<W, L, kFirst> || LowEnd<W, L, kFirst>() >= 16
    ? 0
    : 16 - LowEnd<W, L, kFirst>();

template<uint32_t W, typename L, uint32_t kFirst, bool kAnchored>
consteval int32_t LowAt() noexcept {
  return kAnchored ? static_cast<int32_t>(LowEnd<W, L, kFirst>()) - 16
                   : static_cast<int32_t>(LowByte<W, kFirst>());
}

template<uint32_t W, typename L, uint32_t kFirst, bool kAnchored>
consteval int32_t HighAt() noexcept {
  return kAnchored ? static_cast<int32_t>(HighEnd<W, L, kFirst>()) - 16
                   : static_cast<int32_t>(HighByte<W, L, kFirst>());
}

template<uint32_t W, typename L, uint32_t kFirst, uint32_t kSkip,
         bool kAnchored>
consteval uint32_t LaneByte(uint32_t j) noexcept {
  const uint32_t k = j / sizeof(L);
  const uint32_t value = kFirst + k;
  const uint32_t byte = value * W / 8 + kSkip + j % sizeof(L);
  if (byte > (value * W + W - 1) / 8) {
    return sizeof(simd::U8x32);
  }
  return static_cast<uint32_t>(
    k < kLaneCount<L> / 2
      ? static_cast<int32_t>(byte) - LowAt<W, L, kFirst, kAnchored>()
      : 16 + static_cast<int32_t>(byte) - HighAt<W, L, kFirst, kAnchored>());
}

template<uint32_t W, typename L, uint32_t kFirst, uint32_t kSkip,
         bool kAnchored>
IRS_FORCE_INLINE Lanes<L> GatherLanes(simd::U8x32 bytes) noexcept {
  return
    [&]<uint32_t... J>(std::integer_sequence<uint32_t, J...>) IRS_FORCE_INLINE {
      return std::bit_cast<Lanes<L>>(__builtin_shufflevector(
        bytes, simd::U8x32{}, LaneByte<W, L, kFirst, kSkip, kAnchored>(J)...));
    }(std::make_integer_sequence<uint32_t, sizeof(simd::U8x32)>{});
}

template<uint32_t W, typename L, uint32_t kFirst = 0, bool kTail = false>
IRS_FORCE_INLINE Lanes<L> UnpackLanes(
  const byte_type* IRS_RESTRICT in) noexcept {
  static_assert(kLanesFit<W, L, kFirst>);
  if constexpr (kLanesWiden<W, L>) {
    simd::Vec<WidenFrom<W>, kLaneCount<L>> narrow;
    std::memcpy(&narrow, in + LowByte<W, kFirst>(), sizeof(narrow));
    return __builtin_convertvector(narrow, Lanes<L>);
  } else {
    constexpr bool kExact = kTail && kLanesExact<W, L, kFirst>;
    constexpr bool kAnchored = kTail && !kExact;
    const simd::U8x32 bytes = [&] IRS_FORCE_INLINE {
      if constexpr (kExact) {
        uint64_t word = 0;
        std::memcpy(&word, in + LowByte<W, kFirst>(),
                    HighEnd<W, L, kFirst>() - LowByte<W, kFirst>());
        const auto lo = std::bit_cast<simd::U8x16>(simd::U64x2{word, 0});
        return __builtin_shufflevector(
          lo, lo, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17,
          18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31);
      } else {
        const auto lo =
          simd::Load<simd::U8x16>(in + LowAt<W, L, kFirst, kAnchored>());
        const auto hi =
          simd::Load<simd::U8x16>(in + HighAt<W, L, kFirst, kAnchored>());
        return __builtin_shufflevector(
          lo, hi, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17,
          18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31);
      }
    }();
    constexpr auto kShifts = LaneShifts<L, kLaneCount<L>, W, kFirst>();
    auto v = GatherLanes<W, L, kFirst, 0, kAnchored>(bytes) >> kShifts;
    if constexpr (kLanesSpill<W, L>) {
      v |= GatherLanes<W, L, kFirst, 1, kAnchored>(bytes) << (8 - kShifts);
    }
    return v & LowMask<L, W>();
  }
}

template<uint32_t W>
inline constexpr uint32_t kWindowReads =
  W <= 4                ? sizeof(uint32_t)
  : W == kMaxWindowBits ? sizeof(Window)
                        : kLanesReads<W, uint32_t>;

template<uint32_t W>
inline constexpr uint32_t kWindowTailBefore =
  W <= 4 || W == kMaxWindowBits ? 0 : kLanesTailBefore<W, uint32_t>;

template<uint32_t W, bool kTail = false>
IRS_FORCE_INLINE Window
UnpackWindow(const byte_type* IRS_RESTRICT in) noexcept {
  static_assert(0 < W && W <= kMaxWindowBits);
  if constexpr (W == kMaxWindowBits) {
    return simd::Load<Window>(in);
  } else if constexpr (W <= 4) {
    uint32_t word = 0;
    std::memcpy(&word, in, kTail ? W : sizeof(word));
    constexpr Window kShifts = {0, W, 2 * W, 3 * W, 4 * W, 5 * W, 6 * W, 7 * W};
    return ((Window{} + word) >> kShifts) & LowMask<uint32_t, W>();
  } else {
    return UnpackLanes<W, uint32_t, 0, kTail>(in);
  }
}

template<uint32_t W, uint32_t kFirst>
consteval uint32_t WordAt(uint32_t k) noexcept {
  return (kFirst + k) * W / kWordBits<uint64_t>;
}

template<uint32_t W>
inline constexpr uint32_t kWordsReads =
  (WordAt<W, kWindow / 2>(0) + 1) * sizeof(uint64_t) + sizeof(simd::U64x4);

template<uint32_t W, uint32_t kFirst>
IRS_FORCE_INLINE simd::U64x4 UnpackWords(
  const byte_type* IRS_RESTRICT in) noexcept {
  static_assert(kMaxWindowBits < W && W < kWordBits<uint64_t>);
  constexpr uint32_t kBase = WordAt<W, kFirst>(0);
  simd::U64x4 low;
  simd::U64x4 high;
  std::memcpy(&low, in + kBase * sizeof(uint64_t), sizeof(low));
  std::memcpy(&high, in + (kBase + 1) * sizeof(uint64_t), sizeof(high));
  low = __builtin_shufflevector(
    low, low, WordAt<W, kFirst>(0) - kBase, WordAt<W, kFirst>(1) - kBase,
    WordAt<W, kFirst>(2) - kBase, WordAt<W, kFirst>(3) - kBase);
  high = __builtin_shufflevector(
    high, high, WordAt<W, kFirst>(0) - kBase, WordAt<W, kFirst>(1) - kBase,
    WordAt<W, kFirst>(2) - kBase, WordAt<W, kFirst>(3) - kBase);
  constexpr simd::U64x4 kShifts = {kFirst * W % 64, (kFirst + 1) * W % 64,
                                   (kFirst + 2) * W % 64,
                                   (kFirst + 3) * W % 64};
  return ((low >> kShifts) | ((high << 1) << (63 - kShifts))) &
         LowMask<uint64_t, W>();
}

inline constexpr uint32_t kSubByteGroup = sizeof(simd::U8x32);

template<uint32_t W>
inline constexpr bool kSubBytes = W == 1 || W == 2 || W == 4;

template<typename F>
consteval simd::U8x32 SubByteLanes(F f) noexcept {
  return [&]<uint32_t... J>(std::integer_sequence<uint32_t, J...>) {
    return simd::U8x32{static_cast<uint8_t>(f(J))...};
  }(std::make_integer_sequence<uint32_t, kSubByteGroup>{});
}

template<uint32_t W>
IRS_FORCE_INLINE simd::U8x32 UnpackSubBytes(
  const byte_type* IRS_RESTRICT in) noexcept {
  static_assert(kSubBytes<W>);
  constexpr uint32_t kPerByte = 8 / W;
  simd::U8x16 bytes{};
  std::memcpy(&bytes, in, kSubByteGroup / kPerByte);
  if constexpr (W == 4) {
    const simd::U8x16 low = bytes & 0x0F;
    const simd::U8x16 high = bytes >> 4;
    return
      [&]<uint32_t... J>(std::integer_sequence<uint32_t, J...>)
        IRS_FORCE_INLINE {
          return __builtin_shufflevector(low, high, (J % 2 * 16 + J / 2)...);
        }(std::make_integer_sequence<uint32_t, kSubByteGroup>{});
  } else {
    const simd::U8x32 spread =
      [&]<uint32_t... J>(std::integer_sequence<uint32_t, J...>)
        IRS_FORCE_INLINE {
          return __builtin_shufflevector(bytes, bytes, (J / kPerByte)...);
        }(std::make_integer_sequence<uint32_t, kSubByteGroup>{});
    if constexpr (W == 1) {
      constexpr auto kBits =
        SubByteLanes([](uint32_t j) { return 1U << (j % 8); });
      return std::bit_cast<simd::U8x32>((spread & kBits) == kBits) & 1;
    } else {
      using Pairs = simd::Vec<uint16_t, kSubByteGroup / 2>;
      const auto masked = std::bit_cast<Pairs>(
        spread & SubByteLanes([](uint32_t j) { return 3U << (2 * (j % 4)); }));
      const auto pick = [&]<uint32_t kShift>() IRS_FORCE_INLINE {
        return std::bit_cast<simd::U8x32>(masked >> kShift) &
               SubByteLanes(
                 [](uint32_t j) { return j % 4 == kShift / 2 ? 3U : 0U; });
      };
      return pick.template operator()<0>() | pick.template operator()<2>() |
             pick.template operator()<4>() | pick.template operator()<6>();
    }
  }
}

#if defined(__x86_64__)
inline constexpr uint32_t kWideBytes = sizeof(simd::U8x64);

template<typename L>
using WideLanes = Lanes<L, kWideBytes>;

template<uint32_t W, typename L, uint32_t kSkip>
consteval uint32_t WideLaneByte(uint32_t j) noexcept {
  const uint32_t k = j / sizeof(L);
  const uint32_t byte = k * W / 8 + kSkip + j % sizeof(L);
  return byte > (k * W + W - 1) / 8 ? kWideBytes : byte;
}

template<uint32_t W, typename L, uint32_t kSkip>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 WideLanes<L> GatherWideLanes(
  simd::U8x64 bytes) noexcept {
  return [&]<uint32_t... J>(std::integer_sequence<uint32_t, J...>)
           IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
             return __builtin_bit_cast(
               WideLanes<L>,
               __builtin_shufflevector(bytes, simd::U8x64{},
                                       WideLaneByte<W, L, kSkip>(J)...));
           }(std::make_integer_sequence<uint32_t, kWideBytes>{});
}

template<uint32_t W>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 simd::U8x64 SplitWideBytes(
  simd::U8x64 bytes) noexcept {
  static_assert(0 < W && W < 8);
  const auto groups =
    [&]<uint32_t... J>(std::integer_sequence<uint32_t, J...>)
      IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
        return __builtin_shufflevector(
          bytes, bytes,
          (J % 8 < W ? static_cast<int>(J / 8 * W + J % 8) : -1)...);
      }(std::make_integer_sequence<uint32_t, kWideBytes>{});
  constexpr auto kStarts =
    []<uint32_t... J>(std::integer_sequence<uint32_t, J...>) {
      return simd::U8x64{static_cast<uint8_t>(J % 8 * W)...};
    }(std::make_integer_sequence<uint32_t, kWideBytes>{});
  const auto fields = __builtin_bit_cast(
    simd::U8x64,
    _mm512_multishift_epi64_epi8(__builtin_bit_cast(__m512i, kStarts),
                                 __builtin_bit_cast(__m512i, groups)));
  return fields & LowMask<uint8_t, W>();
}

template<uint32_t W, typename L, uint32_t kValues = kLaneCount<L, kWideBytes>>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 WideLanes<L> UnpackWideLanes(
  const byte_type* IRS_RESTRICT in) noexcept {
  static_assert(0 < W && W < kWordBits<L>);
  constexpr uint32_t kCount = kLaneCount<L, kWideBytes>;
  static_assert(kValues <= kCount);
  if constexpr (kLanesWiden<W, L>) {
    static_assert(kValues == kCount);
    simd::Vec<WidenFrom<W>, kCount> narrow;
    std::memcpy(&narrow, in, sizeof(narrow));
    return __builtin_convertvector(narrow, WideLanes<L>);
  } else {
    constexpr uint32_t kBytes = kValues * W / 8;
    const auto bytes = __builtin_bit_cast(
      simd::U8x64, _mm512_maskz_loadu_epi8((uint64_t{1} << kBytes) - 1, in));
    if constexpr (std::is_same_v<L, uint8_t>) {
      return SplitWideBytes<W>(bytes);
    } else {
      constexpr auto kShifts = LaneShifts<L, kCount, W, 0>();
      auto v = GatherWideLanes<W, L, 0>(bytes);
      if constexpr (kLanesSpill<W, L>) {
        v = __builtin_elementwise_fshr(GatherWideLanes<W, L, sizeof(L)>(bytes),
                                       v, kShifts);
      } else {
        v = v >> kShifts;
      }
      return v & LowMask<L, W>();
    }
  }
}

template<uint32_t W>
IRS_FORCE_INLINE uint64_t
DepositByteWindow(const byte_type* IRS_RESTRICT in) noexcept {
  static_assert(0 < W && W < 8);
  uint64_t word = 0;
  std::memcpy(&word, in, sizeof(word));
  return _pdep_u64(word, uint64_t{0x0101010101010101} * LowMask<uint8_t, W>());
}
#endif

}  // namespace irs::bitpack
