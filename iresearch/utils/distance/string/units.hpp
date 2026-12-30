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

#include <absl/base/internal/endian.h>
#include <simdutf.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/bits/count_zeros.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/icu/segment/case.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::string_distance {

inline constexpr size_t kBlock = sizeof(simd::U8x16);
inline constexpr size_t kWordBits = 64;
inline constexpr uint8_t kNonAscii = 0x80;
inline constexpr uint8_t kFourByteLead = 0xF0;
inline constexpr size_t kDecodeWindow = 8;
inline constexpr size_t kDecodeMargin = 72;
inline constexpr size_t kWindowBytes = 1024;

IRS_FORCE_INLINE inline std::span<const uint8_t> AsBytes(
  std::string_view text) noexcept {
  return {reinterpret_cast<const uint8_t*>(text.data()), text.size()};
}

inline bool IsNarrow(TextUnit unit, std::string_view text) noexcept {
  return unit != TextUnit::Character ||
         utf8_utils::IsAscii(text.data(), text.size());
}

template<typename V>
IRS_FORCE_INLINE V ToLower(const V& bytes) noexcept {
  return analysis::casing::CaseConvertAscii<true>(bytes);
}

inline constexpr auto kShiftDown = [] {
  std::array<uint8_t, 2 * kBlock> indexes{};
  for (size_t i = 0; i < indexes.size(); ++i) {
    indexes[i] = static_cast<uint8_t>(i < kBlock ? i : kNonAscii);
  }
  return indexes;
}();

IRS_FORCE_INLINE inline simd::U8x16 LoadBlock(const uint8_t* data, size_t size,
                                              size_t offset) noexcept {
  if (offset + kBlock <= size) [[likely]] {
    return simd::Load<simd::U8x16>(data + offset);
  }
  if (offset >= size) {
    return {};
  }
  if (size >= kBlock) {
    return simd::Lookup16(
      simd::Load<simd::U8x16>(data + size - kBlock),
      simd::Load<simd::U8x16>(kShiftDown.data() + offset + kBlock - size));
  }
  constexpr size_t kHalf = sizeof(uint64_t);
  const uint8_t* from = data + offset;
  const size_t left = size - offset;
  if (left < kHalf) {
    return std::bit_cast<simd::U8x16>(simd::U64x2{LoadPartial64(from, left)});
  }
  return std::bit_cast<simd::U8x16>(
    simd::U64x2{absl::little_endian::Load64(from),
                absl::little_endian::Load64(from + left - kHalf) >>
                  (8 * (kBlock - 1 - left)) >> 8});
}

IRS_FORCE_INLINE inline bool IsShort(uint32_t size) noexcept {
  return size - 1 < kBlock;
}

IRS_FORCE_INLINE inline simd::U8x16 LoadShort(const char* data,
                                              uint32_t size) noexcept {
  const uint32_t stored =
    std::max<uint32_t>(size, duckdb::string_t::INLINE_LENGTH);
  const uint64_t end =
    absl::little_endian::Load64(data + stored - sizeof(uint64_t));
  return std::bit_cast<simd::U8x16>(simd::U64x2{
    absl::little_endian::Load64(data), end >> (8 * (kBlock - stored))});
}

template<typename Block>
IRS_FORCE_INLINE uint64_t Continuations(const Block& block) noexcept {
  return simd::MoveMask((block & uint8_t{0xC0}) == kNonAscii);
}

inline constexpr size_t kCountedBytes = 8 * kBlock;

[[gnu::pure]] IRS_NO_INLINE inline size_t CountContinuations(
  const uint8_t* data, size_t blocks) noexcept {
  using Block = simd::U8x32;
  constexpr size_t kMostBlocks = std::numeric_limits<uint8_t>::max();
  size_t count = 0;
  while (blocks != 0) {
    const size_t taken = std::min(blocks, kMostBlocks);
    std::array<Block, kCountedBytes / sizeof(Block)> counts{};
    for (size_t i = 0; i < taken; ++i) {
      for (Block& continuations : counts) {
        continuations -= std::bit_cast<Block>(
          (simd::Load<Block>(data) & uint8_t{0xC0}) == kNonAscii);
        data += sizeof(Block);
      }
    }
    for (const Block& continuations : counts) {
      count += __builtin_reduce_add(__builtin_convertvector(
        continuations, simd::Vec<uint32_t, sizeof(Block)>));
    }
    blocks -= taken;
  }
  return count;
}

struct CountStepAxis : Axis<kBlock, 2 * kBlock, 4 * kBlock> {
  static constexpr size_t Of(size_t size) noexcept {
    return size <= 2 * kBlock   ? kBlock
           : size <= 4 * kBlock ? 2 * kBlock
                                : 4 * kBlock;
  }
};

inline size_t CountUnits(TextUnit unit, std::string_view text) noexcept {
  const size_t size = text.size();
  if (unit != TextUnit::Character || size == 0) {
    return size;
  }
  const uint8_t* data = AsBytes(text).data();
  if (size < kBlock) {
    return size - static_cast<size_t>(
                    std::popcount(Continuations(LoadBlock(data, size, 0))));
  }
  return Resolve<CountStepAxis>(size, [&]<size_t kStep> IRS_FORCE_INLINE {
    using Block = simd::Vec<uint8_t, kStep>;
    size_t skipped = 0;
    size_t at = 0;
    if (kStep == 4 * kBlock && size > 4 * kCountedBytes) {
      const size_t blocks = (size - 1) / kCountedBytes;
      skipped = CountContinuations(data, blocks);
      at = blocks * kCountedBytes;
    }
    for (; at + kStep < size; at += kStep) {
      skipped += static_cast<size_t>(
        std::popcount(Continuations(simd::Load<Block>(data + at))));
    }
    const uint64_t last = Continuations(simd::Load<Block>(data + size - kStep));
    return size - skipped -
           static_cast<size_t>(std::popcount(last >> (at + kStep - size)));
  });
}

IRS_FORCE_INLINE inline size_t CountStoredUnits(
  TextUnit unit, const duckdb::string_t& text) noexcept {
  const uint32_t size = text.GetSize();
  if (unit != TextUnit::Character || !IsShort(size)) {
    return CountUnits(unit, text.AsView());
  }
  return size - static_cast<size_t>(
                  std::popcount(Continuations(LoadShort(DataOf(text), size))));
}

IRS_FORCE_INLINE inline bool Splits(TextUnit unit, std::string_view text,
                                    size_t at) noexcept {
  return unit == TextUnit::Character && at < text.size() &&
         utf8_utils::IsContinuation(static_cast<uint8_t>(text[at]));
}

inline std::string_view TakeWindow(TextUnit unit, std::string_view& text,
                                   size_t most) noexcept {
  size_t size = std::min(text.size(), most);
  while (size != 0 && Splits(unit, text, size)) {
    --size;
  }
  if (size == 0) {
    size = std::min(text.size(), most);
    while (Splits(unit, text, size)) {
      ++size;
    }
  }
  const std::string_view window = text.substr(0, size);
  text.remove_prefix(size);
  return window;
}

struct SupplementaryCodes {
  static constexpr size_t kMost = 128;
  static constexpr char16_t kUnknown = 0xD800;
  static constexpr char16_t kFirst = kUnknown + 1;

  std::array<char32_t, kMost> characters;
  std::array<uint8_t, 256> slots{};
  size_t count = 0;
  bool complete = true;

  void Clear() noexcept {
    count = 0;
    complete = true;
  }

  char16_t Find(char32_t character) const noexcept {
    const size_t index = slots[character % slots.size()];
    if (!Owns(index, character)) {
      return kUnknown;
    }
    if (characters[index] == character) [[likely]] {
      return static_cast<char16_t>(kFirst + index);
    }
    return Search(character);
  }

  char16_t Add(char32_t character) noexcept {
    const char16_t code = Find(character);
    if (code != kUnknown) {
      return code;
    }
    if (count == kMost) {
      complete = false;
      return kUnknown;
    }
    uint8_t& slot = slots[character % slots.size()];
    if (!Owns(slot, character)) {
      slot = static_cast<uint8_t>(count);
    }
    characters[count] = character;
    return static_cast<char16_t>(kFirst + count++);
  }

 private:
  IRS_FORCE_INLINE bool Owns(size_t index, char32_t character) const noexcept {
    return index < count && (characters[index] ^ character) % slots.size() == 0;
  }

  IRS_NO_INLINE char16_t Search(char32_t character) const noexcept {
    using Characters = simd::Vec<uint32_t, kBlock>;
    for (size_t at = 0; at < count; at += kBlock) {
      const uint32_t known = (1U << std::min(kBlock, count - at)) - 1;
      const uint32_t same =
        simd::MoveMask(simd::Load<Characters>(characters.data() + at) ==
                       static_cast<uint32_t>(character)) &
        known;
      if (same != 0) {
        const size_t index = at + static_cast<size_t>(std::countr_zero(same));
        return static_cast<char16_t>(kFirst + index);
      }
    }
    return kUnknown;
  }
};

enum class Side : uint8_t {
  Pattern,
  Text,
};

template<typename Unit>
struct UnitCodes {
  static constexpr Unit kFolded = kNonAscii;

  IRS_FORCE_INLINE Unit Of(uint32_t character) const noexcept {
    if constexpr (sizeof(Unit) == 1) {
      return static_cast<Unit>(std::min<uint32_t>(character, kFolded));
    } else {
      return static_cast<Unit>(character);
    }
  }
};

template<>
struct UnitCodes<char16_t> {
  SupplementaryCodes* codes = nullptr;
  Side side = Side::Text;

  IRS_FORCE_INLINE char16_t Of(uint32_t character) const noexcept {
    if (character <= 0xFFFF || !codes) [[likely]] {
      return static_cast<char16_t>(character);
    }
    return side == Side::Pattern ? codes->Add(character)
                                 : codes->Find(character);
  }
};

template<typename Unit>
size_t DecodeOneByOne(std::string_view text, Unit* out,
                      const UnitCodes<Unit>& codes) noexcept {
  size_t size = 0;
  for (size_t at = 0; at < text.size();) {
    const auto lead = static_cast<uint8_t>(text[at]);
    size_t length = 1;
    while (
      at + length < text.size() &&
      utf8_utils::IsContinuation(static_cast<uint8_t>(text[at + length]))) {
      ++length;
    }
    if (!utf8_utils::IsContinuation(lead)) {
      uint32_t character;
      if (utf8_utils::DecodeWellFormed(text.data() + at, length, character) !=
          (lead < kNonAscii ? 1 : length)) {
        character = utf8_utils::kReplacementChar32;
      }
      out[size++] = codes.Of(character);
    }
    at += length;
  }
  return size;
}

inline constexpr uint32_t kBlockBits = 0xFFFF;

template<int kBytes>
IRS_FORCE_INLINE simd::U8x16 ShiftBlocks(const simd::U8x16& before,
                                         const simd::U8x16& block,
                                         const simd::U8x16& next) noexcept {
  return [&]<int... I>(std::integer_sequence<int, I...>) IRS_FORCE_INLINE {
    constexpr int kSize = kBlock;
    if constexpr (kBytes < 0) {
      return __builtin_shufflevector(before, block, (I + kSize + kBytes)...);
    } else {
      return __builtin_shufflevector(block, next, (I + kBytes)...);
    }
  }(std::make_integer_sequence<int, kBlock>{});
}

template<typename Table>
IRS_FORCE_INLINE simd::U8x16 LookUpHalves(const Table& table,
                                          uint32_t mask) noexcept {
  constexpr simd::U8x16 kHalves = {0, 0, 0, 0, 0, 0, 0, 0,
                                   8, 8, 8, 8, 8, 8, 8, 8};
  return simd::Join(simd::Load<simd::U8x8>(table[mask & 0xFF].data()),
                    simd::Load<simd::U8x8>(table[mask >> 8].data())) +
         kHalves;
}

namespace damage {

inline constexpr uint8_t kTooShort = 1 << 0;
inline constexpr uint8_t kTooLong = 1 << 1;
inline constexpr uint8_t kOverlong3 = 1 << 2;
inline constexpr uint8_t kTooLarge = 1 << 3;
inline constexpr uint8_t kSurrogate = 1 << 4;
inline constexpr uint8_t kOverlong2 = 1 << 5;
inline constexpr uint8_t kOverlong4 = 1 << 6;
inline constexpr uint8_t kFarTooLarge = 1 << 6;
inline constexpr uint8_t kInside = 1 << 7;
inline constexpr uint8_t kFourBytes = kTooLarge;
inline constexpr uint8_t kAnyLow = kTooShort | kTooLong | kInside;
inline constexpr uint8_t kLarge = kAnyLow | kTooLarge | kFarTooLarge;
inline constexpr uint8_t kAnyNext = kTooLong | kOverlong2 | kInside;

inline constexpr simd::U8x16 kByHigh = {
  kTooLong,
  kTooLong,
  kTooLong,
  kTooLong,
  kTooLong,
  kTooLong,
  kTooLong,
  kTooLong,
  kInside,
  kInside,
  kInside,
  kInside,
  kTooShort | kOverlong2,
  kTooShort,
  kTooShort | kOverlong3 | kSurrogate,
  kTooShort | kTooLarge | kFarTooLarge | kOverlong4};
inline constexpr simd::U8x16 kByLow = {
  kAnyLow | kOverlong2 | kOverlong3 | kOverlong4,
  kAnyLow | kOverlong2,
  kAnyLow,
  kAnyLow,
  kAnyLow | kTooLarge,
  kLarge,
  kLarge,
  kLarge,
  kLarge,
  kLarge,
  kLarge,
  kLarge,
  kLarge,
  kLarge | kSurrogate,
  kLarge,
  kLarge};
inline constexpr simd::U8x16 kByNext = {
  kTooShort,
  kTooShort,
  kTooShort,
  kTooShort,
  kTooShort,
  kTooShort,
  kTooShort,
  kTooShort,
  kAnyNext | kOverlong3 | kOverlong4 | kFarTooLarge,
  kAnyNext | kOverlong3 | kTooLarge,
  kAnyNext | kSurrogate | kTooLarge,
  kAnyNext | kSurrogate | kTooLarge,
  kTooShort,
  kTooShort,
  kTooShort,
  kTooShort};

}  // namespace damage

template<typename Unit>
struct BlockDecoder {
  using Block = simd::U8x16;

  Unit* out;
  const UnitCodes<Unit>& codes;
  size_t size = 0;

  template<bool kSupplementary, typename At>
  IRS_FORCE_INLINE bool Step(const uint8_t* text, At&& at,
                             uint32_t inside) noexcept {
    constexpr uint8_t kMarks = kSupplementary ? 0 : damage::kFourBytes;
    constexpr uint8_t kLowThree = 0x07;
    constexpr uint8_t kLowFour = 0x0F;
    constexpr uint8_t kLowSix = 0x3F;
    const auto up = []<int kBits>(const Block& bytes) IRS_FORCE_INLINE {
      using Wide = simd::Vec<uint16_t, kBlock / 2>;
      return std::bit_cast<Block>(std::bit_cast<Wide>(bytes) << kBits) &
             static_cast<uint8_t>(0xFF << kBits);
    };
    const auto down = []<int kBits>(const Block& bytes) IRS_FORCE_INLINE {
      using Wide = simd::Vec<uint16_t, kBlock / 2>;
      return std::bit_cast<Block>(std::bit_cast<Wide>(bytes) >> kBits) &
             static_cast<uint8_t>(0xFF >> kBits);
    };
    const Block first = at.template operator()<0>();
    const Block second = at.template operator()<1>();
    const Block third = at.template operator()<2>();
    Block follows = __builtin_elementwise_sub_sat(
      at.template operator()<-1>(), Block{} + uint8_t{0xE0 - 0x80});
    if constexpr (kSupplementary) {
      follows |= __builtin_elementwise_sub_sat(at.template operator()<-2>(),
                                               Block{} + uint8_t{0xF0 - 0x80});
    }
    const Block damaged =
      (simd::Lookup16(damage::kByHigh, down.template operator()<4>(first)) &
       simd::Lookup16(damage::kByLow | kMarks, first & kLowFour) &
       simd::Lookup16(damage::kByNext | kMarks,
                      down.template operator()<4>(second))) ^
      (follows & kNonAscii);
    if (simd::AnyLane(damaged)) [[unlikely]] {
      return false;
    }
    const auto lead = std::bit_cast<simd::I8x16>(first) < 0;
    const auto wide = first >= uint8_t{0xE0};
    const Block low_second = second & kLowSix;
    const Block low_third = third & kLowSix;
    Block low = wide ? up.template operator()<6>(second) | low_third
                     : up.template operator()<6>(first) | low_second;
    Block high = wide ? up.template operator()<4>(first) |
                          down.template operator()<2>(low_second)
                      : down.template operator()<2>(first) & kLowThree;
    Block top{};
    const auto widest = first >= kFourByteLead;
    if constexpr (kSupplementary && sizeof(Unit) == 1) {
      high |= std::bit_cast<Block>(widest);
    } else if constexpr (kSupplementary && sizeof(Unit) == sizeof(char32_t)) {
      const Block low_fourth = at.template operator()<3>() & kLowSix;
      low = widest ? up.template operator()<6>(third) | low_fourth : low;
      high = widest ? up.template operator()<4>(second) |
                        down.template operator()<2>(low_third)
                    : high;
      top = std::bit_cast<Block>(widest) &
            (up.template operator()<2>(first & kLowThree) |
             down.template operator()<4>(low_second));
    }
    low = lead ? low : first;
    high = std::bit_cast<Block>(lead) & high;
    const uint32_t starts = simd::MoveMask(std::bit_cast<simd::I8x16>(first) >=
                                           static_cast<int8_t>(0xC0)) &
                            inside;
    const Block order = LookUpHalves(duckdb::SET_BIT_POSITIONS, starts);
    Put(simd::Lookup16(low, order), simd::Lookup16(high, order),
        kSupplementary ? simd::Lookup16(top, order) : top,
        static_cast<size_t>(std::popcount(starts & 0xFF)));
    if constexpr (kSupplementary && sizeof(Unit) == sizeof(char16_t)) {
      for (uint32_t left = simd::MoveMask(widest) & inside; left != 0;
           left &= left - 1) {
        const uint8_t* character = text + std::countr_zero(left);
        const uint32_t before = starts & (left ^ (left - 1)) >> 1;
        out[size + static_cast<size_t>(std::popcount(before))] =
          codes.Of(utf8_utils::ToChar32(character));
      }
    }
    size += static_cast<size_t>(std::popcount(starts));
    return true;
  }

  IRS_FORCE_INLINE void Put(const Block& low, const Block& high,
                            const Block& top, size_t second) noexcept {
    const auto lows = simd::Halves(low);
    const auto highs = simd::Halves(high);
    const auto tops = simd::Halves(top);
    const auto put = [&](size_t half, Unit* to) IRS_FORCE_INLINE {
      using Units = simd::Vec<uint16_t, kDecodeWindow>;
      const Units units = std::bit_cast<Units>(
        __builtin_shufflevector(lows[half], highs[half], 0, 8, 1, 9, 2, 10, 3,
                                11, 4, 12, 5, 13, 6, 14, 7, 15));
      if constexpr (sizeof(Unit) == sizeof(char32_t)) {
        using Wide = simd::U32x8;
        simd::Store(to, __builtin_convertvector(units, Wide) |
                          __builtin_convertvector(tops[half], Wide) << 16);
      } else if constexpr (sizeof(Unit) == sizeof(char16_t)) {
        simd::Store(to, units);
      } else {
        simd::Store(
          to, __builtin_convertvector(
                __builtin_elementwise_min(units, Units{} + uint16_t{kNonAscii}),
                simd::U8x8));
      }
    };
    put(0, out + size);
    put(1, out + size + second);
  }
};

template<typename Unit>
size_t DecodeBlocks(std::string_view text, Unit* out,
                    const UnitCodes<Unit>& codes) noexcept {
  const uint8_t* const data = AsBytes(text).data();
  const size_t size = text.size();
  if (size == 0 || utf8_utils::IsContinuation(data[0])) {
    return 0;
  }
  BlockDecoder<Unit> decoder{.out = out, .codes = codes};
  size_t at = 0;
  const auto run = [&]<bool kSupplementary> IRS_FORCE_INLINE {
    constexpr size_t kReach = 3;
    const auto edge = [&](const simd::U8x16& before) IRS_FORCE_INLINE {
      const auto block = LoadBlock(data, size, at);
      const auto next = LoadBlock(data, size, at + kBlock);
      const auto padded = simd::Join(block, next);
      const auto shifted = [&]<int kBytes> IRS_FORCE_INLINE {
        return ShiftBlocks<kBytes>(before, block, next);
      };
      return decoder.template Step<kSupplementary>(
        reinterpret_cast<const uint8_t*>(&padded), shifted,
        (1U << std::min(kBlock, size - at)) - 1);
    };
    if (at == 0) {
      if (!edge(simd::U8x16{})) {
        return false;
      }
      at = kBlock;
    }
    for (; at + kBlock + kReach <= size; at += kBlock) {
      const auto load = [&]<int kBytes> IRS_FORCE_INLINE {
        return simd::Load<simd::U8x16>(data + at + kBytes);
      };
      if (!decoder.template Step<kSupplementary>(data + at, load, kBlockBits)) {
        return false;
      }
    }
    for (; at < size; at += kBlock) {
      if (!edge(simd::Load<simd::U8x16>(data + at - kBlock))) {
        return false;
      }
    }
    return true;
  };
  constexpr bool kExpectsBasic = sizeof(Unit) != sizeof(char32_t);
  const bool complete = (kExpectsBasic && run.template operator()<false>()) ||
                        run.template operator()<true>();
  return complete ? decoder.size : 0;
}

inline size_t DecodeWindow(std::string_view window, char32_t* out) noexcept {
  constexpr size_t kStep = 64;
  constexpr size_t kAhead = 4;
  static_assert(kStep + kAhead <= kDecodeMargin);
  if (!HasAvx512() || window.size() <= kStep || window.size() > kWindowBytes) {
    return DecodeBlocks(window, out, UnitCodes<char32_t>{});
  }
  const size_t size = (window.size() + kStep - 1) / kStep * kStep + kAhead;
  const size_t padding = size - window.size();
  std::array<char, kWindowBytes + kDecodeMargin> bytes;
  std::memcpy(bytes.data(), window.data(), window.size());
  std::memset(bytes.data() + window.size(), 0, padding);
  const size_t converted =
    simdutf::convert_utf8_to_utf32(bytes.data(), size, out);
  return converted == 0 ? 0 : converted - padding;
}

inline void MapCharacters(std::span<const char32_t> characters, char16_t* out,
                          const UnitCodes<char16_t>& codes) noexcept {
  using Characters = simd::Vec<uint32_t, kBlock>;
  constexpr uint32_t kMostBasic = 0xFFFF;
  const auto store = [&](size_t at, const Characters& units) IRS_FORCE_INLINE {
    simd::Store(out + at,
                __builtin_convertvector(units, simd::Vec<uint16_t, kBlock>));
  };
  if (!codes.codes) {
    for (size_t at = 0; at < characters.size(); at += kBlock) {
      store(at, simd::Load<Characters>(characters.data() + at));
    }
    return;
  }
  SupplementaryCodes& known = *codes.codes;
  const bool is_text = codes.side == Side::Text;
  for (size_t from = 0; from < characters.size(); from += kWordBits) {
    const size_t size = std::min(kWordBits, characters.size() - from);
    uint64_t supplementary = 0;
    for (size_t at = 0; at < size; at += kBlock) {
      const auto block = simd::Load<Characters>(characters.data() + from + at);
      store(from + at, block);
      supplementary |= uint64_t{simd::MoveMask(block > kMostBasic)} << at;
    }
    supplementary &= ~uint64_t{0} >> (kWordBits - size);
    if (is_text &&
        static_cast<size_t>(std::popcount(supplementary)) > 2 * known.count) {
      for (size_t at = 0; at < size; at += kBlock) {
        const auto block =
          simd::Load<Characters>(characters.data() + from + at);
        Characters units =
          block > kMostBasic
            ? Characters{} + uint32_t{SupplementaryCodes::kUnknown}
            : block;
        for (uint32_t i = 0; i < known.count; ++i) {
          units = block == static_cast<uint32_t>(known.characters[i])
                    ? Characters{} + (SupplementaryCodes::kFirst + i)
                    : units;
        }
        store(from + at, units);
      }
      continue;
    }
    for (; supplementary != 0; supplementary &= supplementary - 1) {
      const size_t at =
        from + static_cast<size_t>(std::countr_zero(supplementary));
      out[at] =
        is_text ? known.Find(characters[at]) : known.Add(characters[at]);
    }
  }
}

template<typename Unit>
size_t DecodeWindows(std::string_view text, Unit* out,
                     const UnitCodes<Unit>& codes) noexcept {
  size_t decoded = 0;
  while (!text.empty()) {
    const auto window = TakeWindow(TextUnit::Character, text, kWindowBytes);
    size_t size;
    if constexpr (sizeof(Unit) == sizeof(char32_t)) {
      size = DecodeWindow(window, out + decoded);
    } else {
      std::array<char32_t, kWindowBytes + kDecodeMargin> characters;
      size = DecodeWindow(window, characters.data());
      MapCharacters({characters.data(), size}, out + decoded, codes);
      if (codes.codes && !codes.codes->complete) {
        return decoded + size;
      }
    }
    if (size == 0) {
      return 0;
    }
    decoded += size;
  }
  return decoded;
}

template<typename F>
IRS_FORCE_INLINE auto WithLargestBytes(std::string_view text, F&& f) noexcept {
  const uint8_t* const data = AsBytes(text).data();
  const size_t size = text.size();
  if (size < kBlock) {
    return f(LoadBlock(data, size, 0));
  }
  const auto largest = [&]<size_t kBytes> IRS_FORCE_INLINE {
    using Block = simd::Vec<uint8_t, kBytes>;
    const size_t last = size - kBytes;
    Block most{};
    for (size_t at = 0; at < last; at += kBytes) {
      most = __builtin_elementwise_max(most, simd::Load<Block>(data + at));
    }
    return f(__builtin_elementwise_max(most, simd::Load<Block>(data + last)));
  };
  if (size < 2 * kBlock) {
    return largest.template operator()<kBlock>();
  }
  return size < 4 * kBlock ? largest.template operator()<2 * kBlock>()
                           : largest.template operator()<4 * kBlock>();
}

inline bool HasSupplementary(std::string_view text) noexcept {
  return WithLargestBytes(text, [](const auto& bytes) IRS_FORCE_INLINE {
    return simd::AnyLane(bytes >= kFourByteLead);
  });
}

inline uint8_t LargestByte(std::string_view text) noexcept {
  return WithLargestBytes(text, [](const auto& bytes) IRS_FORCE_INLINE {
    return __builtin_reduce_max(bytes);
  });
}

inline void TouchPageBehind(char16_t* end) noexcept {
  end[kDecodeMargin - 1] = 0;
}

template<typename Unit>
size_t DecodeCharacters(std::string_view text, Unit* out,
                        const UnitCodes<Unit>& codes) noexcept {
  constexpr size_t kLong = 32 * kBlock;
  const size_t size = [&] {
    if constexpr (sizeof(Unit) == 1) {
      return DecodeBlocks(text, out, codes);
    } else if constexpr (sizeof(Unit) == sizeof(char32_t)) {
      return text.size() > kLong
               ? simdutf::convert_utf8_to_utf32(text.data(), text.size(), out)
               : DecodeWindows(text, out, codes);
    } else {
      const bool is_short = text.size() <= 2 * kBlock;
      const bool in_blocks = text.size() <= (HasAvx512() ? kBlock : kLong);
      const bool supplementary =
        !(is_short && in_blocks) &&
        HasSupplementary(in_blocks ? text.substr(0, kBlock) : text);
      if (supplementary && !is_short) {
        return DecodeWindows(text, out, codes);
      }
      if (supplementary || in_blocks) {
        return DecodeBlocks(text, out, codes);
      }
      const size_t converted =
        simdutf::convert_utf8_to_utf16(text.data(), text.size(), out);
      TouchPageBehind(out + converted);
      return converted;
    }
  }();
  return size != 0 ? size : DecodeOneByOne(text, out, codes);
}

inline size_t DecodeShort(const simd::U8x16& text, size_t size, char16_t* out,
                          const UnitCodes<char16_t>& codes) noexcept {
  const auto* const bytes = reinterpret_cast<const uint8_t*>(&text);
  const uint32_t inside = (1U << size) - 1;
  const auto shifted = [&]<int kBytes> IRS_FORCE_INLINE {
    return ShiftBlocks<kBytes>(simd::U8x16{}, text, simd::U8x16{});
  };
  BlockDecoder<char16_t> decoder{.out = out, .codes = codes};
  if (!utf8_utils::IsContinuation(bytes[0]) &&
      (decoder.Step<false>(bytes, shifted, inside) ||
       decoder.Step<true>(bytes, shifted, inside))) [[likely]] {
    return decoder.size;
  }
  return DecodeOneByOne({reinterpret_cast<const char*>(bytes), size}, out,
                        codes);
}

inline void LowerInto(std::string_view text, uint8_t* out) noexcept {
  const uint8_t* data = AsBytes(text).data();
  for (size_t at = 0; at < text.size(); at += kBlock) {
    simd::Store(out + at, ToLower(LoadBlock(data, text.size(), at)));
  }
}

template<typename Unit>
std::span<const Unit> LoadUnits(TextUnit unit, std::string_view text, Unit* out,
                                const UnitCodes<Unit>& codes) noexcept {
  if constexpr (sizeof(Unit) == 1) {
    if (unit == TextUnit::ByteToLower) {
      LowerInto(text, out);
      return {out, text.size()};
    }
  }
  return {out, DecodeCharacters(text, out, codes)};
}

template<size_t kBytes>
using WordOf = std::conditional_t<
  kBytes == 1, uint8_t,
  std::conditional_t<kBytes == 2, uint16_t,
                     std::conditional_t<kBytes == 4, uint32_t, uint64_t>>>;

struct UnitRange {
  uint32_t low = std::numeric_limits<uint32_t>::max();
  uint32_t high = 0;

  template<typename Unit>
  void Add(std::span<const Unit> units, uint32_t from, uint32_t to) noexcept {
    using Lane = WordOf<sizeof(Unit)>;
    const auto first = static_cast<Lane>(from);
    const auto span = static_cast<Lane>(to - from);
    Lane least = std::numeric_limits<Lane>::max();
    Lane most = 0;
    for (const Lane unit : units) {
      const bool inside = static_cast<Lane>(unit - first) <= span;
      least = std::min(least, inside ? unit : std::numeric_limits<Lane>::max());
      most = std::max(most, inside ? unit : Lane{0});
    }
    if (most != 0) {
      low = std::min<uint32_t>(low, least);
      high = std::max<uint32_t>(high, most);
    }
  }

  bool FitsBytes() const noexcept { return high - low < kNonAscii; }
};

template<typename Unit>
using UnitBlock = simd::Vec<WordOf<sizeof(Unit)>, kBlock>;

template<typename Unit>
size_t CommonPrefix(std::span<const Unit> a, std::span<const Unit> b) noexcept {
  const auto differences = [&](size_t at) IRS_FORCE_INLINE {
    return uint32_t{simd::MoveMask(simd::Load<UnitBlock<Unit>>(a.data() + at) !=
                                   simd::Load<UnitBlock<Unit>>(b.data() + at))};
  };
  const size_t most = std::min(a.size(), b.size());
  size_t size = 0;
  for (; size + kBlock <= most; size += kBlock) {
    if (const uint32_t different = differences(size)) {
      return size + static_cast<size_t>(std::countr_zero(different));
    }
  }
  uint32_t different = 0;
  if (most >= kBlock) {
    different = differences(most - kBlock) >> (size + kBlock - most);
  } else if constexpr (sizeof(Unit) == 1) {
    different = simd::MoveMask(LoadBlock(a.data(), most, 0) !=
                               LoadBlock(b.data(), most, 0));
  } else {
    while (size < most && a[size] == b[size]) {
      ++size;
    }
    return size;
  }
  return different == 0
           ? most
           : size + static_cast<size_t>(std::countr_zero(different));
}

inline size_t CommonSuffix(std::string_view a, std::string_view b) noexcept {
  const size_t most = std::min(a.size(), b.size());
  const uint8_t* a_data = AsBytes(a).data() + (a.size() - most);
  const uint8_t* b_data = AsBytes(b).data() + (b.size() - most);
  const auto differences = [&](size_t end, size_t count) IRS_FORCE_INLINE {
    return uint32_t{simd::MoveMask(LoadBlock(a_data, end, end - count) !=
                                   LoadBlock(b_data, end, end - count))};
  };
  size_t size = 0;
  for (; size + kBlock <= most; size += kBlock) {
    if (const uint32_t different = differences(most - size, kBlock)) {
      return size + static_cast<size_t>(std::countl_zero(different << kBlock));
    }
  }
  const size_t left = most - size;
  const uint32_t different = differences(left, left);
  return size + static_cast<size_t>(
                  std::countl_zero((different << 1 | 1) << (31 - left)));
}

IRS_FORCE_INLINE inline bool HaveSameBytes(const char* a, const char* b,
                                           size_t size) noexcept {
  if (size < kBlock || size > kWordBits) {
    return std::memcmp(a, b, size) == 0;
  }
  const size_t last = size - kBlock;
  const size_t second = std::min(kBlock, last);
  const auto differences = [&](size_t at) IRS_FORCE_INLINE {
    return simd::Load<simd::U8x16>(a + at) ^ simd::Load<simd::U8x16>(b + at);
  };
  return !simd::AnyLane(differences(0) | differences(second) |
                        differences(last - second) | differences(last));
}

inline std::string_view StripPrefix(TextUnit unit, std::string_view& a,
                                    std::string_view& b) noexcept {
  size_t size = CommonPrefix(AsBytes(a), AsBytes(b));
  while (size != 0 && (Splits(unit, a, size) || Splits(unit, b, size))) {
    --size;
  }
  const std::string_view prefix = a.substr(0, size);
  a.remove_prefix(size);
  b.remove_prefix(size);
  return prefix;
}

inline void StripAffixes(TextUnit unit, std::string_view& a,
                         std::string_view& b) noexcept {
  StripPrefix(unit, a, b);
  size_t size = CommonSuffix(a, b);
  while (size != 0 && Splits(unit, a, a.size() - size)) {
    --size;
  }
  a.remove_suffix(size);
  b.remove_suffix(size);
}

}  // namespace irs::string_distance
