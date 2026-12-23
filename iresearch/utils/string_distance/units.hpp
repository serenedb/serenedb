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

#include "iresearch/analysis/text/case/case.hpp"
#include "iresearch/common/bit_utils.hpp"
#include "iresearch/utils/bytes_utils.hpp"
#include "iresearch/utils/cpu_features.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/string_distance.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace irs::string_distance {

inline constexpr size_t kBlock = sizeof(simd::U8x16);
inline constexpr size_t kWordBits = 64;
inline constexpr uint8_t kNonAscii = 0x80;
inline constexpr uint8_t kFourByteLead = 0xF0;
inline constexpr size_t kDecodeWindow = 8;
inline constexpr size_t kDecodeMargin = 32;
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

inline size_t CountUnits(TextUnit unit, std::string_view text) noexcept {
  const size_t size = text.size();
  if (unit != TextUnit::Character || size == 0) {
    return size;
  }
  const uint8_t* data = AsBytes(text).data();
  const auto continuations = [](const auto& block) IRS_FORCE_INLINE {
    return uint32_t{simd::MoveMask((block & uint8_t{0xC0}) == kNonAscii)};
  };
  if (size < kBlock) {
    return size - static_cast<size_t>(
                    std::popcount(continuations(LoadBlock(data, size, 0))));
  }
  return Resolve(size > 2 * kBlock, [&]<bool kWide> IRS_FORCE_INLINE {
    constexpr size_t kStep = kWide ? 2 * kBlock : kBlock;
    using Block = simd::Vec<uint8_t, kStep>;
    size_t skipped = 0;
    size_t at = 0;
    for (; at + kStep < size; at += kStep) {
      skipped += static_cast<size_t>(
        std::popcount(continuations(simd::Load<Block>(data + at))));
    }
    const uint32_t last = continuations(simd::Load<Block>(data + size - kStep));
    return size - skipped -
           static_cast<size_t>(std::popcount(last >> (at + kStep - size)));
  });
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
  size_t count = 0;

  char16_t Find(char32_t character) const noexcept {
    using Characters = simd::Vec<uint32_t, kBlock>;
    for (size_t at = 0; at < count; at += kBlock) {
      const uint32_t same =
        simd::MoveMask(simd::Load<Characters>(characters.data() + at) ==
                       static_cast<uint32_t>(character));
      if (same != 0) {
        const size_t index = at + static_cast<size_t>(std::countr_zero(same));
        return index < count ? static_cast<char16_t>(kFirst + index) : kUnknown;
      }
    }
    return kUnknown;
  }

  char16_t Add(char32_t character) noexcept {
    const char16_t code = Find(character);
    if (code != kUnknown || count == kMost) {
      return code;
    }
    characters[count] = character;
    return static_cast<char16_t>(kFirst + count++);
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
    if (character <= 0xFFFF) [[likely]] {
      return static_cast<char16_t>(character);
    }
    if (!codes) {
      return SupplementaryCodes::kUnknown;
    }
    return side == Side::Pattern ? codes->Add(character)
                                 : codes->Find(character);
  }
};

struct Decoded {
  size_t size;
  bool exact;
};

template<typename Unit>
Decoded DecodeOneByOne(std::string_view text, Unit* out,
                       const UnitCodes<Unit>& codes) noexcept {
  Decoded decoded{.size = 0, .exact = true};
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
      const Unit code = codes.Of(character);
      if constexpr (sizeof(Unit) == sizeof(char16_t)) {
        decoded.exact &= code != SupplementaryCodes::kUnknown;
      }
      out[decoded.size++] = code;
    }
    at += length;
  }
  return decoded;
}

inline constexpr size_t kConvertStep = 64;
inline constexpr size_t kConvertAhead = 4;
inline constexpr size_t kPaddedWindow =
  kWindowBytes + kConvertStep + kConvertAhead;

inline size_t ConvertWindow(std::string_view window, char32_t* out) noexcept {
  if (window.size() > kWindowBytes) {
    return 0;
  }
  const size_t size =
    (window.size() + kConvertStep - 1) / kConvertStep * kConvertStep +
    kConvertAhead;
  const size_t padding = size - window.size();
  std::array<char, kPaddedWindow> bytes;
  std::memcpy(bytes.data(), window.data(), window.size());
  std::memset(bytes.data() + window.size(), 0, padding);
  const size_t converted =
    simdutf::convert_utf8_to_utf32(bytes.data(), size, out);
  return converted == 0 ? 0 : converted - padding;
}

template<typename Unit>
Decoded DecodeSupplementary(std::string_view text, Unit* out,
                            const UnitCodes<Unit>& codes) noexcept {
  using Characters = simd::Vec<uint32_t, kBlock>;
  using Stored = simd::Vec<Unit, kBlock>;
  std::array<char32_t, kPaddedWindow> characters;
  Decoded decoded{.size = 0, .exact = true};
  for (auto rest = text; !rest.empty();) {
    const size_t size = ConvertWindow(
      TakeWindow(TextUnit::Character, rest, kWindowBytes), characters.data());
    if (size == 0) {
      return DecodeOneByOne(text, out, codes);
    }
    Unit* const units = out + decoded.size;
    for (size_t at = 0; at < size; at += kBlock) {
      const auto block = simd::Load<Characters>(characters.data() + at);
      if constexpr (sizeof(Unit) == 1) {
        const auto folded =
          __builtin_elementwise_min(block, Characters{} + kNonAscii);
        simd::Store(units + at, __builtin_convertvector(folded, Stored));
      } else {
        simd::Store(units + at, __builtin_convertvector(block, Stored));
      }
      if constexpr (sizeof(Unit) == sizeof(char16_t)) {
        const uint32_t inside =
          0xFFFFU >> (kBlock - std::min(kBlock, size - at));
        for (uint32_t above = simd::MoveMask(block > uint32_t{0xFFFF}) & inside;
             above != 0; above &= above - 1) {
          const size_t i = at + static_cast<size_t>(std::countr_zero(above));
          units[i] = codes.Of(characters[i]);
          decoded.exact &= units[i] != SupplementaryCodes::kUnknown;
        }
      }
    }
    decoded.size += size;
  }
  return decoded;
}

template<typename Unit>
struct BlockDecoder {
  using Lanes = simd::Vec<uint16_t, kBlock>;
  using Window = simd::Vec<uint16_t, kDecodeWindow>;

  Unit* out;
  size_t size = 0;
  uint32_t misplaced = 0;
  uint32_t open = 0;
  Lanes malformed{};

  IRS_FORCE_INLINE void Step(const simd::U8x16& block, const simd::U8x16& next,
                             uint32_t inside) noexcept {
    constexpr uint32_t kBlockBits = 0xFFFF;
    constexpr uint32_t kReachBits = 0x7FFFF;
    const auto bytes = simd::Join(block, next);
    const uint32_t high = simd::MoveMask(bytes >= kNonAscii);
    const uint32_t two = simd::MoveMask(bytes >= uint8_t{0xC0});
    const uint32_t three = simd::MoveMask(bytes >= uint8_t{0xE0});
    const uint32_t four = simd::MoveMask(bytes >= kFourByteLead);
    const uint32_t continuation = high & ~two;
    const uint32_t expected = open | (two << 1) | (three << 2);
    misplaced |= ((expected ^ continuation) & kReachBits) | (four & kBlockBits);
    open = expected >> kBlock;
    const uint32_t starts = ~continuation & inside;
    const auto& low_starts = duckdb::SET_BIT_POSITIONS[starts & 0xFF];
    const auto& high_starts = duckdb::SET_BIT_POSITIONS[starts >> 8];
    const auto first = __builtin_convertvector(
      simd::Join(simd::Load<simd::U8x8>(low_starts.data()),
                 simd::Load<simd::U8x8>(high_starts.data())),
      Lanes);
    const auto windows = simd::Join(
      block, __builtin_shufflevector(block, next, 8, 9, 10, 11, 12, 13, 14, 15,
                                     16, 17, 18, 19, 20, 21, 22, 23));
    const auto pick = [&](const Lanes& index) IRS_FORCE_INLINE {
      return std::bit_cast<Lanes>(
        simd::Lookup16PerHalf(windows, std::bit_cast<simd::U8x32>(index)));
    };
    const Lanes lead = pick(((first << 8) | first) + uint16_t{1});
    const Lanes tail = pick(first + uint16_t{0x8002}) & uint16_t{0x3F};
    const Lanes low = lead & uint16_t{0x3F};
    const auto wide = lead >= uint16_t{0xC000};
    const auto widest = lead >= uint16_t{0xE000};
    const Lanes characters =
      widest ? ((lead << 4) & uint16_t{0xF000}) | (low << 6) | tail
             : (wide ? ((lead >> 2) & uint16_t{0x7C0}) | low : lead >> 8);
    const Lanes least = (std::bit_cast<Lanes>(wide) & uint16_t{0x80}) +
                        (std::bit_cast<Lanes>(widest) & uint16_t{0x780});
    malformed |=
      __builtin_elementwise_sub_sat(least, characters) |
      std::bit_cast<Lanes>((characters & uint16_t{0xF800}) == uint16_t{0xD800});
    const auto units = [&] IRS_FORCE_INLINE {
      if constexpr (sizeof(Unit) == 1) {
        return __builtin_elementwise_min(characters,
                                         Lanes{} + uint16_t{kNonAscii});
      } else {
        return characters;
      }
    }();
    const auto halves = std::bit_cast<std::array<Window, 2>>(units);
    using Stored = simd::Vec<Unit, kDecodeWindow>;
    simd::Store(out + size, __builtin_convertvector(halves[0], Stored));
    size += static_cast<size_t>(std::popcount(starts & 0xFF));
    simd::Store(out + size, __builtin_convertvector(halves[1], Stored));
    size += static_cast<size_t>(std::popcount(starts >> 8));
  }

  IRS_FORCE_INLINE Decoded Finish(std::string_view text,
                                  const UnitCodes<Unit>& codes) const noexcept {
    if (misplaced != 0 || simd::AnyLane(malformed)) [[unlikely]] {
      return text.size() <= 2 * kBlock ? DecodeOneByOne(text, out, codes)
                                       : DecodeSupplementary(text, out, codes);
    }
    return {.size = size, .exact = true};
  }
};

inline bool HasSupplementary(std::string_view text) noexcept {
  const uint8_t* data = AsBytes(text).data();
  const size_t size = text.size();
  if (size < kBlock) {
    return simd::AnyLane(LoadBlock(data, size, 0) >= kFourByteLead);
  }
  const auto most_of = [&]<typename Block>(Block most) IRS_FORCE_INLINE {
    const size_t last = size - sizeof(Block);
    for (size_t at = 0; at < last; at += sizeof(Block)) {
      most = __builtin_elementwise_max(most, simd::Load<Block>(data + at));
    }
    return simd::AnyLane(
      __builtin_elementwise_max(most, simd::Load<Block>(data + last)) >=
      kFourByteLead);
  };
  return size < sizeof(simd::U8x32) ? most_of(simd::U8x16{})
                                    : most_of(simd::U8x32{});
}

inline void TouchPageBehind(char16_t* end) noexcept {
  end[kDecodeMargin - 1] = 0;
}

template<typename Unit>
Decoded DecodeLong(std::string_view text, Unit* out,
                   const UnitCodes<Unit>& codes) noexcept {
  const bool supplementary = HasSupplementary(text);
  if constexpr (sizeof(Unit) == sizeof(char16_t)) {
    if (supplementary) {
      return DecodeSupplementary(text, out, codes);
    }
  }
  const size_t size = [&] {
    if constexpr (sizeof(Unit) == sizeof(char32_t)) {
      return simdutf::convert_utf8_to_utf32(text.data(), text.size(), out);
    } else {
      return simdutf::convert_utf8_to_utf16(text.data(), text.size(), out);
    }
  }();
  if (size == 0) {
    return DecodeOneByOne(text, out, codes);
  }
  if constexpr (sizeof(Unit) == sizeof(char16_t)) {
    TouchPageBehind(out + size);
  }
  return {.size = size, .exact = true};
}

template<typename Unit>
Decoded DecodeCharacters(std::string_view text, Unit* out,
                         const UnitCodes<Unit>& codes) noexcept {
  if constexpr (sizeof(Unit) != 1) {
    constexpr size_t kFastBlocks = sizeof(Unit) == sizeof(char16_t) ? 1 : 4;
    if (text.size() > (HasAvx512() ? kFastBlocks : 32) * kBlock) {
      return DecodeLong(text, out, codes);
    }
  }
  const uint8_t* data = AsBytes(text).data();
  BlockDecoder<Unit> decoder{.out = out};
  auto block = LoadBlock(data, text.size(), 0);
  for (size_t at = 0; at < text.size(); at += kBlock) {
    const auto next = LoadBlock(data, text.size(), at + kBlock);
    const size_t inside = std::min(kBlock, text.size() - at);
    decoder.Step(block, next, (1U << inside) - 1);
    block = next;
  }
  return decoder.Finish(text, codes);
}

inline Decoded DecodeShort(const simd::U8x16& text, size_t size, char16_t* out,
                           const UnitCodes<char16_t>& codes) noexcept {
  BlockDecoder<char16_t> decoder{.out = out};
  decoder.Step(text, simd::U8x16{}, (1U << size) - 1);
  return decoder.Finish({reinterpret_cast<const char*>(&text), size}, codes);
}

inline void LowerInto(std::string_view text, uint8_t* out) noexcept {
  const uint8_t* data = AsBytes(text).data();
  for (size_t at = 0; at < text.size(); at += kBlock) {
    simd::Store(out + at, ToLower(LoadBlock(data, text.size(), at)));
  }
}

template<typename Unit>
std::span<const Unit> LoadUnits(TextUnit unit, std::string_view text, Unit* out,
                                const UnitCodes<Unit>& codes,
                                bool* exact = nullptr) noexcept {
  if constexpr (sizeof(Unit) == 1) {
    if (unit == TextUnit::ByteToLower) {
      LowerInto(text, out);
      return {out, text.size()};
    }
  }
  const Decoded decoded = DecodeCharacters(text, out, codes);
  if (exact) {
    *exact = decoded.exact;
  }
  return {out, decoded.size};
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
