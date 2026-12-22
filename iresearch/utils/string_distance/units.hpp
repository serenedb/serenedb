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

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <simdutf.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <type_traits>

#include "iresearch/analysis/text/case/case.hpp"
#include "iresearch/common/allocator.hpp"
#include "iresearch/common/bit_utils.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bytes_utils.hpp"
#include "iresearch/utils/cpu_features.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/string_distance.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace irs::string_distance {

inline constexpr size_t kBlock = sizeof(simd::U8x16);
inline constexpr size_t kWordBits = 64;
inline constexpr uint8_t kNonAscii = 0x80;
inline constexpr size_t kDecodeWindow = 8;
inline constexpr size_t kDecodeMargin = 32;

class TrackedBuffer {
 public:
  explicit TrackedBuffer(duckdb::ClientContext* context) noexcept
    : _context{context} {}

  template<typename T>
  T* Reserve(size_t count) {
    const size_t bytes = count * sizeof(T);
    if (bytes <= kUntrackedBytes) {
      const size_t words = (bytes + sizeof(uint64_t) - 1) / sizeof(uint64_t);
      if (_small.size() < words) {
        _small.resize(words);
      }
      return reinterpret_cast<T*>(_small.data());
    }
    if (_large.GetSize() < bytes) {
      auto& allocator = _context ? duckdb::BufferAllocator::Get(*_context)
                                 : duckdb::Allocator::DefaultAllocator();
      _large = allocator.Allocate(bytes);
    }
    return reinterpret_cast<T*>(_large.get());
  }

 private:
  static constexpr size_t kUntrackedBytes = size_t{64} << 10;

  duckdb::ClientContext* _context;
  ScratchVector<uint64_t> _small;
  duckdb::AllocatedData _large;
};

IRS_FORCE_INLINE inline std::span<const uint8_t> AsBytes(
  std::string_view text) noexcept {
  return {reinterpret_cast<const uint8_t*>(text.data()), text.size()};
}

inline bool IsNarrow(TextUnit unit, std::string_view text) noexcept {
  return unit != TextUnit::Character ||
         utf8_utils::IsAscii(text.data(), text.size());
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
  if (unit != TextUnit::Character || text.empty()) {
    return text.size();
  }
  if (text.size() > kBlock) {
    return simdutf::count_utf8(text.data(), text.size());
  }
  const auto block = LoadBlock(AsBytes(text).data(), text.size(), 0);
  return text.size() - static_cast<size_t>(std::popcount(
                         simd::MoveMask((block & uint8_t{0xC0}) == kNonAscii)));
}

template<typename Unit>
inline constexpr uint16_t kFolded = sizeof(Unit) == 1 ? kNonAscii : 0xD800;

template<typename Unit>
inline constexpr uint32_t kLargestExact = sizeof(Unit) == 1 ? 0x7F : 0xFFFF;

struct Decoded {
  size_t size;
  bool exact;
};

template<typename Unit>
Decoded DecodeOneByOne(std::string_view text, Unit* out) noexcept {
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
      if constexpr (sizeof(Unit) < sizeof(char32_t)) {
        if (character > kLargestExact<Unit>) {
          character = kFolded<Unit>;
          decoded.exact = false;
        }
      }
      out[decoded.size++] = static_cast<Unit>(character);
    }
    at += length;
  }
  return decoded;
}

template<typename Unit>
struct BlockDecoder {
  using Lanes = simd::Vec<uint16_t, kBlock>;
  using Window = simd::Vec<uint16_t, kDecodeWindow>;

  Unit* out;
  size_t size = 0;
  uint32_t seen = 0;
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
    const uint32_t four = simd::MoveMask(bytes >= uint8_t{0xF0});
    const uint32_t continuation = high & ~two;
    const uint32_t expected = open | (two << 1) | (three << 2);
    seen |= high;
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
        return __builtin_elementwise_min(characters, Lanes{} + kFolded<Unit>);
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

  IRS_FORCE_INLINE Decoded Finish(std::string_view text) const noexcept {
    if (misplaced != 0 || simd::AnyLane(malformed)) [[unlikely]] {
      return DecodeOneByOne(text, out);
    }
    return {.size = size, .exact = sizeof(Unit) != 1 || seen == 0};
  }
};

inline Decoded FoldSurrogates(char16_t* units, size_t size) noexcept {
  constexpr char16_t kKind = 0xFC00;
  constexpr char16_t kLow = 0xDC00;
  size_t kept = 0;
  for (size_t i = 0; i < size; ++i) {
    const char16_t unit = units[i];
    const bool high = (unit & kKind) == kFolded<char16_t>;
    units[kept] = high ? char16_t{kFolded<char16_t>} : unit;
    kept += (unit & kKind) != kLow;
  }
  return {.size = kept, .exact = kept == size};
}

IRS_FORCE_INLINE inline void TouchPageBehind(char16_t* end) noexcept {
  end[kDecodeMargin - 1] = 0;
}

template<typename Unit>
Decoded DecodeLong(std::string_view text, Unit* out) noexcept {
  const char* data = text.data();
  if constexpr (sizeof(Unit) == sizeof(char32_t)) {
    const size_t size = simdutf::convert_utf8_to_utf32(data, text.size(), out);
    return size != 0 ? Decoded{.size = size, .exact = true}
                     : DecodeOneByOne(text, out);
  } else {
    const size_t characters = simdutf::count_utf8(data, text.size());
    TouchPageBehind(out + characters);
    const size_t size = simdutf::convert_utf8_to_utf16(data, text.size(), out);
    if (size == 0) {
      return DecodeOneByOne(text, out);
    }
    return size == characters ? Decoded{.size = size, .exact = true}
                              : FoldSurrogates(out, size);
  }
}

template<typename Unit>
Decoded DecodeCharacters(std::string_view text, Unit* out) noexcept {
  if constexpr (sizeof(Unit) != 1) {
    constexpr size_t kFastBlocks = sizeof(Unit) == sizeof(char16_t) ? 1 : 4;
    if (text.size() > (HasAvx512() ? kFastBlocks : 32) * kBlock) {
      return DecodeLong(text, out);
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
  return decoder.Finish(text);
}

template<typename Unit>
struct DecodedText {
  std::span<const Unit> units;
  bool exact;
};

template<typename Unit>
DecodedText<Unit> DecodeInto(TrackedBuffer& buffer, std::string_view text) {
  auto* units = buffer.Reserve<Unit>(text.size() + kDecodeMargin);
  const Decoded decoded = DecodeCharacters(text, units);
  return {.units = {units, decoded.size}, .exact = decoded.exact};
}

template<typename V>
IRS_FORCE_INLINE V ToLower(const V& bytes) noexcept {
  return analysis::casing::CaseConvertAscii<true>(bytes);
}

inline std::span<const uint8_t> LowerInto(std::string_view text,
                                          uint8_t* out) noexcept {
  const uint8_t* data = AsBytes(text).data();
  for (size_t at = 0; at < text.size(); at += kBlock) {
    simd::Store(out + at, ToLower(LoadBlock(data, text.size(), at)));
  }
  return {out, text.size()};
}

struct UnitBuffers {
  TrackedBuffer a;
  TrackedBuffer b;

  explicit UnitBuffers(duckdb::ClientContext* context) noexcept
    : a{context}, b{context} {}
};

template<typename F>
decltype(auto) WithUnits(TextUnit unit, std::string_view a, std::string_view b,
                         UnitBuffers& buffers, F&& f) {
  if (unit == TextUnit::ByteToLower) {
    return f(LowerInto(a, buffers.a.Reserve<uint8_t>(a.size() + kBlock)),
             LowerInto(b, buffers.b.Reserve<uint8_t>(b.size() + kBlock)));
  }
  const bool a_narrow = IsNarrow(unit, a);
  const bool b_narrow = IsNarrow(unit, b);
  if (a_narrow || b_narrow) {
    return f(a_narrow ? AsBytes(a) : DecodeInto<uint8_t>(buffers.a, a).units,
             b_narrow ? AsBytes(b) : DecodeInto<uint8_t>(buffers.b, b).units);
  }
  const auto x = DecodeInto<char16_t>(buffers.a, a);
  const auto y = DecodeInto<char16_t>(buffers.b, b);
  if (x.exact || y.exact) {
    return f(x.units, y.units);
  }
  return f(DecodeInto<char32_t>(buffers.a, a).units,
           DecodeInto<char32_t>(buffers.b, b).units);
}

inline Decoded DecodeShort(const simd::U8x16& text, size_t size,
                           char16_t* out) noexcept {
  BlockDecoder<char16_t> decoder{.out = out};
  decoder.Step(text, simd::U8x16{}, (1U << size) - 1);
  return decoder.Finish({reinterpret_cast<const char*>(&text), size});
}

template<size_t kBytes>
using WordOf = std::conditional_t<
  kBytes == 1, uint8_t,
  std::conditional_t<kBytes == 2, uint16_t,
                     std::conditional_t<kBytes == 4, uint32_t, uint64_t>>>;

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

IRS_FORCE_INLINE inline bool Splits(TextUnit unit, std::string_view text,
                                    size_t at) noexcept {
  return unit == TextUnit::Character && at < text.size() &&
         utf8_utils::IsContinuation(static_cast<uint8_t>(text[at]));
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
