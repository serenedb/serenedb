////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2019 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrei Lobov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <simdutf.h>

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs::utf8_utils {

inline constexpr uint8_t kMaxCharSize = 4;

inline constexpr uint32_t kInvalidChar32 = 0x200000;

inline constexpr uint32_t kMaxChar32 = 0x10FFFF;

constexpr bool IsContinuation(uint8_t byte) noexcept {
  return (byte & 0xC0) == 0x80;
}

constexpr bool IsSurrogate(uint32_t cp) noexcept {
  return (cp & ~uint32_t{0x7FF}) == 0xD800;
}

constexpr bool IsHighSurrogate(uint32_t cp) noexcept {
  return (cp & ~uint32_t{0x3FF}) == 0xD800;
}

constexpr bool IsLowSurrogate(uint32_t cp) noexcept {
  return (cp & ~uint32_t{0x3FF}) == 0xDC00;
}

constexpr uint32_t JoinSurrogates(uint32_t high, uint32_t low) noexcept {
  return 0x10000 + ((high & 0x3FF) << 10) + (low & 0x3FF);
}

constexpr bool IsLead(uint8_t byte) noexcept {
  return !IsContinuation(byte) && byte < 0xF8;
}

struct Lead {
  uint8_t claimed;
  uint8_t low;
  uint8_t high;
};

constexpr Lead ClassifyLead(uint8_t lead) noexcept {
  if (lead < 0xC0) {
    return {1, 0xFF, 0x00};
  }
  if (lead < 0xE0) {
    return lead < 0xC2 ? Lead{2, 0xFF, 0x00} : Lead{2, 0x80, 0xBF};
  }
  if (lead < 0xF0) {
    return {3, static_cast<uint8_t>(lead == 0xE0 ? 0xA0 : 0x80),
            static_cast<uint8_t>(lead == 0xED ? 0x9F : 0xBF)};
  }
  if (lead < 0xF8) {
    return lead > 0xF4
             ? Lead{4, 0xFF, 0x00}
             : Lead{4, static_cast<uint8_t>(lead == 0xF0 ? 0x90 : 0x80),
                    static_cast<uint8_t>(lead == 0xF4 ? 0x8F : 0xBF)};
  }
  return {1, 0xFF, 0x00};
}

inline constexpr size_t kSimdAsciiBytes = 1024;
inline constexpr size_t kShortAsciiBytes = 64;

inline size_t AsciiPrefix(const char* s, size_t len) noexcept {
  if (len >= kSimdAsciiBytes) {
    const auto ascii = simdutf::validate_ascii_with_errors(s, len);
    return ascii.error == simdutf::error_code::SUCCESS ? len : ascii.count;
  }
  constexpr uint64_t kMask = 0x8080808080808080ULL;
  const auto word = [s](size_t at) {
    uint64_t value;
    std::memcpy(&value, s + at, sizeof(value));
    return value;
  };
  const auto first = [](uint64_t high) {
    return static_cast<size_t>(std::countr_zero(high)) / 8;
  };
  size_t i = 0;
  for (; i + 2 * sizeof(simd::U8x32) <= len; i += 2 * sizeof(simd::U8x32)) {
    if (simd::AnyHighBit(
          simd::Load<simd::U8x32>(s + i) |
          simd::Load<simd::U8x32>(s + i + sizeof(simd::U8x32)))) {
      break;
    }
  }
  for (; i + sizeof(uint64_t) <= len; i += sizeof(uint64_t)) {
    if (const auto high = word(i) & kMask) {
      return i + first(high);
    }
  }
  if (i == len) {
    return len;
  }
  if (len >= sizeof(uint64_t)) {
    const auto high = word(len - sizeof(uint64_t)) & kMask;
    return high ? len - sizeof(uint64_t) + first(high) : len;
  }
  if (len >= sizeof(uint32_t)) {
    uint32_t head;
    uint32_t tail;
    std::memcpy(&head, s, sizeof(head));
    std::memcpy(&tail, s + len - sizeof(tail), sizeof(tail));
    const auto high =
      (head | uint64_t{tail} << (len - sizeof(tail)) * 8) & kMask;
    return high ? first(high) : len;
  }
  while (i < len && !(static_cast<uint8_t>(s[i]) & 0x80)) {
    i++;
  }
  return i;
}

IRS_FORCE_INLINE inline bool IsAsciiShort(const char* data,
                                          size_t size) noexcept {
  SDB_ASSERT(size <= 16);
  uint64_t acc;
  if (size >= 8) {
    uint64_t lo;
    uint64_t hi;
    std::memcpy(&lo, data, sizeof lo);
    std::memcpy(&hi, data + size - 8, sizeof hi);
    acc = lo | hi;
  } else if (size >= 4) {
    uint32_t lo;
    uint32_t hi;
    std::memcpy(&lo, data, sizeof lo);
    std::memcpy(&hi, data + size - 4, sizeof hi);
    acc = uint64_t{lo} | hi;
  } else if (size != 0) {
    acc = static_cast<uint8_t>(data[0]) |
          static_cast<uint8_t>(data[size >> 1]) |
          static_cast<uint8_t>(data[size - 1]);
  } else {
    return true;
  }
  return (acc & UINT64_C(0x8080808080808080)) == 0;
}

bool IsAsciiLong(const char* s, size_t len) noexcept;

IRS_FORCE_INLINE inline bool IsAscii(const char* s, size_t len) noexcept {
  if (len <= 16) {
    return IsAsciiShort(s, len);
  }
  if (len >= kSimdAsciiBytes) {
    return simdutf::validate_ascii(s, len);
  }
  return IsAsciiLong(s, len);
}

inline bool IsValid(const char* s, size_t len) noexcept {
  if (len <= kShortAsciiBytes && IsAscii(s, len)) {
    return true;
  }
  return simdutf::validate_utf8(s, len);
}

inline size_t ValidPrefixLength(const char* s, size_t len) noexcept {
  const auto result = simdutf::validate_utf8_with_errors(s, len);
  return result.error == simdutf::error_code::SUCCESS ? len : result.count;
}

inline size_t DecodeWellFormed(const char* s, size_t len,
                               uint32_t& cp) noexcept {
  SDB_ASSERT(len != 0);
  const auto lead = static_cast<uint8_t>(s[0]);
  if (lead < 0x80) {
    cp = lead;
    return 1;
  }
  const auto [claimed, low, high] = ClassifyLead(lead);
  if (low > high || len < claimed) {
    return 0;
  }
  const auto second = static_cast<uint8_t>(s[1]);
  if (second < low || second > high) {
    return 0;
  }
  cp = (lead & (0x7Fu >> claimed)) << 6 | (second & 0x3Fu);
  for (size_t i = 2; i < claimed; ++i) {
    const auto next = static_cast<uint8_t>(s[i]);
    if (!IsContinuation(next)) {
      return 0;
    }
    cp = cp << 6 | (next & 0x3Fu);
  }
  return claimed;
}

size_t InvalidSequenceLength(const char* s, size_t len) noexcept;

inline constexpr uint32_t kReplacementChar32 = 0xFFFD;

inline uint32_t DecodeReplacing(const byte_type* data, size_t size,
                                size_t& position) noexcept {
  const auto* s = reinterpret_cast<const char*>(data) + position;
  const auto len = size - position;
  uint32_t cp;
  if (const auto length = DecodeWellFormed(s, len, cp)) [[likely]] {
    position += length;
    return cp;
  }
  position += InvalidSequenceLength(s, len);
  return kReplacementChar32;
}

inline void DecodeReplacing(std::string_view input,
                            TrackedVector<uint32_t>& output) {
  output.clear();
  output.reserve(input.size());
  const auto* data = reinterpret_cast<const byte_type*>(input.data());
  for (size_t position = 0; position < input.size();) {
    output.push_back(DecodeReplacing(data, input.size(), position));
  }
}

template<typename Valid, typename Invalid>
void ForEachValidRun(const char* s, size_t len, Valid&& valid,
                     Invalid&& invalid) {
  size_t i = 0;
  while (i < len) {
    const size_t run = ValidPrefixLength(s + i, len - i);
    valid(s + i, run);
    if (run == len - i) {
      return;
    }
    invalid();
    i += run;
    i += InvalidSequenceLength(s + i, len - i);
  }
}

enum class UnicodeType : uint8_t {
  Invalid,
  Ascii,
  Utf8,
};

enum class UnicodeInvalidReason : uint8_t {
  ByteMismatch,
  InvalidUnicode,
};

UnicodeType Analyze(const char* s, size_t len,
                    UnicodeInvalidReason* invalid_reason = nullptr,
                    size_t* invalid_pos = nullptr);

[[noreturn]] void ThrowInvalid(std::string_view text, std::string_view what);

std::string ByteSequence(std::string_view bytes);

size_t MakeValid(char* s, size_t len, char special_flag = '?');

bool FindNextLegalUtf8(std::string& str);

bool ValidUpperBound(std::string_view str, std::string& result);

bool ValidLowerBound(std::string_view str, std::string& result);

// 0 -- return 0 for last invalid and intermediate
// 1 -- return 1 for last invalid
// everything else is just some len
// 4 -- only for valid input
// TODO(mbkkt) add benchmark to easy detect performance regression of this
// function. It higly depends on compiler optimization, don't touch likely!
// keep an eye on every if to be compiled to jmp
template<byte_type KError>
IRS_FORCE_INLINE constexpr byte_type LengthFromChar8(byte_type ch) noexcept {
  static_assert(KError <= 1 || KError == 4);
  if (ch < 0x80) [[likely]] {
    return 1;
  }
  if (ch < 0xE0) [[likely]] {
    if (KError == 0 && ch < 0xC0) {
      return 0;
    }
    return 2;
  }
  if (ch < 0xF0) [[likely]] {
    return 3;
  }
  if (ch < 0xF8) [[likely]] {
    return 4;
  }
  return KError;
}

IRS_FORCE_INLINE constexpr const byte_type* Next(
  const byte_type* it, const byte_type* end) noexcept {
  SDB_ASSERT(it);
  SDB_ASSERT(end);
  SDB_ASSERT(it < end);
  it += LengthFromChar8<1>(*it);
  return it < end ? it : end;
}

IRS_FORCE_INLINE constexpr const byte_type* Prev(const byte_type* begin,
                                                 const byte_type* it) noexcept {
  SDB_ASSERT(begin);
  SDB_ASSERT(it);
  SDB_ASSERT(begin < it);
  do {
    --it;
  } while (IsContinuation(*it) && begin < it);
  return it;
}

inline size_t CharacterStart(std::string_view text, size_t offset) noexcept {
  if (offset >= text.size() || !IsContinuation(text[offset])) {
    return offset;
  }
  const auto* const begin = ViewCast<byte_type>(text).data();
  return Prev(begin, begin + offset + 1) - begin;
}

inline size_t CharacterEnd(std::string_view text, size_t offset) noexcept {
  if (offset >= text.size() || static_cast<uint8_t>(text[offset]) < 0x80) {
    return offset + 1;
  }
  const auto bytes = ViewCast<byte_type>(text);
  const auto* const begin = bytes.data();
  return Next(begin + CharacterStart(text, offset), begin + bytes.size()) -
         begin;
}

IRS_FORCE_INLINE constexpr uint32_t LengthFromChar32(uint32_t cp) {
  if (cp < 0x80) {
    return 1;
  }
  if (cp < 0x800) {
    return 2;
  }
  if (cp < 0x10000) {
    return 3;
  }
  return 4;
}

template<typename Byte>
IRS_FORCE_INLINE constexpr uint32_t FromChar32(uint32_t cp,
                                               Byte* out) noexcept {
  static_assert(sizeof(Byte) == 1);
  if (cp < 0x80) {
    out[0] = static_cast<Byte>(cp);
    return 1;
  }
  if (cp < 0x800) {
    out[0] = static_cast<Byte>(0xC0 | (cp >> 6));
    out[1] = static_cast<Byte>(0x80 | (cp & 0x3F));
    return 2;
  }
  if (cp < 0x10000) {
    out[0] = static_cast<Byte>(0xE0 | (cp >> 12));
    out[1] = static_cast<Byte>(0x80 | ((cp >> 6) & 0x3F));
    out[2] = static_cast<Byte>(0x80 | (cp & 0x3F));
    return 3;
  }
  out[0] = static_cast<Byte>(0xF0 | (cp >> 18));
  out[1] = static_cast<Byte>(0x80 | ((cp >> 12) & 0x3F));
  out[2] = static_cast<Byte>(0x80 | ((cp >> 6) & 0x3F));
  out[3] = static_cast<Byte>(0x80 | (cp & 0x3F));
  return 4;
}

template<typename String>
void AppendChar32(String& output, uint32_t cp) {
  typename String::value_type buffer[kMaxCharSize];
  output.append(buffer, FromChar32(cp, buffer));
}

inline void FromUTF32(std::span<const uint32_t> input, std::string& output) {
  for (const auto cp : input) {
    AppendChar32(output, cp);
  }
}

IRS_FORCE_INLINE constexpr uint32_t Utf16LengthFromChar32(uint32_t cp) {
  return cp < 0x10000 ? 1 : 2;
}

template<bool Checked>
inline uint32_t ToChar32Impl(const byte_type*& it,
                             const byte_type* end) noexcept {
  SDB_ASSERT(it);
  SDB_ASSERT(!Checked || end);
  SDB_ASSERT(!Checked || it < end);
  uint32_t cp = *it++;
  auto length = LengthFromChar8<(Checked ? 0 : 4)>(cp);
  if constexpr (Checked) {
    if (length == 0 || end - it < length - 1) [[unlikely]] {
      return kInvalidChar32;
    }
  }
  auto next = [&] { return static_cast<uint32_t>(*it++) & 0x3F; };
  switch (length) {
    case 1:
      return cp;
    case 2:
      cp = (cp & 0x1F) << 6;
      break;
    case 3:
      cp = (cp & 0xF) << 12;
      cp |= next() << 6;
      break;
    case 4:
      cp = (cp & 0x7) << 18;
      cp |= next() << 12;
      cp |= next() << 6;
      break;
    default:
      SDB_UNREACHABLE();
  }
  cp |= next();
  return cp;
}

IRS_FORCE_INLINE inline uint32_t ToChar32(const byte_type*& it,
                                          const byte_type* end) noexcept {
  return ToChar32Impl<true>(it, end);
}

IRS_FORCE_INLINE inline uint32_t ToChar32(const byte_type*& it) noexcept {
  return ToChar32Impl<false>(it, nullptr);
}

template<bool Checked, typename OutputIterator>
inline bool ToUTF32(bytes_view data, OutputIterator&& out) {
  const auto* begin = data.data();
  for (const auto* end = begin + data.size(); begin != end;) {
    const auto cp = ToChar32Impl<Checked>(begin, end);
    if constexpr (Checked) {
      if (cp == kInvalidChar32) {
        return false;
      }
    }
    *out = cp;
  }
  return true;
}

bool CodepointToUtf8(int32_t cp, int32_t& sz, char* c) noexcept;

int32_t Utf8ToCodepoint(const char* c, int32_t& sz, size_t length);

}  // namespace irs::utf8_utils
