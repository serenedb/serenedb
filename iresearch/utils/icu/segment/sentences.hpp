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

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/icu/segment/block_masks.hpp"
#include "iresearch/utils/icu/segment/sentence_tables.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"

namespace irs::analysis::segment {
namespace sentence {

inline constexpr auto kAsciiProps = [] {
  std::array<uint8_t, 0x80> t{};
  for (uint32_t c = 0; c < 0x80; ++c) {
    t[c] = SbLookup(c);
  }
  return t;
}();

template<std::size_t N>
constexpr classify::NibbleClasses LeadSet(const std::array<uint8_t, N>& leads) {
  classify::NibbleClasses set;
  for (const uint8_t lead : leads) {
    set.Add(lead, 0);
  }
  return set;
}

inline constexpr auto kEndLeads = LeadSet(kSbEndLeads);
static_assert(kEndLeads.Blockable());

inline constexpr auto kEndPairs =
  classify::BuildPairClasses([](byte_type lead) -> uint64_t {
    if (lead >= 0xF0) {
      return ~uint64_t{0};
    }
    uint64_t second = 0;
    for (uint32_t next = 0; next < 64; ++next) {
      if (kSbEndThreeByte[(lead & 0x0F) << 6 | next] != 0) {
        second |= uint64_t{1} << next;
      }
    }
    return second;
  });

IRS_FORCE_INLINE constexpr bool MayEnd(const byte_type* b, size_t n,
                                       size_t at) noexcept {
  const byte_type lead = b[at];
  if (lead < 0xC0 || lead >= 0xF0) {
    return true;
  }
  if (lead < 0xE0) {
    return at + 1 >= n ||
           ((kSbEndTwoByte[lead & 0x1F] >> (b[at + 1] & 0x3F)) & 1) != 0;
  }
  return at + 2 >= n ||
         ((kSbEndThreeByte[(lead & 0x0F) << 6 | (b[at + 1] & 0x3F)] >>
           (b[at + 2] & 0x3F)) &
          1) != 0;
}

struct Unit {
  uint8_t prop;
  uint32_t length;
};

IRS_FORCE_INLINE inline Unit DecodeUnit(const byte_type* b, size_t n,
                                        size_t pos) noexcept {
  SDB_ASSERT(pos < n);
  const byte_type lead = b[pos];
  if (lead < 0x80) {
    return {kAsciiProps[lead], 1};
  }
  const size_t claimed = utf8_utils::LengthFromChar8<0>(lead);
  size_t length = 1;
  uint32_t cp = lead & (0x7F >> claimed);
  while (length < claimed && pos + length < n &&
         utf8_utils::IsContinuation(b[pos + length])) {
    cp = (cp << 6) | (b[pos + length] & 0x3F);
    ++length;
  }
  if (length == claimed && claimed != 0 && cp <= utf8_utils::kMaxChar32)
    [[likely]] {
    return {SbLookup(cp), static_cast<uint32_t>(length)};
  }
  return {kSbOther, static_cast<uint32_t>(length)};
}

constexpr bool IsParaSep(uint8_t prop) noexcept {
  return prop == kSbSep || prop == kSbCR || prop == kSbLF;
}

constexpr bool IsTerm(uint8_t prop) noexcept {
  return prop == kSbSTerm || prop == kSbATerm;
}

constexpr bool IsIgnored(uint8_t prop) noexcept {
  return prop == kSbExtend || prop == kSbFormat;
}

inline size_t SkipIgnored(const byte_type* b, size_t n, size_t pos) noexcept {
  while (pos < n) {
    const auto unit = DecodeUnit(b, n, pos);
    if (!IsIgnored(unit.prop)) {
      break;
    }
    pos += unit.length;
  }
  return pos;
}

inline uint8_t PrevSignificant(const byte_type* b, size_t pos) noexcept {
  const size_t end = pos;
  while (pos != 0) {
    size_t start = pos - 1;
    while (start != 0 && utf8_utils::IsContinuation(b[start])) {
      --start;
    }
    const auto prop = DecodeUnit(b, end, start).prop;
    if (!IsIgnored(prop)) {
      return prop;
    }
    pos = start;
  }
  return kSbOther;
}

inline bool LowerFollows(const byte_type* b, size_t n, size_t pos) noexcept {
  while (pos < n) {
    const auto unit = DecodeUnit(b, n, pos);
    switch (unit.prop) {
      case kSbLower:
        return true;
      case kSbOLetter:
      case kSbUpper:
      case kSbSep:
      case kSbCR:
      case kSbLF:
      case kSbSTerm:
      case kSbATerm:
        return false;
      default:
        pos += unit.length;
    }
  }
  return false;
}

inline constexpr size_t kNoBreak = ~size_t{0};

inline size_t TermEnd(const byte_type* b, size_t n, size_t term,
                      Unit unit) noexcept {
  const bool aterm = unit.prop == kSbATerm;
  size_t pos = SkipIgnored(b, n, term + unit.length);
  if (pos == n) {
    return n;
  }
  auto next = DecodeUnit(b, n, pos);
  if (aterm && (next.prop == kSbNumeric || (next.prop == kSbUpper && [&] {
                  const auto before = PrevSignificant(b, term);
                  return before == kSbUpper || before == kSbLower;
                }()))) {
    return kNoBreak;
  }
  for (const uint8_t run : {kSbClose, kSbSp}) {
    while (next.prop == run) {
      pos = SkipIgnored(b, n, pos + next.length);
      if (pos == n) {
        return n;
      }
      next = DecodeUnit(b, n, pos);
    }
  }
  if (IsParaSep(next.prop)) {
    pos += next.length;
    return next.prop == kSbCR && pos < n && b[pos] == '\n' ? pos + 1 : pos;
  }
  if (next.prop == kSbSContinue || IsTerm(next.prop) ||
      (aterm && LowerFollows(b, n, pos))) {
    return kNoBreak;
  }
  return pos;
}

}  // namespace sentence

template<typename Fn>
void ForEachSentence(const char* data, size_t size, Fn&& fn) {
  const auto* b = reinterpret_cast<const byte_type*>(data);
  classify::ByteFinder<false, true> candidates{b, size, sentence::kEndLeads,
                                               &sentence::kEndPairs};
  size_t start = 0;
  for (size_t pos = 0;;) {
    const size_t at = candidates.Next(pos);
    if (at >= size) {
      break;
    }
    if (!sentence::MayEnd(b, size, at)) {
      pos = at + 1;
      continue;
    }
    const auto unit = sentence::DecodeUnit(b, size, at);
    pos = at + unit.length;
    size_t end = sentence::kNoBreak;
    if (sentence::IsParaSep(unit.prop)) {
      end = unit.prop == kSbCR && pos < size && b[pos] == '\n' ? pos + 1 : pos;
    } else if (sentence::IsTerm(unit.prop)) {
      end = sentence::TermEnd(b, size, at, unit);
    }
    if (end == sentence::kNoBreak) {
      continue;
    }
    if (end >= size) {
      break;
    }
    fn(start, end);
    start = pos = end;
  }
  if (start < size) {
    fn(start, size);
  }
}

namespace sentence {

struct NewlineMasks {
  uint32_t matches;
  uint32_t two;
  uint32_t three;
  uint32_t joined;
};

IRS_FORCE_INLINE inline NewlineMasks ClassifyNewlines(
  classify::Block block, classify::Block next, classify::Block after) noexcept {
  const auto cr = block == uint8_t{'\r'};
  const auto crlf = cr & (next == uint8_t{'\n'});
  const auto nel = (block == uint8_t{0xC2}) & (next == uint8_t{0x85});
  const auto separator = (block == uint8_t{0xE2}) & (next == uint8_t{0x80}) &
                         ((after | uint8_t{1}) == uint8_t{0xA9});
  return {
    classify::MoveMask(((block - uint8_t{'\n'}) <= uint8_t{'\f' - '\n'}) | cr |
                       nel | separator),
    classify::MoveMask(crlf | nel),
    classify::MoveMask(separator),
    classify::MoveMask(crlf),
  };
}

struct AsciiNewlineMasks {
  uint32_t matches;
  uint32_t cr;
  uint32_t lf;
};

IRS_FORCE_INLINE inline AsciiNewlineMasks ClassifyAsciiNewlines(
  classify::Block block) noexcept {
  const auto cr = block == uint8_t{'\r'};
  return {
    classify::MoveMask(((block - uint8_t{'\n'}) <= uint8_t{'\f' - '\n'}) | cr),
    classify::MoveMask(cr),
    classify::MoveMask(block == uint8_t{'\n'}),
  };
}

IRS_FORCE_INLINE inline classify::Block LoadTail(const byte_type* at,
                                                 size_t available) noexcept {
  return available >= classify::kClassifyBlock
           ? classify::Load(at)
           : classify::LoadPadded(at, available);
}

}  // namespace sentence

template<typename Fn>
void ForEachNewline(const char* data, size_t size, Fn&& fn) {
  constexpr size_t kBlock = classify::kClassifyBlock;
  const auto* b = reinterpret_cast<const byte_type*>(data);
  const auto emit = [&](size_t base, uint64_t matches, uint64_t two,
                        uint64_t three) IRS_FORCE_INLINE {
    for (; matches != 0; matches &= matches - 1) {
      const auto k = static_cast<uint32_t>(std::countr_zero(matches));
      fn(base + k, base + k + 1 + ((two >> k) & 1) + 2 * ((three >> k) & 1));
    }
  };
  uint64_t carry = 0;
  size_t base = 0;
  for (; base + 2 * kBlock + 2 <= size; base += 2 * kBlock) {
    const auto* at = b + base;
    const auto v0 = classify::Load(at);
    const auto v1 = classify::Load(at + kBlock);
    if (classify::MoveMask(std::bit_cast<classify::Cmp>(v0 | v1) < 0) == 0) {
      const auto lo = sentence::ClassifyAsciiNewlines(v0);
      const auto hi = sentence::ClassifyAsciiNewlines(v1);
      const uint64_t lf = lo.lf | uint64_t{hi.lf} << kBlock;
      const uint64_t cr = lo.cr | uint64_t{hi.cr} << kBlock;
      const uint64_t joined =
        cr & ((lf >> 1) | uint64_t{at[2 * kBlock] == '\n'} << (2 * kBlock - 1));
      const uint64_t matches =
        (lo.matches | uint64_t{hi.matches} << kBlock) & ~(joined << 1) & ~carry;
      carry = joined >> (2 * kBlock - 1);
      emit(base, matches, joined, 0);
      continue;
    }
    const auto lo = sentence::ClassifyNewlines(v0, classify::Load(at + 1),
                                               classify::Load(at + 2));
    const auto hi = sentence::ClassifyNewlines(
      v1, classify::Load(at + kBlock + 1), classify::Load(at + kBlock + 2));
    const uint64_t joined = lo.joined | uint64_t{hi.joined} << kBlock;
    const uint64_t matches =
      (lo.matches | uint64_t{hi.matches} << kBlock) & ~(joined << 1) & ~carry;
    carry = joined >> (2 * kBlock - 1);
    emit(base, matches, lo.two | uint64_t{hi.two} << kBlock,
         lo.three | uint64_t{hi.three} << kBlock);
  }
  for (; base < size; base += kBlock) {
    const size_t remaining = size - base;
    const auto* at = b + base;
    const auto masks = sentence::ClassifyNewlines(
      sentence::LoadTail(at, remaining),
      sentence::LoadTail(at + 1, remaining - 1),
      remaining >= 2 ? sentence::LoadTail(at + 2, remaining - 2)
                     : classify::Block{});
    const uint32_t matches =
      masks.matches & ~(masks.joined << 1) & ~static_cast<uint32_t>(carry);
    carry = masks.joined >> (kBlock - 1);
    emit(base, matches, masks.two, masks.three);
  }
}

}  // namespace irs::analysis::segment
