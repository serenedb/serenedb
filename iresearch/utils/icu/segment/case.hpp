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
#include <absl/strings/ascii.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstring>
#include <string_view>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/icu/segment/block_masks.hpp"
#include "iresearch/utils/icu/utf8_character_utils.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/string/term_view.hpp"

namespace irs::analysis::casing {

template<bool ToLower, typename Bytes>
IRS_FORCE_INLINE inline Bytes CaseConvertAscii(Bytes b) noexcept {
  constexpr uint8_t kLo = ToLower ? 'A' : 'a';
  const auto shifted = b + static_cast<uint8_t>(0x80 - kLo);
  const auto hit =
    std::bit_cast<Bytes>(std::bit_cast<simd::Vec<int8_t, simd::kLanes<Bytes>>>(
                           shifted) < static_cast<int8_t>(-0x80 + 26));
  return b ^ (hit & uint8_t{0x20});
}

template<bool ToLower>
IRS_FORCE_INLINE inline void CaseConvertAscii(char* dst, const char* src,
                                              size_t n) noexcept {
  if constexpr (ToLower) {
    absl::ascii_internal::AsciiStrToLower(dst, {src, n});
  } else {
    absl::ascii_internal::AsciiStrToUpper(dst, {src, n});
  }
}

inline constexpr size_t kCaseLane = 16;
inline constexpr size_t kCaseBulk = 512;

template<bool ToLower, size_t Bytes>
IRS_FORCE_INLINE inline void CaseConvertAsciiLanes(char* dst, const char* src,
                                                   size_t n) noexcept {
  SDB_ASSERT(n >= Bytes);
  const auto convert = [&](size_t at) IRS_FORCE_INLINE {
    simd::Store(dst + at, CaseConvertAscii<ToLower>(
                            simd::Load<simd::Vec<uint8_t, Bytes>>(src + at)));
  };
  size_t at = 0;
  for (; at + Bytes < n; at += Bytes) {
    convert(at);
  }
  convert(n - Bytes);
}

template<bool ToLower>
IRS_FORCE_INLINE inline void CaseConvertAsciiWide(char* dst, const char* src,
                                                  size_t n) noexcept {
  CaseConvertAsciiLanes<ToLower, kCaseLane>(dst, src, n);
}

template<bool ToLower>
IRS_FORCE_INLINE inline void CaseConvertAsciiExact(char* dst, const char* src,
                                                   size_t n) noexcept {
  if (n >= kCaseLane) {
    CaseConvertAsciiLanes<ToLower, kCaseLane>(dst, src, n);
    return;
  }
  if (n >= kCaseLane / 2) {
    CaseConvertAsciiLanes<ToLower, kCaseLane / 2>(dst, src, n);
    return;
  }
  constexpr uint8_t kLo = ToLower ? 'A' : 'a';
  for (size_t i = 0; i < n; ++i) {
    const auto c = static_cast<uint8_t>(src[i]);
    dst[i] = static_cast<char>(
      c ^ (static_cast<uint8_t>(c - kLo) <= uint8_t{25} ? 0x20U : 0U));
  }
}

template<bool ToLower>
IRS_NO_INLINE inline void CaseConvertAsciiTerm(char* dst, const char* src,
                                               size_t n) noexcept {
  if (n >= kCaseBulk) {
    CaseConvertAscii<ToLower>(dst, src, n);
    return;
  }
  if (n < kCaseLane) {
    CaseConvertAsciiLanes<ToLower, kCaseLane / 2>(dst, src, n);
    return;
  }
  if (n < 2 * kCaseLane) {
    CaseConvertAsciiLanes<ToLower, kCaseLane>(dst, src, n);
    return;
  }
  CaseConvertAsciiLanes<ToLower, 2 * kCaseLane>(dst, src, n);
}

template<bool ToLower>
class AsciiFoldRing {
 public:
  IRS_FORCE_INLINE void Fold(size_t offset, classify::Block block) noexcept {
    SDB_ASSERT(offset % kBlock == 0);
    const auto folded = CaseConvertAscii<ToLower>(block);
    byte_type* dst = _ring + (offset % kRingBytes);
    std::memcpy(dst, &folded, sizeof folded);
    if (dst == _ring) {
      std::memcpy(_ring + kRingBytes, dst, kTermViewSlack);
    }
  }

  IRS_FORCE_INLINE void FoldAt(const byte_type* data, size_t size,
                               size_t offset) noexcept {
    SDB_ASSERT(offset < size);
    Fold(offset, size - offset >= kBlock
                   ? classify::Load(data + offset)
                   : classify::LoadPadded(data + offset, size - offset));
  }

  IRS_FORCE_INLINE const char* Bytes(size_t begin) const noexcept {
    return reinterpret_cast<const char*>(_ring) + (begin % kRingBytes);
  }

 private:
  static constexpr size_t kBlock = classify::kClassifyBlock;
  static constexpr size_t kRingBytes = 8 * kBlock;

  alignas(kBlock) byte_type _ring[kRingBytes + kTermViewSlack]{};
};

constexpr size_t CaseConvertUtf8Bound(size_t size) noexcept {
  return size + size / 2 + utf8_utils::kMaxCharSize;
}

template<bool ToLower>
inline constexpr auto kTwoByteCase = [] {
  std::array<uint16_t, 0x800> table{};
  for (uint32_t cp = 0x80; cp < 0x800; ++cp) {
    const uint32_t mapped = ToLower ? utf8_utils::CharToLowerSimple(cp)
                                    : utf8_utils::CharToUpperSimple(cp);
    if (mapped >= 0x80 && mapped < 0x800) {
      table[cp] = static_cast<uint16_t>(((0xC0 | (mapped >> 6)) << 8) | 0x80 |
                                        (mapped & 0x3F));
    }
  }
  return table;
}();

template<bool ToLower>
inline constexpr auto kThreeByteUnchanged = [] {
  std::array<uint64_t, 0x10000 / 64 / 64> blocks;
  blocks.fill(~uint64_t{0});
  const auto clear = [&](const auto& table) {
    for (const auto& m : table) {
      if (m.cp >= 0x800 && m.cp < 0x10000 && m.to != m.cp) {
        blocks[m.cp / 64 / 64] &= ~(uint64_t{1} << (m.cp / 64 % 64));
      }
    }
  };
  if constexpr (ToLower) {
    clear(utf8_utils::kSimpleLowerTable);
  } else {
    clear(utf8_utils::kSimpleUpperTable);
  }
  return blocks;
}();

constexpr bool HasCaseFrom(uint32_t first) {
  const auto changes = [&](const auto& m) {
    return m.cp >= first && m.to != m.cp;
  };
  return absl::c_any_of(utf8_utils::kSimpleLowerTable, changes) ||
         absl::c_any_of(utf8_utils::kSimpleUpperTable, changes);
}

template<bool ToLower>
inline constexpr auto kCasedLeads = [] {
  uint64_t leads[4]{};
  const auto add = [&](const auto& table) {
    for (const auto& m : table) {
      if (m.cp >= 0x80 && m.to != m.cp) {
        const uint32_t lead = m.cp < 0x800     ? 0xC0 | (m.cp >> 6)
                              : m.cp < 0x10000 ? 0xE0 | (m.cp >> 12)
                                               : 0xF0 | (m.cp >> 18);
        leads[lead / 64] |= uint64_t{1} << (lead % 64);
      }
    }
  };
  if constexpr (ToLower) {
    add(utf8_utils::kSimpleLowerTable);
  } else {
    add(utf8_utils::kSimpleUpperTable);
  }
  return classify::NibbleClasses::FromBits(leads);
}();
static_assert(kCasedLeads<true>.Blockable() && kCasedLeads<false>.Blockable());

template<typename Block>
struct ScriptBlock {
  Block bytes;
  uint32_t prefix;
};

IRS_FORCE_INLINE inline bool IsScriptLead(byte_type b) noexcept {
  return b == 0xC3 || (b & 0xFE) == 0xCC || (b & 0xFE) == 0xD0;
}

IRS_FORCE_INLINE inline bool IsGreekLead(byte_type b) noexcept {
  return (b & 0xFE) == 0xCE;
}

IRS_FORCE_INLINE inline bool IsCyrillicLead(byte_type b) noexcept {
  return (b & 0xFE) == 0xD0;
}

enum class Script : uint8_t {
  LatinCyrillic,
  Cyrillic,
  Greek,
};

template<typename Block>
IRS_FORCE_INLINE inline auto InRange(const Block& b, uint8_t lo,
                                     uint8_t hi) noexcept {
  using Cmp = simd::Vec<int8_t, simd::kLanes<Block>>;
  return std::bit_cast<Cmp>(b + static_cast<uint8_t>(0x80 - lo)) <
         static_cast<int8_t>(hi - lo - 127);
}

template<typename Cmp>
IRS_FORCE_INLINE inline uint32_t ValidPrefix(const Cmp& valid) noexcept {
  return simd::AllLanes(valid)
           ? static_cast<uint32_t>(simd::kLanes<Cmp>)
           : static_cast<uint32_t>(std::countr_one(simd::MoveMask(valid)));
}

IRS_FORCE_INLINE inline ScriptBlock<classify::Block> LowerCyrillicBlock(
  classify::Block b, classify::Block prev, classify::Block next) noexcept {
  using classify::Block;
  using classify::Cmp;
  const auto bytes = [](Cmp c)
                       IRS_FORCE_INLINE { return std::bit_cast<Block>(c); };
  static constexpr std::array<byte_type, 16> kAfterD0{
    0, 0, 0, 0, 0, 0, 0, 0, 0x10, 0x20, 0xE0, 0, 0, 0, 0, 0};
  static constexpr std::array<byte_type, 16> kPromote{
    0, 0, 0, 0, 0, 0, 0, 0, 0x01, 0, 0x01, 0, 0, 0, 0, 0};
  const Cmp ascii = std::bit_cast<Cmp>(b) >= int8_t{0};
  const Cmp cont = (b & uint8_t{0xC0}) == uint8_t{0x80};
  const Cmp next_cont = (next & uint8_t{0xC0}) == uint8_t{0x80};
  const Cmp d0 = b == uint8_t{0xD0};
  const Cmp d1 = b == uint8_t{0xD1};
  const Cmp lead = d0 | d1;
  const Cmp after_d0 = prev == uint8_t{0xD0};
  Block delta =
    simd::Lookup16(simd::Load<simd::U8x16>(kAfterD0.data()), b >> 4) &
    bytes(after_d0);
  delta |= simd::Lookup16(simd::Load<simd::U8x16>(kPromote.data()), next >> 4) &
           bytes(d0);
  delta |= bytes(InRange(b, 'A', 'Z')) & uint8_t{0x20};
  const Cmp whole = (lead == next_cont) & (ascii | lead | cont) &
                    ~(d1 & (next >= uint8_t{0xA0}));
  if (simd::AllLanes(whole)) {
    return {b + delta, static_cast<uint32_t>(classify::kClassifyBlock)};
  }
  const Cmp after_lead = (prev | uint8_t{0x01}) == uint8_t{0xD1};
  return {
    b + delta,
    ValidPrefix(ascii | (cont & after_lead & (after_d0 | (b < uint8_t{0xA0}))) |
                (lead & next_cont & (d0 | (next < uint8_t{0xA0}))))};
}

template<bool ToLower, bool Fold = false, typename Block>
IRS_FORCE_INLINE inline ScriptBlock<Block> ConvertScriptBlock(
  Block b, Block prev, Block next) noexcept {
  static_assert(ToLower || !Fold);
  using Cmp = simd::Vec<int8_t, simd::kLanes<Block>>;
  const auto bytes = [](Cmp c)
                       IRS_FORCE_INLINE { return std::bit_cast<Block>(c); };
  const Cmp ascii = std::bit_cast<Cmp>(b) >= int8_t{0};
  const Cmp cont = (b & uint8_t{0xC0}) == uint8_t{0x80};
  const Cmp next_cont = (next & uint8_t{0xC0}) == uint8_t{0x80};
  const Cmp c3 = b == uint8_t{0xC3};
  const Cmp d0 = b == uint8_t{0xD0};
  const Cmp d1 = b == uint8_t{0xD1};
  const Cmp lead = (c3 | d0 | d1) & next_cont;
  const auto prefix = [&](Cmp valid) IRS_FORCE_INLINE {
    if (simd::AllLanes(valid)) {
      return static_cast<uint32_t>(simd::kLanes<Block>);
    }
    const Cmp cd = b == uint8_t{0xCD};
    const Cmp after_cd = cont & (prev == uint8_t{0xCD});
    Cmp marks =
      (cont & (prev == uint8_t{0xCC})) | (after_cd & (b < uint8_t{0xB0})) |
      (((b == uint8_t{0xCC}) | (cd & (next < uint8_t{0xB0}))) & next_cont);
    if constexpr (!ToLower || Fold) {
      marks &=
        ~((after_cd & (b == uint8_t{0x85})) | (cd & (next == uint8_t{0x85})));
    }
    return static_cast<uint32_t>(
      std::countr_one(simd::MoveMask(valid | marks)));
  };
  if constexpr (ToLower) {
    static constexpr std::array<byte_type, 16> kRowByLow{0x08, 0x0C, 0, 0x04};
    static constexpr std::array<byte_type, 16> kRowByHigh{
      0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x04, 0x0C};
    static constexpr std::array<byte_type, 16> kDelta{
      0, 0, 0, 0, 0x20, 0x20, 0, 0, 0x10, 0x20, 0xE0, 0, 0, 0, 0x01, 0x01};
    const Block row =
      simd::Lookup16(simd::Load<simd::U8x16>(kRowByLow.data()),
                     prev & uint8_t{0x0F}) &
      simd::Lookup16(simd::Load<simd::U8x16>(kRowByHigh.data()), prev >> 4);
    const Cmp after_c3 = prev == uint8_t{0xC3};
    Block delta = simd::Lookup16(simd::Load<simd::U8x16>(kDelta.data()),
                                 row | ((b >> 4) & uint8_t{0x03})) &
                  bytes(cont);
    delta &= ~(bytes(after_c3 & ((b | uint8_t{0x08}) == uint8_t{0x9F})) |
               (b & uint8_t{0x01}));
    delta |= bytes((b - uint8_t{'A'}) <= uint8_t{25}) & uint8_t{0x20};
    delta |=
      bytes(d0 & ((next & uint8_t{0xD0}) == uint8_t{0x80})) & uint8_t{0x01};
    Cmp irregular{};
    Cmp lead_irregular{};
    if constexpr (Fold) {
      irregular = after_c3 & (b == uint8_t{0x9F});
      lead_irregular = c3 & (next == uint8_t{0x9F});
    }
    return {b + delta,
            prefix(ascii | (cont & (row != uint8_t{0}) & ~irregular) |
                   (lead & ~lead_irregular))};
  } else {
    const Cmp after_c3 = cont & (prev == uint8_t{0xC3});
    const Cmp after_d0 = cont & (prev == uint8_t{0xD0});
    const Cmp after_d1 = cont & (prev == uint8_t{0xD1});
    const Block hi = b & uint8_t{0xF0};
    const Block next_hi = next & uint8_t{0xF0};
    Block delta{};
    delta += bytes((b - uint8_t{'a'}) <= uint8_t{25}) & uint8_t{0xE0};
    delta += bytes(after_c3 & (b >= uint8_t{0xA0}) & (b <= uint8_t{0xBE}) &
                   (b != uint8_t{0xB7})) &
             uint8_t{0xE0};
    delta += bytes(after_d0 & (hi == uint8_t{0xB0})) & uint8_t{0xE0};
    delta += bytes(after_d1 & (hi == uint8_t{0x80})) & uint8_t{0x20};
    delta += bytes(after_d1 & (hi == uint8_t{0x90})) & uint8_t{0xF0};
    delta += bytes(d1 & next_cont & (next_hi <= uint8_t{0x90})) & uint8_t{0xFF};
    delta += bytes(after_d1 & (b >= uint8_t{0xA0}) &
                   ((b & uint8_t{0x01}) != uint8_t{0})) &
             uint8_t{0xFF};
    return {b + delta, prefix(ascii |
                              ((after_c3 | after_d0 | after_d1) &
                               ~(after_c3 & (b == uint8_t{0xBF}))) |
                              (lead & ~(c3 & (next == uint8_t{0xBF}))))};
  }
}

inline constexpr byte_type kGreekAlpha = 0x01;
inline constexpr byte_type kGreekShift = 0x02;
inline constexpr byte_type kGreekSigma = 0x04;
inline constexpr byte_type kGreekCeKeep = 0x38;
inline constexpr byte_type kGreekCfKeep = 0x40;

struct GreekClasses {
  std::array<byte_type, 16> lo{};
  std::array<byte_type, 16> hi{};
};

template<bool Fold>
inline constexpr GreekClasses kGreekClasses = [] {
  GreekClasses classes;
  const auto rect = [&](byte_type bit, uint32_t hi, uint32_t lo_from,
                        uint32_t lo_to) {
    classes.hi[hi] |= bit;
    for (uint32_t lo = lo_from; lo <= lo_to; ++lo) {
      classes.lo[lo] |= bit;
    }
  };
  rect(kGreekAlpha, 0x9, 0x1, 0xF);
  rect(kGreekShift, 0xA, 0x0, 0xB);
  classes.lo[0x2] &= ~kGreekShift;
  rect(kGreekCeKeep & 0x08, 0xA, 0xC, 0xF);
  rect(kGreekCeKeep & 0x10, 0xB, 0x1, 0xF);
  if constexpr (!Fold) {
    rect(kGreekCeKeep & 0x20, 0x9, 0x0, 0x0);
    rect(kGreekCeKeep & 0x20, 0xB, 0x0, 0x0);
  }
  rect(kGreekCfKeep, 0x8, 0x0, 0xE);
  if constexpr (Fold) {
    rect(kGreekSigma, 0x8, 0x2, 0x2);
  }
  return classes;
}();

template<bool Fold, typename Block>
IRS_FORCE_INLINE inline ScriptBlock<Block> LowerGreekBlock(
  Block b, Block prev, Block next) noexcept {
  using Cmp = simd::Vec<int8_t, simd::kLanes<Block>>;
  const auto bytes = [](Cmp c)
                       IRS_FORCE_INLINE { return std::bit_cast<Block>(c); };
  constexpr byte_type kCe = kGreekAlpha | kGreekShift | kGreekCeKeep;
  constexpr byte_type kCf = kGreekSigma | kGreekCfKeep;
  static_assert(kGreekAlpha == 0x01 && kGreekShift == 0x02 &&
                kGreekSigma == 0x04);
  static constexpr std::array<byte_type, 16> kDelta{0, 0x20, 0xE0, 0, 0x01};
  const auto& classes = kGreekClasses<Fold>;
  const Block second = classify::LookupNibbles(classes.lo, classes.hi, b) &
                       ((bytes(prev == uint8_t{0xCE}) & kCe) |
                        (bytes(prev == uint8_t{0xCF}) & kCf));
  const Block first =
    classify::LookupNibbles(classes.lo, classes.hi, next) &
    ((bytes(b == uint8_t{0xCE}) & kCe) | (bytes(b == uint8_t{0xCF}) & kCf));
  Block delta = simd::Lookup16(simd::Load<simd::U8x16>(kDelta.data()),
                               second & uint8_t{0x07});
  delta |= bytes((first & kGreekShift) != uint8_t{0}) & uint8_t{0x01};
  delta |= bytes(InRange(b, 'A', 'Z')) & uint8_t{0x20};
  const Cmp ascii = std::bit_cast<Cmp>(b) >= int8_t{0};
  return {b + delta, ValidPrefix(ascii | ((second | first) != uint8_t{0}))};
}

template<bool ToLower, bool Fold = false, Script S = Script::LatinCyrillic,
         bool WholeBlocks = false>
IRS_FORCE_INLINE inline size_t ConvertScriptRun(const byte_type* in,
                                                size_t size,
                                                byte_type* out) noexcept {
  static_assert(S == Script::LatinCyrillic || ToLower);
  using classify::Block;
  constexpr size_t kBlock = classify::kClassifyBlock;
  const auto convert = [](Block b, Block prev, Block next) IRS_FORCE_INLINE {
    if constexpr (S == Script::Greek) {
      return LowerGreekBlock<Fold>(b, prev, next);
    } else if constexpr (S == Script::Cyrillic) {
      return LowerCyrillicBlock(b, prev, next);
    } else {
      return ConvertScriptBlock<ToLower, Fold>(b, prev, next);
    }
  };
  SDB_ASSERT(size != 0 && (S == Script::Greek      ? IsGreekLead(in[0])
                           : S == Script::Cyrillic ? IsCyrillicLead(in[0])
                                                   : IsScriptLead(in[0])));
  const auto shift_in = [](Block b, byte_type first) IRS_FORCE_INLINE {
    return __builtin_shufflevector(
      b, Block{} + first, 32, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14,
      15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30);
  };
  size_t pos = 0;
  if (size > kBlock) {
    const auto first = classify::Load(in);
    auto block = convert(first, shift_in(first, 0), classify::Load(in + 1));
    for (;;) {
      std::memcpy(out + pos, &block.bytes, kBlock);
      if (block.prefix != kBlock) {
        return pos + block.prefix;
      }
      pos += kBlock;
      if (size - pos <= kBlock) {
        break;
      }
      block = convert(classify::Load(in + pos), classify::Load(in + pos - 1),
                      classify::Load(in + pos + 1));
    }
  }
  const size_t remaining = size - pos;
  const auto tail = remaining == kBlock
                      ? classify::Load(in + pos)
                      : classify::LoadPadded(in + pos, remaining);
  const auto block = convert(
    tail, shift_in(tail, pos == 0 ? 0 : in[pos - 1]),
    __builtin_shufflevector(tail, Block{}, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11,
                            12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
                            25, 26, 27, 28, 29, 30, 31, 32));
  const size_t prefix = std::min<size_t>(block.prefix, remaining);
  if constexpr (WholeBlocks) {
    std::memcpy(out + pos, &block.bytes, kBlock);
  } else {
    std::memcpy(out + pos, &block.bytes, prefix);
  }
  return pos + prefix;
}

template<bool ToLower, size_t Bytes>
IRS_FORCE_INLINE inline size_t ConvertAsciiLane(const byte_type* in,
                                                byte_type* out) noexcept {
  const auto lane = simd::Load<simd::Vec<uint8_t, Bytes>>(in);
  simd::Store(out, CaseConvertAscii<ToLower>(lane));
  if (!simd::AnyHighBit(lane)) [[likely]] {
    return Bytes;
  }
  return static_cast<size_t>(std::countr_zero(
    simd::MoveMask(std::bit_cast<simd::Vec<int8_t, Bytes>>(lane) < 0)));
}

template<bool ToLower>
IRS_FORCE_INLINE inline size_t ConvertAsciiRun(const byte_type* one_to_one,
                                               const byte_type* it,
                                               const byte_type* end,
                                               byte_type* out) noexcept {
  constexpr size_t kWord = 8;
  const auto remaining = static_cast<size_t>(end - it);
  if (remaining >= classify::kClassifyBlock) {
    return ConvertAsciiLane<ToLower, classify::kClassifyBlock>(it, out);
  }
  if (remaining >= 2 * kWord) {
    return ConvertAsciiLane<ToLower, 2 * kWord>(it, out);
  }
  if (remaining >= kWord) {
    return ConvertAsciiLane<ToLower, kWord>(it, out);
  }
  const auto back = kWord - remaining;
  if (static_cast<size_t>(it - one_to_one) >= back) {
    const auto word = simd::Load<simd::U8x8>(end - kWord);
    if (!simd::AnyHighBit(word)) {
      simd::Store(out - back, CaseConvertAscii<ToLower>(word));
      return remaining;
    }
  }
  size_t ascii = 0;
  do {
    const auto c = static_cast<char>(it[ascii]);
    out[ascii] = static_cast<byte_type>(ToLower ? absl::ascii_tolower(c)
                                                : absl::ascii_toupper(c));
  } while (++ascii < remaining && it[ascii] < 0x80);
  return ascii;
}

template<bool ToLower>
IRS_FORCE_INLINE inline bool IsUnchangedBlock(uint32_t block) noexcept {
  return (kThreeByteUnchanged<ToLower>[block / 64] >> (block % 64)) & 1;
}

IRS_FORCE_INLINE inline bool StartsThreeByte(const byte_type* it,
                                             const byte_type* end) noexcept {
  return end - it >= 3 && (it[0] & 0xF0) == 0xE0 &&
         utf8_utils::IsContinuation(it[1]) && utf8_utils::IsContinuation(it[2]);
}

IRS_FORCE_INLINE inline uint32_t ThreeByteBlock(const byte_type* it) noexcept {
  return ((it[0] & 0x0F) << 6) | (it[1] & 0x3F);
}

static_assert(!HasCaseFrom(0x1F000));

IRS_FORCE_INLINE inline bool StartsSymbol(const byte_type* it,
                                          const byte_type* end) noexcept {
  return end - it >= 4 && it[0] == 0xF0 && it[1] == 0x9F &&
         utf8_utils::IsContinuation(it[2]) && utf8_utils::IsContinuation(it[3]);
}

IRS_NO_INLINE inline size_t DecodeRareCharacter(const byte_type* it,
                                                const byte_type* end,
                                                uint32_t& cp) noexcept {
  return utf8_utils::DecodeWellFormed(reinterpret_cast<const char*>(it),
                                      static_cast<size_t>(end - it), cp);
}

template<bool ToLower>
size_t CaseConvertUtf8(std::string_view in, byte_type* dst) {
  static_assert(utf8_utils::kSimpleCaseMaxUtf8Growth <= 1);
  auto* out = dst;
  const auto* it = reinterpret_cast<const byte_type*>(in.data());
  const auto* end = it + in.size();
  const auto* one_to_one = it;
  const bool scripts = in.size() >= classify::kClassifyBlock;
  while (it != end) {
    const auto lead = *it;
    if (lead < 0x80) {
      const auto ascii = ConvertAsciiRun<ToLower>(one_to_one, it, end, out);
      it += ascii;
      out += ascii;
      continue;
    }
    if (lead < 0xE0) {
      if (scripts && (IsScriptLead(lead) || (ToLower && IsGreekLead(lead)))) {
        const auto remaining = static_cast<size_t>(end - it);
        size_t run = 0;
        if constexpr (ToLower) {
          if (IsCyrillicLead(lead)) {
            run = ConvertScriptRun<true, false, Script::Cyrillic>(it, remaining,
                                                                  out);
          } else if (IsGreekLead(lead)) {
            run =
              ConvertScriptRun<true, false, Script::Greek>(it, remaining, out);
          }
        }
        if (run == 0 && IsScriptLead(lead)) {
          run = ConvertScriptRun<ToLower>(it, remaining, out);
        }
        if (run != 0) {
          it += run;
          out += run;
          continue;
        }
      }
      if (lead >= 0xC2 && end - it >= 2 && utf8_utils::IsContinuation(it[1])) {
        const uint16_t mapped =
          kTwoByteCase<ToLower>[((lead & 0x1F) << 6) | (it[1] & 0x3F)];
        if (mapped != 0) {
          out[0] = static_cast<byte_type>(mapped >> 8);
          out[1] = static_cast<byte_type>(mapped);
          it += 2;
          out += 2;
          continue;
        }
      }
    }
    uint32_t cp;
    size_t size = 3;
    if (StartsThreeByte(it, end)) {
      const auto block = ThreeByteBlock(it);
      if (IsUnchangedBlock<ToLower>(block)) {
        do {
          std::memcpy(out, it, 3);
          it += 3;
          out += 3;
        } while (StartsThreeByte(it, end) &&
                 IsUnchangedBlock<ToLower>(ThreeByteBlock(it)));
        continue;
      }
      cp = (block << 6) | (it[2] & 0x3F);
    } else if (StartsSymbol(it, end)) {
      std::memcpy(out, it, 4);
      it += 4;
      out += 4;
      continue;
    } else {
      size = DecodeRareCharacter(it, end, cp);
      if (size == 0) [[unlikely]] {
        *out++ = *it++;
        one_to_one = it;
        continue;
      }
    }
    it += size;
    one_to_one = it;
    out += utf8_utils::FromChar32(ToLower ? utf8_utils::CharToLowerSimple(cp)
                                          : utf8_utils::CharToUpperSimple(cp),
                                  out);
  }
  return out - dst;
}

static_assert(duckdb::string_t::INLINE_LENGTH < 'A');

template<bool ToLower>
IRS_FORCE_INLINE inline duckdb::string_t CaseConvertTermViewAscii(
  const duckdb::string_t& view) noexcept {
  SDB_ASSERT(view.IsInlined());
  return std::bit_cast<duckdb::string_t>(
    CaseConvertAscii<ToLower>(std::bit_cast<simd::U8x16>(view)));
}

template<bool ToLower>
IRS_FORCE_INLINE inline duckdb::string_t CaseConvertTermAscii(
  const duckdb::string_t& term, duckdb::ArenaAllocator& arena) {
  if (term.IsInlined()) [[likely]] {
    return CaseConvertTermViewAscii<ToLower>(term);
  }
  const auto size = static_cast<uint32_t>(term.GetSize());
  auto* mem = arena.Allocate(std::max<size_t>(size, kTermViewSlack));
  CaseConvertAsciiTerm<ToLower>(reinterpret_cast<char*>(mem), term.GetData(),
                                size);
  return MakeTermViewPadded(mem, size);
}

template<bool ToLower>
IRS_FORCE_INLINE inline bool CaseConvertTermViewUtf8(
  const duckdb::string_t& view, duckdb::string_t& converted) noexcept {
  SDB_ASSERT(view.IsInlined());
  SDB_ASSERT(utf8_utils::IsValid(view.GetData(), view.GetSize()));
  using Block = simd::U8x16;
  const auto* const bytes = reinterpret_cast<const byte_type*>(&view);
  const auto text = std::bit_cast<Block>(view);
  uint32_t leads = simd::MoveMask(text >= uint8_t{0xC0});
  SDB_ASSERT(leads != 0);
  const auto first = bytes[std::countr_zero(leads)];
  const auto prev = __builtin_shufflevector(text, Block{}, 16, 0, 1, 2, 3, 4, 5,
                                            6, 7, 8, 9, 10, 11, 12, 13, 14);
  const auto next = __builtin_shufflevector(text, Block{}, 1, 2, 3, 4, 5, 6, 7,
                                            8, 9, 10, 11, 12, 13, 14, 15, 16);
  const auto whole = [&](const ScriptBlock<Block>& block) IRS_FORCE_INLINE {
    if (block.prefix != simd::kLanes<Block>) {
      return false;
    }
    converted = std::bit_cast<duckdb::string_t>(block.bytes);
    return true;
  };
  if (IsScriptLead(first)) {
    if (whole(ConvertScriptBlock<ToLower>(text, prev, next))) {
      return true;
    }
  } else if constexpr (ToLower) {
    if (IsGreekLead(first) && whole(LowerGreekBlock<false>(text, prev, next))) {
      return true;
    }
  }
  __uint128_t changes = 0;
  for (; leads != 0; leads &= leads - 1) {
    const auto at = std::countr_zero(leads);
    uint16_t pair;
    std::memcpy(&pair, bytes + at, sizeof pair);
    const uint32_t lead = pair & 0xFF;
    const uint32_t second = (pair >> 8) & 0x3F;
    uint32_t change;
    if (lead < 0xE0) {
      const auto mapped = kTwoByteCase<ToLower>[((lead & 0x1F) << 6) | second];
      if (mapped == 0) {
        return false;
      }
      change = std::byteswap(mapped) ^ pair;
    } else if (lead < 0xF0) {
      const uint32_t cp =
        ((lead & 0x0F) << 12) | (second << 6) | (bytes[at + 2] & 0x3F);
      const uint32_t mapped = ToLower ? utf8_utils::CharToLowerSimple(cp)
                                      : utf8_utils::CharToUpperSimple(cp);
      if (mapped < 0x800 || mapped > 0xFFFF) {
        return false;
      }
      const auto differs = cp ^ mapped;
      change = (differs >> 12) | ((differs >> 6 & 0x3F) << 8) |
               ((differs & 0x3F) << 16);
    } else {
      return false;
    }
    changes |= __uint128_t{change} << (8 * at);
  }
  converted = std::bit_cast<duckdb::string_t>(
    std::bit_cast<__uint128_t>(CaseConvertAscii<ToLower>(text)) ^ changes);
  return true;
}

bool AsciiCaseSafe(const char* locale_name) noexcept;

bool SimpleCaseSafe(const char* locale_name) noexcept;

}  // namespace irs::analysis::casing
