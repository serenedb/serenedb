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

#include <absl/strings/ascii.h>
#include <util/utf.h>

#include <array>
#include <bit>
#include <cstddef>
#include <cstring>
#include <string_view>

#include "iresearch/analysis/text/classify/block_masks.hpp"
#include "iresearch/analysis/text/term_view.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/utf8_character_utils.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace irs::analysis::casing {

template<bool ToLower, typename Bytes>
IRS_FORCE_INLINE inline Bytes CaseConvertAscii(Bytes b) noexcept {
  constexpr uint8_t kLo = ToLower ? 'A' : 'a';
  using Signed = decltype(b == b);
  const auto shifted = b + static_cast<uint8_t>(0x80 - kLo);
  const auto hit = std::bit_cast<Bytes>(std::bit_cast<Signed>(shifted) <
                                        static_cast<int8_t>(-0x80 + 26));
  return b ^ (hit & uint8_t{0x20});
}

template<bool ToLower>
IRS_FORCE_INLINE inline void CaseConvertAscii(char* dst, const char* src,
                                              size_t n) noexcept {
  if constexpr (ToLower) {
    absl::ascii_internal::AsciiStrToLower(dst, src, n);
  } else {
    absl::ascii_internal::AsciiStrToUpper(dst, src, n);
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

struct ScriptBlock {
  classify::Block bytes;
  uint32_t prefix;
};

IRS_FORCE_INLINE inline bool IsScriptLead(byte_type b) noexcept {
  return b == 0xC3 || (b & 0xFE) == 0xD0;
}

IRS_FORCE_INLINE inline bool IsGreekLead(byte_type b) noexcept {
  return (b & 0xFE) == 0xCE;
}

enum class Script : uint8_t {
  LatinCyrillic,
  Greek,
};

IRS_FORCE_INLINE inline classify::Cmp InRange(classify::Block b, uint8_t lo,
                                              uint8_t hi) noexcept {
  return std::bit_cast<classify::Cmp>(b + static_cast<uint8_t>(0x80 - lo)) <
         static_cast<int8_t>(hi - lo - 127);
}

template<bool ToLower, bool Fold = false>
IRS_FORCE_INLINE inline ScriptBlock ConvertScriptBlock(
  classify::Block b, classify::Block prev, classify::Block next) noexcept {
  static_assert(ToLower || !Fold);
  using classify::Block;
  using classify::Cmp;
  const auto bytes = [](Cmp c)
                       IRS_FORCE_INLINE { return std::bit_cast<Block>(c); };
  const Cmp ascii = std::bit_cast<Cmp>(b) >= int8_t{0};
  const Cmp cont = (b & uint8_t{0xC0}) == uint8_t{0x80};
  const Cmp next_cont = (next & uint8_t{0xC0}) == uint8_t{0x80};
  const Cmp c3 = b == uint8_t{0xC3};
  const Cmp d0 = b == uint8_t{0xD0};
  const Cmp d1 = b == uint8_t{0xD1};
  const Cmp lead = (c3 | d0 | d1) & next_cont;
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
    const uint32_t valid =
      classify::MoveMask(ascii | (cont & (row != uint8_t{0}) & ~irregular) |
                         (lead & ~lead_irregular));
    return {b + delta, static_cast<uint32_t>(std::countr_one(valid))};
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
    const uint32_t valid = classify::MoveMask(
      ascii |
      ((after_c3 | after_d0 | after_d1) & ~(after_c3 & (b == uint8_t{0xBF}))) |
      (lead & ~(c3 & (next == uint8_t{0xBF}))));
    return {b + delta, static_cast<uint32_t>(std::countr_one(valid))};
  }
}

template<bool Fold>
IRS_FORCE_INLINE inline ScriptBlock LowerGreekBlock(
  classify::Block b, classify::Block prev, classify::Block next) noexcept {
  using classify::Block;
  using classify::Cmp;
  const auto bytes = [](Cmp c)
                       IRS_FORCE_INLINE { return std::bit_cast<Block>(c); };
  const Cmp ascii = std::bit_cast<Cmp>(b) >= int8_t{0};
  const Cmp cont = (b & uint8_t{0xC0}) == uint8_t{0x80};
  const Cmp after_ce = cont & (prev == uint8_t{0xCE});
  const Cmp after_cf = cont & (prev == uint8_t{0xCF});
  const auto ce_alpha = [](Block c)
                          IRS_FORCE_INLINE { return InRange(c, 0x91, 0x9F); };
  const auto ce_shift = [](Block c) IRS_FORCE_INLINE {
    return InRange(c, 0xA0, 0xAB) & (c != uint8_t{0xA2});
  };
  const auto ce_keep = [](Block c) IRS_FORCE_INLINE {
    Cmp keep = InRange(c, 0xAC, 0xAF) | InRange(c, 0xB1, 0xBF);
    if constexpr (!Fold) {
      keep |= (c | uint8_t{0x20}) == uint8_t{0xB0};
    }
    return keep;
  };
  const auto cf_keep = [](Block c)
                         IRS_FORCE_INLINE { return InRange(c, 0x80, 0x8E); };
  Block delta = bytes(after_ce & ce_alpha(b)) & uint8_t{0x20};
  delta |= bytes(after_ce & ce_shift(b)) & uint8_t{0xE0};
  delta |= bytes(InRange(b, 'A', 'Z')) & uint8_t{0x20};
  delta |= bytes((b == uint8_t{0xCE}) & ce_shift(next)) & uint8_t{0x01};
  if constexpr (Fold) {
    delta |= bytes(after_cf & (b == uint8_t{0x82})) & uint8_t{0x01};
  }
  const uint32_t valid = classify::MoveMask(
    ascii | (after_ce & (ce_alpha(b) | ce_shift(b) | ce_keep(b))) |
    (after_cf & cf_keep(b)) |
    ((b == uint8_t{0xCE}) & (ce_alpha(next) | ce_shift(next) | ce_keep(next))) |
    ((b == uint8_t{0xCF}) & cf_keep(next)));
  return {b + delta, static_cast<uint32_t>(std::countr_one(valid))};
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
    } else {
      return ConvertScriptBlock<ToLower, Fold>(b, prev, next);
    }
  };
  SDB_ASSERT(size != 0 &&
             (S == Script::Greek ? IsGreekLead(in[0]) : IsScriptLead(in[0])));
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

template<bool ToLower>
size_t CaseConvertUtf8(std::string_view in, byte_type* dst) {
  static_assert(utf8_utils::kSimpleCaseMaxUtf8Growth <= 1);
  auto* out = dst;
  const auto* it = reinterpret_cast<const byte_type*>(in.data());
  const auto* end = it + in.size();
  const bool scripts = in.size() >= classify::kClassifyBlock;
  while (it != end) {
    if (*it < 0x80) {
      if (static_cast<size_t>(end - it) < classify::kClassifyBlock) {
        const auto c = static_cast<char>(*it++);
        *out++ = static_cast<byte_type>(ToLower ? absl::ascii_tolower(c)
                                                : absl::ascii_toupper(c));
        continue;
      }
      const auto block = classify::Load(it);
      const auto folded = CaseConvertAscii<ToLower>(block);
      std::memcpy(out, &folded, sizeof folded);
      const auto high =
        classify::MoveMask(std::bit_cast<classify::Cmp>(block) < 0);
      if (high == 0) {
        it += classify::kClassifyBlock;
        out += classify::kClassifyBlock;
        continue;
      }
      const auto ascii = std::countr_zero(high);
      it += ascii;
      out += ascii;
    }
    if (scripts && (IsScriptLead(*it) || (ToLower && IsGreekLead(*it)))) {
      const auto remaining = static_cast<size_t>(end - it);
      size_t run = 0;
      if (IsScriptLead(*it)) {
        run = ConvertScriptRun<ToLower>(it, remaining, out);
      } else if constexpr (ToLower) {
        run = ConvertScriptRun<true, false, Script::Greek>(it, remaining, out);
      }
      if (run != 0) {
        it += run;
        out += run;
        continue;
      }
    }
    if (*it >= 0xC2 && *it < 0xE0 && end - it >= 2 &&
        irs::utf8_utils::IsContinuation(it[1])) {
      const uint16_t mapped =
        kTwoByteCase<ToLower>[((it[0] & 0x1F) << 6) | (it[1] & 0x3F)];
      if (mapped != 0) {
        out[0] = static_cast<byte_type>(mapped >> 8);
        out[1] = static_cast<byte_type>(mapped);
        it += 2;
        out += 2;
        continue;
      }
    }
    const auto* cp_start = it;
    uint32_t cp = utf8_utils::ToChar32(it, end);
    if (cp > re2::Runemax) [[unlikely]] {
      const auto size = static_cast<size_t>(it - cp_start);
      std::memcpy(out, cp_start, size);
      out += size;
      continue;
    }
    if constexpr (ToLower) {
      cp = utf8_utils::CharToLowerSimple(cp);
    } else {
      cp = utf8_utils::CharToUpperSimple(cp);
    }
    const re2::Rune rune = cp;
    out += re2::runetochar(reinterpret_cast<char*>(out), &rune);
  }
  return out - dst;
}

bool AsciiCaseSafe(const char* locale_name) noexcept;

bool SimpleCaseSafe(const char* locale_name) noexcept;

}  // namespace irs::analysis::casing
