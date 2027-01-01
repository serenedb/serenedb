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

#include "iresearch/utils/encoding/code_set.hpp"

#include <bit>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::encoding {
namespace {

using simd::U8x16;
using simd::U8x32;
using U16x16 = simd::Vec<uint16_t, 16>;

using Quarters = std::array<std::array<uint8_t, 16>, 4>;

IRS_FORCE_INLINE uint32_t FindSome(const std::array<U8x16, 4>& tables,
                                   const uint16_t* codes) noexcept {
  const auto bytes = simd::Load<U8x32>(codes);
  const U8x32 low = bytes & 0x0F;
  const U8x32 high = bytes >> 4;
  const auto first = std::bit_cast<U16x16>(simd::Lookup16(tables[0], low) &
                                           simd::Lookup16(tables[1], high));
  const auto second = std::bit_cast<U16x16>(simd::Lookup16(tables[2], low) &
                                            simd::Lookup16(tables[3], high));
  return simd::MoveMask((first & 0xFF & second >> 8) != 0);
}

void FindPlain(const Quarters& quarters, const uint16_t* codes, size_t count,
               uint32_t* found) noexcept {
  std::array<U8x16, 4> tables;
  for (size_t i = 0; i != tables.size(); ++i) {
    tables[i] = simd::Load<U8x16>(quarters[i].data());
  }
  constexpr size_t kHalf = CodeSet::kTogether / 2;
  for (size_t i = 0; i < count; i += CodeSet::kTogether) {
    *found++ = FindSome(tables, codes + i) | FindSome(tables, codes + i + kHalf)
                                               << kHalf;
  }
}

#if defined(__x86_64__)
IRS_TARGET_AVX512_VBMI2 void FindWide(const uint16_t* low,
                                      const uint16_t* middle,
                                      const uint16_t* high,
                                      const uint16_t* codes, size_t count,
                                      uint32_t* found) noexcept {
  constexpr size_t kHalf = 32;
  const auto low_lo = _mm512_load_si512(low);
  const auto low_hi = _mm512_load_si512(low + kHalf);
  const auto middle_lo = _mm512_load_si512(middle);
  const auto middle_hi = _mm512_load_si512(middle + kHalf);
  const auto top = _mm512_load_si512(high);
  for (size_t i = 0; i < count; i += CodeSet::kTogether) {
    const auto code = _mm512_loadu_si512(codes + i);
    const auto in_all = _mm512_ternarylogic_epi64(
      _mm512_permutex2var_epi16(low_lo, code, low_hi),
      _mm512_permutex2var_epi16(middle_lo, _mm512_srli_epi16(code, 6),
                                middle_hi),
      _mm512_permutexvar_epi16(_mm512_srli_epi16(code, 12), top), 0x80);
    *found++ = _mm512_test_epi16_mask(in_all, in_all);
  }
}
#endif

}  // namespace

void CodeSet::Set(std::span<const uint16_t> codes) noexcept {
  _low.fill(0);
  _middle.fill(0);
  _high.fill(0);
  _quarters.fill({});
  const size_t count = codes.size();
  for (size_t i = 0; i != count; ++i) {
    const uint16_t code = codes[i];
    const auto bucket = static_cast<uint16_t>(1U << i * 16 / count);
    _low[code & 63] |= bucket;
    _middle[code >> 6 & 63] |= bucket;
    _high[code >> 12] |= bucket;
    const auto half = static_cast<uint8_t>(1U << i * 8 / count);
    for (size_t quarter = 0; quarter != _quarters.size(); ++quarter) {
      _quarters[quarter][code >> 4 * quarter & 15] |= half;
    }
  }
}

void CodeSet::Find(const uint16_t* codes, size_t count,
                   uint32_t* found) const noexcept {
#if defined(__x86_64__)
  if (HasAvx512Vbmi2()) {
    FindWide(_low.data(), _middle.data(), _high.data(), codes, count, found);
    return;
  }
#endif
  FindPlain(_quarters, codes, count, found);
}

}  // namespace irs::encoding
