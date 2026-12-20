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
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include "iresearch/analysis/text/classify/block_masks.hpp"
#include "iresearch/icu/text/text_normalizer.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace irs::analysis::normalize {

using Form = duckdb::text::NormalizationForm;

namespace detail {

constexpr classify::ByteRange Range(uint8_t lo, uint8_t hi) noexcept {
  return {lo, static_cast<byte_type>(hi - lo)};
}

template<Form F>
struct FormSpec;

template<>
struct FormSpec<Form::NFC> {
  static constexpr classify::ByteRange kQcRanges[] = {
    Range(0xCC, 0xCD), Range(0xD6, 0xD9), Range(0xDB, 0xDD),
    Range(0xDF, 0xE1), Range(0xEA, 0xEA), Range(0xEF, 0xEF)};
  static constexpr uint8_t kPairLeads[] = {0xCE, 0xD2, 0xE2, 0xE3, 0xF0};
  IRS_FORCE_INLINE static constexpr bool PairIsUnsafeByte(uint8_t lead,
                                                          uint8_t next,
                                                          uint8_t third) {
    if (lead == 0xCE) {
      return next == 0x87;
    }
    if (lead == 0xE2) {
      switch (next) {
        case 0x80:
          return third <= 0x81;
        case 0x83:
          return (third >= 0x90 && third <= 0x9C) || third == 0xA1 ||
                 (third >= 0xA5 && third <= 0xB0);
        case 0x84:
          return third == 0xA6 || third == 0xAA || third == 0xAB;
        case 0x8C:
          return third == 0xA9 || third == 0xAA;
        case 0xAB:
          return third == 0x9C;
        case 0xB3:
          return third >= 0xAF && third <= 0xB1;
        case 0xB5:
          return third == 0xBF;
        case 0xB7:
          return third >= 0xA0;
        default:
          return false;
      }
    }
    if (lead == 0xE3) {
      return (next == 0x80 && third >= 0xAA && third <= 0xAF) ||
             (next == 0x82 && (third == 0x99 || third == 0x9A));
    }
    if (lead == 0xF0) {
      return next < 0x9F || next == 0xAF;
    }
    return next >= 0x83 && next <= 0x89;
  }
};

template<>
struct FormSpec<Form::NFKC> {
  static constexpr classify::ByteRange kQcRanges[] = {
    Range(0xC2, 0xC2), Range(0xC4, 0xC5), Range(0xC7, 0xC7),
    Range(0xCA, 0xCD), Range(0xD6, 0xD9), Range(0xDB, 0xDD),
    Range(0xDF, 0xE3), Range(0xEA, 0xEA), Range(0xEF, 0xF0)};
  static constexpr uint8_t kPairLeads[] = {0xCE, 0xCF, 0xD2};
  IRS_FORCE_INLINE static constexpr bool PairIsUnsafeByte(uint8_t lead,
                                                          uint8_t next,
                                                          uint8_t) {
    if (lead == 0xCE) {
      return next == 0x84 || next == 0x85 || next == 0x87;
    }
    if (lead == 0xCF) {
      return next >= 0x90;
    }
    return next >= 0x83 && next <= 0x87;
  }
};

template<Form F>
inline bool PairIsUnsafe(const char* data, size_t n, size_t pos) noexcept {
  if (pos + 1 >= n) {
    return true;
  }
  return FormSpec<F>::PairIsUnsafeByte(
    static_cast<uint8_t>(data[pos]), static_cast<uint8_t>(data[pos + 1]),
    pos + 2 < n ? static_cast<uint8_t>(data[pos + 2]) : uint8_t{0});
}

template<Form F>
inline constexpr auto kLeadClasses = [] {
  classify::NibbleClasses set;
  for (const auto [lo, span] : FormSpec<F>::kQcRanges) {
    for (int b = lo; b <= lo + span; ++b) {
      set.Add(static_cast<byte_type>(b), 0);
    }
  }
  for (const uint8_t lead : FormSpec<F>::kPairLeads) {
    set.Add(lead, 1);
  }
  return set;
}();

template<Form F>
IRS_FORCE_INLINE inline uint32_t SuspiciousMask(classify::Block block,
                                                const char* data, size_t n,
                                                size_t base) noexcept {
  static_assert(kLeadClasses<F>.Blockable());
  auto [suspicious, pairs] =
    classify::ClassifyNibbleClassesBlock(block, kLeadClasses<F>);
  classify::VisitSetBits(pairs, [&](uint32_t k) {
    if (PairIsUnsafe<F>(data, n, base + k)) {
      suspicious |= uint32_t{1} << k;
    }
  });
  return suspicious;
}

inline size_t ContextStart(const char* data, size_t i) noexcept {
  if (i == 0) {
    return 0;
  }
  --i;
  while (i > 0 && utf8_utils::IsContinuation(data[i])) {
    --i;
  }
  return i;
}

struct SuspiciousBlock {
  size_t pos;
  uint32_t mask;
};

template<Form F>
IRS_NO_INLINE SuspiciousBlock NextSuspiciousBlock(const char* data, size_t n,
                                                  size_t i) noexcept {
  const auto* bytes = reinterpret_cast<const byte_type*>(data);
  while (i + classify::kClassifyBlock <= n) {
    const auto block = classify::Load(bytes + i);
    if (classify::MoveMask(std::bit_cast<classify::Cmp>(block) < 0) == 0) {
      i = classify::SkipAscii(bytes, n, i + classify::kClassifyBlock);
      continue;
    }
    const uint32_t suspicious = SuspiciousMask<F>(block, data, n, i);
    if (suspicious != 0) {
      return {i, suspicious};
    }
    i += classify::kClassifyBlock;
  }
  return {i, 0};
}

}  // namespace detail

template<Form F>
constexpr size_t Bound(size_t n) noexcept {
  return duckdb::text::Normalizer::Utf8Bound(F, n);
}

inline bool SegmentDenormalized(Form form, const char* data,
                                size_t n) noexcept {
  return !duckdb::text::Normalizer::IsNormalized(form, {data, n});
}

enum class Normality : uint8_t {
  Clean,
  Normalized,
  Denormalized,
};

template<Form F>
inline Normality NormalityOf(const char* data, size_t n) noexcept {
  using namespace detail;
  const auto from = [&](size_t first) {
    const size_t start = ContextStart(data, first);
    return SegmentDenormalized(F, data + start, n - start)
             ? Normality::Denormalized
             : Normality::Normalized;
  };
  const auto* bytes = reinterpret_cast<const byte_type*>(data);
  const auto [i, suspicious] = NextSuspiciousBlock<F>(data, n, 0);
  if (suspicious != 0) {
    return from(i + std::countr_zero(suspicious));
  }
  if (i == n) {
    return Normality::Clean;
  }
  const bool whole = n >= classify::kClassifyBlock;
  SDB_ASSERT(whole || i == 0);
  const size_t base = whole ? n - classify::kClassifyBlock : 0;
  const auto tail =
    whole ? classify::Load(bytes + base) : classify::LoadPadded(bytes, n);
  const uint32_t live =
    whole ? ~uint32_t{0} << (i - base) : classify::LowBits(n);
  if ((classify::MoveMask(std::bit_cast<classify::Cmp>(tail) < 0) & live) ==
      0) {
    return Normality::Clean;
  }
  const uint32_t tail_suspicious =
    SuspiciousMask<F>(tail, data, n, base) & live;
  return tail_suspicious != 0 ? from(base + std::countr_zero(tail_suspicious))
                              : Normality::Clean;
}

template<Form F>
inline bool Denormalized(const char* data, size_t n) noexcept {
  return NormalityOf<F>(data, n) == Normality::Denormalized;
}

template<Form F>
inline size_t Compose(std::string_view in, char* out) noexcept {
  return duckdb::text::Normalizer::Normalize(F, in, out);
}

}  // namespace irs::analysis::normalize
