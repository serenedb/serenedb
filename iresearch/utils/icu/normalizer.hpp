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
#include <span>
#include <string_view>

#include "iresearch/utils/bits/byte_set.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/icu/segment/block_masks.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb::text {

enum class NormalizationForm : uint8_t {
  NFC,
  NFD,
  NFKC,
  NFKD,
  NFKC_CF,
};

enum class Normality : uint8_t {
  CLEAN,
  NORMALIZED,
  DENORMALIZED,
};

inline constexpr size_t STRIP_MODE =
  static_cast<size_t>(NormalizationForm::NFKC_CF) + 1;

extern const std::array<irs::ByteClassifier, STRIP_MODE + 1>
  UNSAFE_LEAD_CLASSES;

class Normalizer {
 public:
  static void Normalize(NormalizationForm form, const uint32_t* input,
                        size_t size, irs::TrackedVector<uint32_t>& output);
  static bool IsNormalized(NormalizationForm form, const uint32_t* input,
                           size_t size, irs::TrackedVector<uint32_t>& scratch);
  static bool IsInert(NormalizationForm form, uint32_t c);

  static constexpr size_t Utf8Bound(NormalizationForm form, size_t size) {
    return size *
           (form == NormalizationForm::NFC || form == NormalizationForm::NFD
              ? 3
              : 11);
  }
  static size_t Normalize(NormalizationForm form, std::string_view input,
                          char* output);
  IRS_FORCE_INLINE static bool IsNormalized(NormalizationForm form,
                                            std::string_view input) {
    return GetNormality(form, input) != Normality::DENORMALIZED;
  }
  IRS_FORCE_INLINE static Normality GetNormality(NormalizationForm form,
                                                 std::string_view input) {
    namespace classify = irs::analysis::classify;
    if (form == NormalizationForm::NFKC_CF) {
      return GetNormalityFrom(form, input, 0);
    }
    if (input.size() >= classify::kClassifyBlock) {
      const auto first =
        irs::utf8_utils::AsciiPrefix(input.data(), input.size());
      return first == input.size() ? Normality::CLEAN
                                   : GetNormalityFrom(form, input, first);
    }
    const auto block = classify::LoadPadded(
      reinterpret_cast<const irs::byte_type*>(input.data()), input.size());
    if (!irs::simd::AnyHighBit(block)) {
      return Normality::CLEAN;
    }
    const auto unsafe = classify::ClassifyInSetBlock(
      block, UNSAFE_LEAD_CLASSES[static_cast<size_t>(form)]);
    return unsafe == 0
             ? Normality::CLEAN
             : GetNormalityFrom(form, input, std::countr_zero(unsafe));
  }

  static constexpr uint32_t FIRST_HANGUL_SYLLABLE = 0xAC00;
  static constexpr uint32_t LAST_HANGUL_SYLLABLE = 0xD7A3;
  static constexpr bool IsHangulSyllable(uint32_t c) {
    return c >= FIRST_HANGUL_SYLLABLE && c <= LAST_HANGUL_SYLLABLE;
  }
  static bool IsCanonicallyOrdered(std::span<const uint32_t> text);
  static void DecomposeHangul(std::span<const uint32_t> text,
                              irs::TrackedVector<uint32_t>& output);

  static constexpr size_t StripMarksBound(size_t size) { return 2 * size; }
  static size_t StripMarks(std::string_view input, char* output);

  static void RemoveNonspacingMarks(irs::TrackedVector<uint32_t>& text,
                                    std::span<const uint32_t> keep = {});
  static bool IsNonspacingMark(uint32_t c);

  static bool HasNfkcBoundaryBefore(uint32_t c);
  static uint8_t CombiningClass(uint32_t c);

 private:
  static Normality GetNormalityFrom(NormalizationForm form,
                                    std::string_view input, size_t first);
};

}  // namespace duckdb::text
