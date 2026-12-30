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

#include <cstddef>
#include <cstdint>
#include <string_view>

#include "iresearch/utils/icu/locale.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb::text {

enum class CaseFolding : uint8_t {
  DEFAULT,
  TURKIC,
};

enum class CaseMapping : uint8_t {
  NONE,
  LOWER,
  UPPER,
  FOLD,
  SIMPLE_LOWER,
  SIMPLE_UPPER,
};

class CaseMap {
 public:
  static void ToLower(CaseLocale locale, const uint32_t* input, size_t size,
                      irs::TrackedVector<uint32_t>& output) {
    ToLower(locale, input, size, 0, size, output);
  }
  static void ToLower(CaseLocale locale, const uint32_t* text, size_t size,
                      size_t begin, size_t end,
                      irs::TrackedVector<uint32_t>& output);
  static void ToUpper(CaseLocale locale, const uint32_t* input, size_t size,
                      irs::TrackedVector<uint32_t>& output);
  static void Fold(CaseFolding folding, const uint32_t* input, size_t size,
                   irs::TrackedVector<uint32_t>& output);

  static constexpr size_t FOLD_BLOCK = 32;
  static constexpr size_t FoldBound(size_t size) {
    return 3 * size + FOLD_BLOCK;
  }
  static size_t Fold(std::string_view input, char* output, bool& expanded);

  static bool IsCaseIgnorable(uint32_t c);
  static bool IsInvariant(CaseMapping mapping, CaseLocale locale,
                          CaseFolding folding, uint32_t c);
};

}  // namespace duckdb::text
