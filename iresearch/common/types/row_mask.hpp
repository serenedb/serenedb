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

#include <array>
#include <cstdint>

#include "iresearch/common/assert.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/types/selection_vector.hpp"
#include "iresearch/common/types/validity_mask.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"

namespace duckdb {

struct UnifiedVectorFormat;

class RowMask {
 public:
  static constexpr idx_t WORD_ROWS = ValidityMask::BITS_PER_VALUE;

  RowMask(idx_t row_count, bool matches)
    : row_count(row_count),
      words(ValidityMask::EntryCount(row_count),
            matches ? ~uint64_t(0) : uint64_t(0)) {
    ClearTail();
  }

  template<typename WORD>
  IRS_FORCE_INLINE static RowMask OfWords(idx_t row_count, WORD&& word_at) {
    RowMask rows(row_count);
    for (idx_t word = 0; word < rows.words.size(); word++) {
      rows.words[word] = word_at(word);
    }
    rows.ClearTail();
    return rows;
  }

  template<bool COLLECT_BITS = false, typename MATCH>
  IRS_FORCE_INLINE static RowMask Of(idx_t row_count, MATCH&& match) {
    return OfWords(row_count, [&](idx_t word) IRS_FORCE_INLINE {
      const auto first = word * WORD_ROWS;
      uint64_t bits = 0;
      std::array<bool, WORD_ROWS> flags;
      const auto collect = [&](idx_t rows) IRS_FORCE_INLINE {
        for (idx_t i = 0; i < rows; i++) {
          if constexpr (COLLECT_BITS) {
            bits |= uint64_t(match(first + i)) << i;
          } else {
            flags[i] = match(first + i);
          }
        }
      };
      if (row_count - first >= WORD_ROWS) {
        collect(WORD_ROWS);
      } else {
        flags.fill(false);
        collect(row_count - first);
      }
      return COLLECT_BITS ? bits : Pack(flags.data());
    });
  }

  static RowMask OfSelection(const SelectionVector& rows, idx_t selected,
                             idx_t row_count);
  static RowMask OfValid(const Vector& values, idx_t row_count);
  static RowMask OfTrue(const Vector& booleans, idx_t row_count);

  IRS_FORCE_INLINE static uint64_t Pack(const bool* matches) {
    using Flags = irs::simd::U8x64;
    return irs::simd::MoveMask(irs::simd::Load<Flags>(matches) != 0);
  }

  idx_t size() const { return row_count; }
  const uint64_t* data() const { return words.data(); }
  bool Any() const {
    return absl::c_any_of(words, [](uint64_t word) { return word != 0; });
  }
  idx_t Count() const;

  RowMask& operator&=(const RowMask& rows) {
    D_ASSERT(rows.row_count == row_count);
    for (idx_t word = 0; word < words.size(); word++) {
      words[word] &= rows.words[word];
    }
    return *this;
  }

  RowMask& operator|=(const RowMask& rows) {
    D_ASSERT(rows.row_count == row_count);
    for (idx_t word = 0; word < words.size(); word++) {
      words[word] |= rows.words[word];
    }
    return *this;
  }

  RowMask& operator-=(const RowMask& rows) {
    D_ASSERT(rows.row_count == row_count);
    for (idx_t word = 0; word < words.size(); word++) {
      words[word] &= ~rows.words[word];
    }
    return *this;
  }

  RowMask operator~() const {
    return OfWords(row_count,
                   [&](idx_t word) IRS_FORCE_INLINE { return ~words[word]; });
  }

  RowMask& operator&=(const ValidityMask& validity) {
    for (idx_t word = 0; validity.CanHaveNull() && word < words.size();
         word++) {
      words[word] &= validity.GetValidityEntry(word);
    }
    return *this;
  }

  void KeepValid(const UnifiedVectorFormat& values);

  RowMask Spread(const RowMask& among) const;

  idx_t Select(optional_ptr<const SelectionVector> sel,
               optional_ptr<SelectionVector> true_sel,
               optional_ptr<SelectionVector> false_sel) const;

 private:
  explicit RowMask(idx_t row_count)
    : row_count(row_count),
      words(ValidityMask::EntryCount(row_count),
            boost::container::default_init) {}

  void ClearTail() {
    if (row_count % WORD_ROWS != 0) {
      words.back() &= ValidityMask::EntryWithValidBits(row_count % WORD_ROWS);
    }
  }

  idx_t row_count;
  irs::containers::SmallVector<uint64_t, ValidityMask::STANDARD_ENTRY_COUNT>
    words;
};

}  // namespace duckdb
