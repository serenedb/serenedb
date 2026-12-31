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

#include <cstdint>

#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/containers/wavelet_matrix.hpp"
#include "iresearch/vector/row_mask.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

class WindowCountedRows {
 public:
  explicit WindowCountedRows(const idx_t count,
                             optional_ptr<SelectionVector> filter_sel = nullptr,
                             const idx_t filtered = 0)
    : rows(filter_sel ? RowMask::OfSelection(*filter_sel, filtered, count)
                      : RowMask(count, true)) {
    D_ASSERT(count != 0);
  }

  void KeepValid(const ValidityMask& mask, const idx_t offset) {
    if (mask.CannotHaveNull()) {
      return;
    }
    const auto entries = mask.GetData() + offset / BITS;
    const auto shift = offset % BITS;
    const auto last = (shift + rows.size() - 1) / BITS;
    rows &= RowMask::OfWords(rows.size(), [&](idx_t word) {
      auto valid = entries[word] >> shift;
      if (shift && word < last) {
        valid |= entries[word + 1] << (BITS - shift);
      }
      return valid;
    });
  }

  void KeepValid(const Vector& values) {
    rows &= RowMask::OfValid(values, rows.size());
  }

  bool Counts(const idx_t row) const {
    return (rows.data()[row / BITS] >> (row % BITS)) & 1;
  }

  template<typename OP>
  void VisitSkipped(OP&& operation) const {
    const auto used = Words();
    for (idx_t w = 0; w < used; ++w) {
      auto skipped = ~words[w];
      if (w == used - 1) {
        skipped &= irs::TailMask(count);
      }
      irs::ForEachSetBit(
        skipped, [&](const uint32_t bit) { operation(w * BITS + bit); });
    }
  }

  idx_t Select(SelectionVector& sel) const {
    return rows.Select(nullptr, &sel, nullptr);
  }

  void AddTo(irs::RankBitVector& bits, const idx_t offset) const {
    const auto shift = offset % BITS;
    auto target = offset / BITS;
    uint64_t carry = 0;
    for (idx_t w = 0; w * BITS < rows.size(); ++w) {
      const auto word = rows.data()[w];
      bits.AddToWord(target++, word << shift | carry);
      carry = shift ? word >> (BITS - shift) : 0;
    }
    if (carry) {
      bits.AddToWord(target, carry);
    }
  }

 private:
  static constexpr idx_t BITS = RowMask::WORD_ROWS;

  RowMask rows;
};

}  // namespace duckdb
