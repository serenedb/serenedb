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

#include <algorithm>
#include <array>
#include <cstdint>

#include "iresearch/common/types/selection_vector.hpp"
#include "iresearch/common/types/validity_mask.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/unified_vector_format.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/wavelet_matrix.hpp"

namespace duckdb {

class WindowCountedRows {
 public:
  explicit WindowCountedRows(const idx_t count,
                             optional_ptr<SelectionVector> filter_sel = nullptr,
                             const idx_t filtered = 0)
    : count(count) {
    D_ASSERT(count != 0);
    const auto used = Words();
    if (filter_sel) {
      std::fill_n(words.begin(), used, 0);
      for (idx_t i = 0; i < filtered; ++i) {
        const auto row = filter_sel->get_index(i);
        words[row / BITS] |= uint64_t(1) << (row % BITS);
      }
    } else {
      std::fill_n(words.begin(), used, ~uint64_t(0));
      words[used - 1] >>= used * BITS - count;
    }
  }

  void KeepValid(const ValidityMask& mask, const idx_t offset) {
    if (mask.CannotHaveNull()) {
      return;
    }
    const auto entries = mask.GetData() + offset / BITS;
    const auto shift = offset % BITS;
    const auto last = (shift + count - 1) / BITS;
    for (idx_t w = 0; w < Words(); ++w) {
      auto valid = entries[w] >> shift;
      if (shift && w < last) {
        valid |= entries[w + 1] << (BITS - shift);
      }
      words[w] &= valid;
    }
  }

  void KeepValid(const Vector& values) {
    if (values.GetVectorType() == VectorType::FLAT_VECTOR) {
      KeepValid(FlatVector::Validity(values), 0);
      return;
    }
    UnifiedVectorFormat format;
    values.ToUnifiedFormat(format);
    if (format.validity.CannotHaveNull()) {
      return;
    }
    for (idx_t i = 0; i < count; ++i) {
      const uint64_t null =
        !format.validity.RowIsValidUnsafe(format.sel->get_index(i));
      words[i / BITS] &= ~(null << (i % BITS));
    }
  }

  bool Counts(const idx_t row) const {
    return (words[row / BITS] >> (row % BITS)) & 1;
  }

  idx_t Select(SelectionVector& sel) const {
    return sel.SelectMask(words.data(), count);
  }

  void AddTo(irs::RankBitVector& bits, const idx_t offset) const {
    const auto shift = offset % BITS;
    auto target = offset / BITS;
    uint64_t carry = 0;
    for (idx_t w = 0; w < Words(); ++w) {
      bits.AddToWord(target++, words[w] << shift | carry);
      carry = shift ? words[w] >> (BITS - shift) : 0;
    }
    if (carry) {
      bits.AddToWord(target, carry);
    }
  }

 private:
  static constexpr idx_t BITS = 64;

  idx_t Words() const { return irs::math::DivCeil64(count, BITS); }

  const idx_t count;
  std::array<uint64_t, STANDARD_VECTOR_SIZE / BITS> words;
};

}  // namespace duckdb
