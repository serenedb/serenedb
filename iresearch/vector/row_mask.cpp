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

#include "iresearch/vector/row_mask.hpp"

#include <bit>

#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/unified_format.hpp"

namespace duckdb {

RowMask RowMask::OfSelection(const SelectionVector& rows, idx_t selected,
                             idx_t row_count) {
  absl::FixedArray<bool, STANDARD_VECTOR_SIZE> matches(row_count, false);
  for (idx_t i = 0; i < selected; i++) {
    matches[rows.get_index(i)] = true;
  }
  return Of(row_count, [&](idx_t row) { return matches[row]; });
}

RowMask RowMask::OfValid(const Vector& values, idx_t row_count) {
  if (values.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    return RowMask(row_count, !ConstantVector::IsNull(values));
  }
  UnifiedVectorFormat format;
  values.ToUnifiedFormat(format);
  RowMask rows(row_count, true);
  rows.KeepValid(format);
  return rows;
}

void RowMask::KeepValid(const UnifiedVectorFormat& values) {
  if (!values.validity.CanHaveNull()) {
    return;
  }
  const auto* const selection = values.sel->data();
  if (!selection) {
    *this &= values.validity;
    return;
  }
  *this &= Of<true>(row_count, [&](idx_t row) {
    return values.validity.RowIsValidUnsafe(selection[row]);
  });
}

RowMask RowMask::OfTrue(const Vector& booleans, idx_t row_count) {
  return UnaryExecutor::Match<uint8_t>(
    booleans, row_count, [](uint8_t value) { return value != 0; });
}

idx_t RowMask::Count() const {
  return irs::CountBits(words.data(), words.size());
}

RowMask RowMask::Spread(const RowMask& among) const {
  idx_t taken = 0;
  return OfWords(among.size(), [&](idx_t word) {
    const auto open = among.words[word];
    if (open == 0) {
      return uint64_t(0);
    }
    const auto first = taken / WORD_ROWS;
    const auto shift = taken % WORD_ROWS;
    auto matches = words[first] >> shift;
    if (shift != 0 && first + 1 < words.size()) {
      matches |= words[first + 1] << (WORD_ROWS - shift);
    }
    taken += static_cast<idx_t>(std::popcount(open));
    D_ASSERT(taken <= row_count);
    return irs::DepositBits(matches, open);
  });
}

idx_t RowMask::Select(optional_ptr<const SelectionVector> sel,
                      optional_ptr<SelectionVector> true_sel,
                      optional_ptr<SelectionVector> false_sel) const {
  if (!false_sel) {
    if (!true_sel) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Either true or false sel must be set"));
    }
    return true_sel->SelectMask(words.data(), row_count, sel.get());
  }
  const auto refused = ~*this;
  const auto select_true = [&] {
    if (true_sel) {
      true_sel->SelectMask(words.data(), row_count, sel.get());
    }
  };
  const bool overwrites_input = sel && false_sel->data() == sel->data();
  if (overwrites_input) {
    select_true();
  }
  const auto refused_count =
    false_sel->SelectMask(refused.words.data(), row_count, sel.get());
  if (!overwrites_input) {
    select_true();
  }
  return row_count - refused_count;
}

}  // namespace duckdb
