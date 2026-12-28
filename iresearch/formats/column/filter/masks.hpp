////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <bit>
#include <cstdint>

#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"

namespace duckdb {

inline constexpr idx_t MASK_WORDS = ValidityMask::STANDARD_ENTRY_COUNT;

inline idx_t CountRows(const uint64_t* mask, idx_t count) {
  const auto words = (count + 63) / 64;
  idx_t rows = 0;
  for (idx_t w = 0; w < words; w++) {
    rows += UnsafeNumericCast<idx_t>(std::popcount(mask[w]));
  }
  return rows;
}

inline idx_t MaskToSelection(const uint64_t* mask, idx_t count,
                             SelectionVector& sel) {
  const auto rows = CountRows(mask, count);
  if (rows != count) {
    sel.SelectMask(mask, count);
  }
  return rows;
}

}  // namespace duckdb
