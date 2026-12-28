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

#include <cstdint>

#include "iresearch/utils/bits/words.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"

namespace duckdb {

inline constexpr idx_t MASK_WORDS = ValidityMask::STANDARD_ENTRY_COUNT;

inline idx_t CountRows(const uint64_t* mask, idx_t count) {
  return irs::CountBits(mask, ValidityMask::EntryCount(count));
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
