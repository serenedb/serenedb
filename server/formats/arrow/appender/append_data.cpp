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

#include "server/formats/arrow/appender/append_data.hpp"

#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"

namespace duckdb {

void ArrowAppendData::AppendValidity(const UnifiedVectorFormat& format,
                                     idx_t from, idx_t to) {
  if (null_count == 0 && format.validity.CannotHaveNull()) {
    return;
  }
  const auto rows = row_count + to - from;
  auto& buffer = GetValidityBuffer();
  buffer.resize(ValidityMask::ValidityMaskSize(rows), 0xFF);
  ValidityMask mask(buffer.GetData<validity_t>(), rows);
  mask.CopySel(format.validity, *format.sel, from, row_count, to - from);
  null_count += to - from - mask.CountValid(row_count, rows);
}

}  // namespace duckdb
