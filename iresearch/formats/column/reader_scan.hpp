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

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::column_internal {

inline bool BorrowsBlockStrings(const codecs::ColumnSegment& segment) {
  return segment.codec == duckdb::CompressionType::COMPRESSION_UNCOMPRESSED &&
         segment.column.Type(segment.type).InternalType() ==
           duckdb::PhysicalType::VARCHAR;
}

inline duckdb::ValidityMask& ResetAllValid(duckdb::Vector& v,
                                           duckdb::idx_t count) {
  v.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto& mask = duckdb::FlatVector::ValidityMutable(v);
  if (mask.CanHaveNull()) {
    mask.SetAllValid(count);
  }
  return mask;
}

inline duckdb::idx_t FilterNulls(const duckdb::ValidityMask& mask,
                                 NullCheckKind null_check, duckdb::idx_t span,
                                 duckdb::SelectionVector& sel,
                                 duckdb::idx_t sel_count) {
  const bool want_valid = null_check == NullCheckKind::IsNotNull;
  const duckdb::SelectionVector every_row;
  const auto& listed = sel_count == span ? every_row : sel;
  duckdb::idx_t kept = 0;
  for (duckdb::idx_t k = 0; k < sel_count; ++k) {
    const auto idx = listed.get_index(k);
    if (mask.RowIsValid(idx) == want_valid) {
      sel.set_index(kept++, idx);
    }
  }
  return kept;
}

inline void FetchSegmentRows(const codecs::ColumnSegment& segment,
                             codecs::ColumnFetchState& state,
                             const duckdb::idx_t* rows, duckdb::idx_t count,
                             duckdb::Vector& result,
                             const duckdb::SelectionVector& result_sel,
                             duckdb::idx_t result_offset) {
  SDB_ASSERT(count != 0 && rows[count - 1] < segment.count);
  segment.function.fetch_rows(segment, state, rows, count, result, result_sel,
                              result_offset);
}

}  // namespace irs::column_internal
