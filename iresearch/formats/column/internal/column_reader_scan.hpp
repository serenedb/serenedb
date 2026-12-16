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

#include <absl/cleanup/cleanup.h>

#include <iresearch/common/types.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/storage/statistics/string_stats.hpp>
#include <utility>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/utils/assert.hpp"

namespace irs::column_internal {

inline bool BorrowsBlockStrings(const codecs::ColumnSegment& segment,
                                ColumnOutput produced) {
  return segment.codec == duckdb::CompressionType::COMPRESSION_UNCOMPRESSED &&
         segment.type.InternalType() == duckdb::PhysicalType::VARCHAR &&
         ScanColumn::Borrows(produced);
}

inline bool CodecProduces(bool (*produces)(ColumnOutput) noexcept,
                          const duckdb::BaseStatistics& stats,
                          const ScanColumn& column) noexcept {
  return !column.Derived() ||
         (produces &&
          produces(ScanColumn::ForSegment(
            column.Output(), !duckdb::StringStats::CanContainUnicode(stats))));
}

inline bool CodecFilters(const codecs::DecompressionFunction& function,
                         const duckdb::BaseStatistics& stats,
                         const codecs::ColumnScanState& state) noexcept {
  return function.filter &&
         CodecProduces(function.produces, stats, state.output) &&
         CodecProduces(function.produces, stats, state.filtered);
}

inline void FetchSegmentRows(const codecs::ColumnSegment& segment,
                             codecs::ColumnFetchState& state,
                             const duckdb::idx_t* rows, duckdb::idx_t count,
                             duckdb::Vector& result,
                             const duckdb::SelectionVector& result_sel,
                             duckdb::idx_t result_offset) {
  SDB_ASSERT(count != 0 && rows[count - 1] < segment.count);
  const auto& function = segment.function;
  if (CodecProduces(function.fetches, segment.stats, state.column)) {
    function.fetch_rows(segment, state, rows, count, result, result_sel,
                        result_offset);
    return;
  }
  auto column = std::exchange(state.column, ScanColumn::Values(segment.type));
  absl::Cleanup restore = [&] { state.column = std::move(column); };
  auto& values = codecs::Scratch(state.values, segment.type, count);
  function.fetch_rows(segment, state, rows, count, values,
                      *duckdb::FlatVector::IncrementalSelectionVector(), 0);
  column.Apply(
    values, count, [](duckdb::idx_t i) { return i; },
    [&](duckdb::idx_t i) { return result_offset + result_sel.get_index(i); },
    result, !duckdb::StringStats::CanContainUnicode(segment.stats));
}

}  // namespace irs::column_internal
