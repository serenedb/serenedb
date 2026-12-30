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
#include "iresearch/formats/column/output.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/scan_type.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::codecs {

template<typename Read>
void DeriveInto(const ColumnSegment& segment,
                const duckdb::SelectionVector& rows, duckdb::idx_t count,
                duckdb::Vector& result, duckdb::idx_t at, Read&& read) {
  SDB_ASSERT(count <= STANDARD_VECTOR_SIZE);
  const auto derive = [&](duckdb::Vector& strings, duckdb::idx_t from) {
    read(strings, from);
    segment.column.Derive(
      strings, count,
      [&](duckdb::idx_t i)
        IRS_FORCE_INLINE { return from + rows.get_index(i); },
      result,
      [&](duckdb::idx_t i) IRS_FORCE_INLINE { return at + rows.get_index(i); });
  };
  if (segment.column.KeepsType()) {
    derive(result, at);
    return;
  }
  auto strings = segment.ctx.Strings();
  derive(strings, 0);
}

template<const DecompressionFunction& kStrings>
void ScanViaStrings(const ColumnSegment& segment, ColumnScanState& state,
                    duckdb::idx_t count, duckdb::Vector& result,
                    duckdb::idx_t at, duckdb::ScanVectorType) {
  DeriveInto(segment, *duckdb::FlatVector::IncrementalSelectionVector(), count,
             result, at, [&](duckdb::Vector& strings, duckdb::idx_t from) {
               kStrings.scan(segment, state, count, strings, from,
                             duckdb::ScanVectorType::SCAN_FLAT_VECTOR);
             });
}

template<const DecompressionFunction& kStrings>
void SelectViaStrings(const ColumnSegment& segment, ColumnScanState& state,
                      duckdb::idx_t span, duckdb::Vector& result,
                      duckdb::idx_t at, const duckdb::SelectionVector& rows,
                      duckdb::idx_t count, duckdb::ScanVectorType) {
  DeriveInto(segment, *duckdb::FlatVector::IncrementalSelectionVector(), count,
             result, at, [&](duckdb::Vector& strings, duckdb::idx_t from) {
               kStrings.select(segment, state, span, strings, from, rows, count,
                               duckdb::ScanVectorType::SCAN_FLAT_VECTOR);
             });
}

template<const DecompressionFunction& kStrings>
void FetchViaStrings(const ColumnSegment& segment, ColumnFetchState& state,
                     const duckdb::idx_t* rows, duckdb::idx_t count,
                     duckdb::Vector& result,
                     const duckdb::SelectionVector& result_rows,
                     duckdb::idx_t at) {
  DeriveInto(segment, result_rows, count, result, at,
             [&](duckdb::Vector& strings, duckdb::idx_t from) {
               kStrings.fetch_rows(segment, state, rows, count, strings,
                                   result_rows, from);
             });
}

template<const DecompressionFunction& kStrings>
inline constexpr DecompressionFunction kViaStrings = [] consteval {
  auto f = kStrings;
  f.scan = ScanViaStrings<kStrings>;
  if (kStrings.select) {
    f.select = SelectViaStrings<kStrings>;
  }
  f.filter = nullptr;
  f.filter_runs = nullptr;
  f.fetch_rows = FetchViaStrings<kStrings>;
  return f;
}();

}  // namespace irs::codecs
