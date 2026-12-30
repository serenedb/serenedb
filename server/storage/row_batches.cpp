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

#include "server/storage/row_batches.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/data_chunk.hpp"

namespace sdb::connector {

void RowBatches::Add(duckdb::optional_idx batch, uint64_t rows) {
  if (!batch.IsValid()) {
    return;
  }
  if (_parts.empty() || _parts.back().batch != batch.GetIndex()) {
    const auto begin = Rows();
    _parts.push_back({.batch = batch.GetIndex(), .begin = begin, .end = begin});
  }
  _parts.back().end += rows;
}

void RowBatches::Append(const RowBatches& next) {
  const auto rows = Rows();
  irs::containers::ReserveMore(_parts, next._parts.size());
  for (const auto& [batch, begin, end] : next._parts) {
    _parts.push_back(
      {.batch = batch, .begin = rows + begin, .end = rows + end});
  }
}

void SortByBatch(duckdb::ClientContext& context, const RowBatches& batches,
                 duckdb::ColumnDataCollection& rows) {
  const auto by_batch = [](const BatchPart& lhs, const BatchPart& rhs) {
    return lhs.batch < rhs.batch;
  };
  if (absl::c_is_sorted(batches.Parts(), by_batch)) {
    return;
  }
  irs::TrackedVector<BatchPart> parts{batches.Parts().begin(),
                                      batches.Parts().end()};
  absl::c_sort(parts, by_batch);
  duckdb::ColumnDataCollection sorted{context, rows.Types()};
  duckdb::ColumnDataScanState scan;
  rows.InitializeScan(scan);
  duckdb::DataChunk chunk;
  rows.InitializeScanChunk(scan, chunk);
  duckdb::DataChunk part_rows;
  part_rows.InitializeEmpty(rows.Types());
  for (const auto& part : parts) {
    for (auto row = part.begin; row != part.end;) {
      [[maybe_unused]] const bool found = rows.Seek(row, scan, chunk);
      SDB_ASSERT(found);
      const auto end = std::min<uint64_t>(part.end, scan.next_row_index);
      part_rows.Slice(chunk, row - scan.current_row_index,
                      end - scan.current_row_index);
      sorted.Append(part_rows);
      row = end;
    }
  }
  rows.Swap(sorted);
}

}  // namespace sdb::connector
