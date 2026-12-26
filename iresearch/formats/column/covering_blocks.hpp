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
#include <iresearch/storage/statistics/base_statistics.hpp>
#include <span>

#include "iresearch/formats/column/column_reader.hpp"

namespace irs {

inline bool HoldsStatistics(const ColumnReader& column,
                            const duckdb::LogicalType& type,
                            uint64_t end) noexcept {
  return !column.DataBlocks().empty() && column.RowCount() >= end &&
         !column.Type().IsNested() && column.Type() == type;
}

struct CoveringBlocks {
  CoveringBlocks() = default;
  CoveringBlocks(const ColumnReader* column_p, uint64_t begin, uint64_t end)
    : column{column_p} {
    if (column) {
      first = column->Locate(begin);
      last = column->Locate(end - 1, first);
    }
  }

  std::span<const ColumnBlockMeta> Blocks() const noexcept {
    return column->DataBlocks().subspan(first.block,
                                        last.block - first.block + 1);
  }

  const duckdb::BaseStatistics& FirstStatistics() const noexcept {
    return Blocks().front().statistics;
  }

  bool OneBlock() const noexcept { return first.block == last.block; }

  bool HoldOnly(uint64_t begin, uint64_t end) const noexcept {
    return first.begin == begin && last.end == end;
  }

  void MergeOthers(duckdb::BaseStatistics& stats) const {
    for (const auto& block : Blocks().subspan(1)) {
      stats.Merge(block.statistics);
    }
  }

  const ColumnReader* column = nullptr;
  BlockWindow first;
  BlockWindow last;
};

}  // namespace irs
