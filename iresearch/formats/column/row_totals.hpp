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

#include <cstddef>
#include <cstdint>
#include <iresearch/storage/statistics/base_statistics.hpp>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/internal/write_chunk.hpp"

namespace irs {

bool SumFits(const duckdb::BaseStatistics& stats, uint64_t rows);

class RowTotals {
 public:
  explicit RowTotals(const WriteRows& rows) noexcept : _rows{rows} {}

  codecs::FrameSums& Frames() noexcept { return _frames; }

  void SetNext(duckdb::BaseStatistics& stats, uint64_t count);

 private:
  WriteRows _rows;
  codecs::FrameSums _frames;
  uint64_t _row = 0;
  size_t _chunk = 0;
  uint64_t _chunk_row = 0;
};

}  // namespace irs
