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
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/main/database.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/formats/column/segment_columns.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/types.hpp>
#include <iresearch/utils/string.hpp>
#include <memory>
#include <span>
#include <vector>

namespace sdb::search {

struct ColumnRows {
  std::shared_ptr<const irs::SegmentColumns> file;
  irs::FileSizes sizes;
  uint64_t rows = 0;
};

ColumnRows CopyColumnRows(const irs::SegmentColumns& source,
                          std::span<const irs::ColumnReader* const> columns,
                          uint64_t rows);

ColumnRows OpenColumnRows(duckdb::DatabaseInstance& db,
                          std::unique_ptr<irs::byte_type[]> image,
                          irs::FileSizes sizes, uint64_t rows);

irs::bytes_view Image(const ColumnRows& rows) noexcept;

class RowsScan {
 public:
  RowsScan(const irs::SegmentColumns& file,
           std::vector<const irs::ColumnReader*> columns);

  duckdb::DataChunk& Scan(uint64_t first, duckdb::idx_t count);

 private:
  irs::ReadContext _context;
  std::vector<const irs::ColumnReader*> _columns;
  std::vector<irs::ColumnReader::ScanState> _scans;
  duckdb::DataChunk _chunk;
  uint64_t _next = 0;
};

}  // namespace sdb::search
