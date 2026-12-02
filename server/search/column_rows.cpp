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

#include "search/column_rows.h"

#include <duckdb/common/allocator.hpp>
#include <duckdb/common/memory_file_system.hpp>
#include <duckdb/common/memory_mapped_file.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/column_writer.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/assert.hpp>
#include <limits>
#include <string_view>
#include <utility>

namespace sdb::search {
namespace {

constexpr std::string_view kRoot = "memory://rows";
constexpr std::string_view kName = "rows";

duckdb::MemoryFileSystem& Holding(duckdb::MemoryFileSystem& fs,
                                  irs::byte_type* image, uint64_t size) {
  fs.AddFile(fs.JoinPath(kRoot, irs::FileName(kName, irs::kColFile)), image,
             size);
  return fs;
}

struct OpenedImage {
  OpenedImage(duckdb::DatabaseInstance& db,
              std::unique_ptr<irs::byte_type[]> bytes, irs::FileSizes sizes)
    : image{std::move(bytes)},
      columns{db,    Holding(fs, image.get(), sizes.file), kRoot, kName,
              sizes, duckdb::MappedFileAccess::NORMAL} {}

  std::unique_ptr<irs::byte_type[]> image;
  duckdb::MemoryFileSystem fs;
  irs::SegmentColumns columns;
};

}  // namespace

ColumnRows CopyColumnRows(const irs::SegmentColumns& source,
                          std::span<const irs::ColumnReader* const> columns,
                          uint64_t rows) {
  if (!source.File() || columns.empty()) {
    return {};
  }
  duckdb::MemoryFileSystem fs;
  irs::FileTracker tracker{fs, kRoot, kName};
  irs::ColWriter writer{source.Database(), tracker};
  std::vector<irs::ColumnWriter*> copies;
  copies.reserve(columns.size());
  for (const auto* column : columns) {
    if (column->RowCount() != rows) {
      return {};
    }
    auto& copy = writer.OpenColumn(
      column->Id(), column->Type(),
      {
        .row_group_size = std::numeric_limits<uint32_t>::max(),
        .codec_params = {.compression_level = column->CompressionLevel()},
      });
    if (!copy.CopiesBlocks(*column, 0, rows)) {
      return {};
    }
    copies.push_back(&copy);
  }
  irs::ReadContext context{source};
  for (size_t i = 0; i != columns.size(); ++i) {
    irs::ColumnSource from{*columns[i], context};
    [[maybe_unused]] const bool copied =
      copies[i]->CopyRows(0, from, 0, rows, [] { return true; });
    SDB_ASSERT(copied && copies[i]->StagedBytes() == 0);
  }
  writer.Commit(rows);
  return {.file = writer.TakeReader(),
          .sizes = tracker.Files()[irs::KindIndex(irs::kColFile)],
          .rows = rows};
}

ColumnRows OpenColumnRows(duckdb::DatabaseInstance& db,
                          std::unique_ptr<irs::byte_type[]> image,
                          irs::FileSizes sizes, uint64_t rows) {
  auto opened =
    std::make_shared<const OpenedImage>(db, std::move(image), sizes);
  const auto* columns = &opened->columns;
  return {.file = {std::move(opened), columns}, .sizes = sizes, .rows = rows};
}

irs::bytes_view Image(const ColumnRows& rows) noexcept {
  const auto* file = rows.file->File();
  SDB_ASSERT(file && file->Data() && file->GetSize() == rows.sizes.file);
  return {file->Data(), rows.sizes.file};
}

RowsScan::RowsScan(const irs::SegmentColumns& file,
                   std::vector<const irs::ColumnReader*> columns)
  : _context{file}, _columns{std::move(columns)} {
  duckdb::vector<duckdb::LogicalType> types;
  types.reserve(_columns.size());
  for (const auto* column : _columns) {
    types.push_back(column->Type());
  }
  _chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
}

duckdb::DataChunk& RowsScan::Scan(uint64_t first, duckdb::idx_t count) {
  if (_scans.size() != _columns.size() || first < _next) {
    _scans.clear();
    _scans.reserve(_columns.size());
    for (const auto* column : _columns) {
      _scans.push_back(column->InitScan(_context));
    }
    _next = 0;
  }
  _chunk.Reset();
  for (size_t i = 0; i != _columns.size(); ++i) {
    if (first != _next) {
      _columns[i]->Skip(_scans[i], first - _next);
    }
    _columns[i]->Scan(_scans[i], _chunk.data[i], count);
  }
  _chunk.SetChildCardinality(count);
  _next = first + count;
  return _chunk;
}

}  // namespace sdb::search
