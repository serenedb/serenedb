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

#include "iresearch/formats/column/segment_columns.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <atomic>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/main/database.hpp>
#include <utility>
#include <vector>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

constinit std::atomic<uint64_t> gNextFileId{1};

}  // namespace

SegmentColumns::SegmentColumns(duckdb::DatabaseInstance& db,
                               duckdb::FileSystem& fs, std::string_view root,
                               std::string_view segment_name, uint64_t size,
                               ColumnsMeta meta,
                               duckdb::MappedFileAccess access)
  : _db{&db},
    _file{format_utils::OpenInput(fs, root, FileName(segment_name, kColFile),
                                  size, access)},
    _ctx{db, _file.get()} {
  Adopt(std::move(meta));
}

SegmentColumns::SegmentColumns(duckdb::DatabaseInstance& db,
                               duckdb::shared_ptr<duckdb::InputFile> file,
                               ColumnsMeta meta)
  : _db{&db}, _file{std::move(file)}, _ctx{db, _file.get()} {
  Adopt(std::move(meta));
}

void SegmentColumns::Adopt(ColumnsMeta meta) {
  const auto file_id = gNextFileId.fetch_add(1, std::memory_order_relaxed);
  _owned.reserve(meta.columns.size());
  for (auto& column : meta.columns) {
    Index(*_owned.emplace_back(ColumnReader::Make(std::move(column), file_id)));
  }
  _row_group_starts = std::move(meta.row_group_starts);
}

SegmentColumns::SegmentColumns(
  duckdb::DatabaseInstance& db,
  std::vector<std::unique_ptr<ColumnReader>> columns)
  : _db{&db}, _ctx{db, nullptr}, _owned{std::move(columns)} {
  for (const auto& col : _owned) {
    Index(*col);
  }
}

void SegmentColumns::Index(const ColumnReader& column) {
  const bool ok = _by_id.emplace(column.Id(), &column).second;
  SDB_ENSURE(ok, "columns: duplicate column field_id ", column.Id());
  _columns.push_back(&column);
}

const ColumnReader* SegmentColumns::Column(field_id id) const noexcept {
  auto it = _by_id.find(id);
  return it == _by_id.end() ? nullptr : it->second;
}

void WriteSegmentColumns(duckdb::BinarySerializer& out,
                         const SegmentColumns& columns) {
  const auto readers = columns.Columns();
  out.WriteOptionalList(
    kSegColumns, "columns", readers.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      list.WriteObject([&](duckdb::BinarySerializer& obj) {
        SerializeColumn(obj, *readers[i]);
      });
    });
  const auto starts = columns.RowGroupStarts();
  out.WriteOptionalList(
    kSegRowGroupStarts, "row_group_starts", starts.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      list.WriteElement(starts[i]);
    });
}

}  // namespace irs
