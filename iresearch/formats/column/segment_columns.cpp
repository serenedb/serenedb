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

bool InRange(uint64_t offset, uint64_t size, uint64_t end) noexcept {
  return size <= end && offset <= end - size;
}

template<typename... Parts>
[[noreturn]] void ThrowCorruptedMeta(const Parts&... parts) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED), ERR_MSG(parts...));
}

void CheckBlockRange(const ColumnBlockMeta& m, field_id id,
                     uint64_t data_size) {
  if (!(InRange(m.file_offset, m.byte_size, data_size) &&
        InRange(m.shared_offset, m.shared_size, data_size))) [[unlikely]] {
    ThrowCorruptedMeta(".col reader: column data on column id ", id,
                       " out of range (offset ", m.file_offset, ", size ",
                       m.byte_size, ")");
  }
}

void CheckColumnMetaRanges(const ColumnMeta& meta, uint64_t data_size) {
  for (const auto& m : meta.data) {
    CheckBlockRange(m, meta.id, data_size);
  }
  for (const auto& m : meta.validity) {
    CheckBlockRange(m, meta.id, data_size);
  }
  for (const auto& c : meta.children) {
    CheckColumnMetaRanges(c, data_size);
  }
  for (const auto& rg : meta.variant_rgs) {
    CheckColumnMetaRanges(*rg.unshredded, data_size);
    if (rg.shredded) {
      CheckColumnMetaRanges(*rg.shredded, data_size);
    }
  }
}

}  // namespace

std::string PackColumnsMeta(const SegmentColumnsMeta& meta) {
  return format_utils::PackMeta([&](duckdb::BinarySerializer& out) {
    out.WriteOptionalList(
      kColFieldColumns, "columns", meta.columns.size(),
      [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
        list.WriteObject([&](duckdb::BinarySerializer& obj) {
          SerializeColumnMeta(obj, meta.columns[i]);
        });
      });
    out.WriteOptionalList(
      kColFieldRowGroupStarts, "row_group_starts", meta.row_group_starts.size(),
      [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
        list.WriteElement(meta.row_group_starts[i]);
      });
  });
}

SegmentColumns::SegmentColumns(duckdb::DatabaseInstance& db,
                               duckdb::FileSystem& fs, std::string_view root,
                               std::string_view segment_name, uint64_t size,
                               std::string_view meta,
                               duckdb::MappedFileAccess access)
  : _db{&db},
    _file{format_utils::OpenInput(fs, root, FileName(segment_name, kColFile),
                                  size, access)},
    _ctx{db, _file.get()} {
  SegmentColumnsMeta parsed;
  if (meta.empty()) {
    Adopt(std::move(parsed));
    return;
  }
  format_utils::UnpackMeta(
    [&] {
      return absl::StrCat("the column metadata of '",
                          FileName(segment_name, kColFile), "'");
    },
    meta,
    [&](duckdb::BinaryDeserializer& in, duckdb::InputFileReader&) {
      in.Set<duckdb::DatabaseInstance&>(db);
      in.ReadOptionalList(
        kColFieldColumns, "columns",
        [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
          list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
            const auto& column =
              parsed.columns.emplace_back(DeserializeColumnMeta(obj));
            CheckColumnMetaRanges(column, size);
          });
        });
      in.ReadOptionalList(
        kColFieldRowGroupStarts, "row_group_starts",
        [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
          const auto start = list.ReadElement<uint64_t>();
          if (!(parsed.row_group_starts.empty()
                  ? start == 0
                  : start > parsed.row_group_starts.back())) [[unlikely]] {
            ThrowCorruptedMeta(
              ".col metadata: row group starts are not increasing from 0");
          }
          parsed.row_group_starts.push_back(start);
        });
      in.Unset<duckdb::DatabaseInstance>();
    });
  Adopt(std::move(parsed));
}

SegmentColumns::SegmentColumns(duckdb::DatabaseInstance& db,
                               duckdb::shared_ptr<duckdb::InputFile> file,
                               SegmentColumnsMeta meta)
  : _db{&db}, _file{std::move(file)}, _ctx{db, _file.get()} {
  Adopt(std::move(meta));
}

void SegmentColumns::Adopt(SegmentColumnsMeta meta) {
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

}  // namespace irs
