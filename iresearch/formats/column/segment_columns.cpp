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
#include <absl/cleanup/cleanup.h>

#include <atomic>
#include <duckdb/common/serializer/binary_deserializer.hpp>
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
[[noreturn]] void ThrowCorruptedFooter(const Parts&... parts) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED), ERR_MSG(parts...));
}

void CheckBlockRange(const ColumnBlockMeta& m, field_id id,
                     uint64_t footer_offset) {
  if (!(InRange(m.file_offset, m.byte_size, footer_offset) &&
        InRange(m.shared_offset, m.shared_size, footer_offset))) [[unlikely]] {
    ThrowCorruptedFooter(".col reader: column data on column id ", id,
                         " out of range (offset ", m.file_offset, ", size ",
                         m.byte_size, ")");
  }
}

void CheckColumnMetaRanges(const ColumnMeta& meta, uint64_t footer_offset) {
  for (const auto& m : meta.data) {
    CheckBlockRange(m, meta.id, footer_offset);
  }
  for (const auto& m : meta.validity) {
    CheckBlockRange(m, meta.id, footer_offset);
  }
  for (const auto& c : meta.children) {
    CheckColumnMetaRanges(c, footer_offset);
  }
  for (const auto& rg : meta.variant_rgs) {
    CheckColumnMetaRanges(*rg.unshredded, footer_offset);
    if (rg.shredded) {
      CheckColumnMetaRanges(*rg.shredded, footer_offset);
    }
  }
}

void MoveDataBlocks(ColumnMeta& meta, ArenaAllocator& arena) {
  auto blocks = std::move(meta.data);
  meta.data = MakeArray<ColumnBlockMeta>(
    arena, blocks.size(), [&](size_t i) { return std::move(blocks[i]); });
  for (auto& child : meta.children) {
    MoveDataBlocks(child, arena);
  }
  for (const auto& rg : meta.variant_rgs) {
    MoveDataBlocks(*rg.unshredded, arena);
    if (rg.shredded) {
      MoveDataBlocks(*rg.shredded, arena);
    }
  }
}

}  // namespace

SegmentColumns::SegmentColumns(duckdb::DatabaseInstance& db,
                               duckdb::FileSystem& fs, std::string_view root,
                               std::string_view segment_name, FileSizes sizes,
                               duckdb::MappedFileAccess access)
  : _db{&db},
    _file{sizes.file != 0
            ? fs.OpenInputFile(
                fs.JoinPath(root, FileName(segment_name, kColFile)), access)
            : nullptr},
    _ctx{db, _file.get(), _arena.Account()} {
  if (!_file) {
    Adopt({});
    return;
  }
  auto footer = ArenaAllocator{_arena.Account()};
  containers::Fixed<ColumnMeta> columns;
  ArenaAppender<uint64_t> row_group_starts{footer};
  format_utils::ReadFooter(
    *_file, FileName(segment_name, kColFile), sizes, _arena.Account(),
    [&](duckdb::BinaryDeserializer& in, uint64_t data_size) {
      in.Set<duckdb::DatabaseInstance&>(db);
      columns = DeserializeColumnMetas(in, kColFieldColumns, "columns", footer,
                                       _arena, [&](const ColumnMeta& meta) {
                                         CheckColumnMetaRanges(meta, data_size);
                                       });
      in.ReadOptionalList(
        kColFieldRowGroupStarts, "row_group_starts",
        [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
          const auto start = list.ReadElement<uint64_t>();
          if (!(row_group_starts.empty() ? start == 0
                                         : start > row_group_starts.back()))
            [[unlikely]] {
            ThrowCorruptedFooter(
              ".col footer: row group starts are not increasing from 0");
          }
          row_group_starts.push_back(start);
        });
      in.Unset<duckdb::DatabaseInstance>();
    });
  absl::Cleanup destroy = [this] noexcept { DestroyEach(_readers); };
  Adopt({
    .columns = columns,
    .row_group_starts = row_group_starts.View(),
  });
  std::move(destroy).Cancel();
}

SegmentColumns::SegmentColumns(duckdb::DatabaseInstance& db,
                               duckdb::shared_ptr<duckdb::InputFile> file,
                               ColFooter footer)
  : _db{&db}, _file{std::move(file)}, _ctx{db, _file.get(), _arena.Account()} {
  for (auto& meta : footer.columns) {
    MoveDataBlocks(meta, _arena);
  }
  absl::Cleanup destroy = [this] noexcept { DestroyEach(_readers); };
  Adopt(footer);
  std::move(destroy).Cancel();
}

void SegmentColumns::Adopt(ColFooter footer) {
  const auto file_id = gNextFileId.fetch_add(1, std::memory_order_relaxed);
  if (!footer.columns.empty()) {
    Index(MakeColumnReaders(_arena, footer.columns.size(), [&](size_t i) {
      return ColumnReader::Make(std::move(footer.columns[i]), file_id, _arena);
    }));
  }
  const std::span<uint64_t> starts{
    _arena.Allocate<uint64_t>(footer.row_group_starts.size()),
    footer.row_group_starts.size()};
  absl::c_copy(footer.row_group_starts, starts.begin());
  _row_group_starts = starts;
}

SegmentColumns::SegmentColumns(duckdb::DatabaseInstance& db, Build build)
  : _db{&db}, _ctx{db, nullptr, _arena.Account()} {
  absl::Cleanup destroy = [this] noexcept { DestroyEach(_readers); };
  Index(build(_arena));
  std::move(destroy).Cancel();
}

void SegmentColumns::Index(Readers readers) {
  _readers = std::move(readers);
  const std::span<const ColumnReader*> columns{
    _arena.Allocate<const ColumnReader*>(_readers.size()), _readers.size()};
  _by_id.reserve(columns.size());
  for (size_t i = 0; i != columns.size(); ++i) {
    const auto* column = _readers[i];
    columns[i] = column;
    const bool ok = _by_id.emplace(column->Id(), column).second;
    SDB_ENSURE(ok, "columns: duplicate column field_id ", column->Id());
  }
  _columns = columns;
}

const ColumnReader* SegmentColumns::Column(field_id id) const noexcept {
  auto it = _by_id.find(id);
  return it == _by_id.end() ? nullptr : it->second;
}

}  // namespace irs
