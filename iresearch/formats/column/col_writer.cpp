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

#include "iresearch/formats/column/col_writer.hpp"

#include <absl/algorithm/container.h>

#include <cstddef>
#include <cstring>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/main/database.hpp>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {

ColWriter::ColWriter(duckdb::DatabaseInstance& db, FileTracker& tracker,
                     TrackedAllocator<> alloc, WriteTier tier)
  : _tracker{tracker}, _db{&db}, _tier{tier}, _alloc{alloc} {}

ColWriter::~ColWriter() {
  if (_out && !_committed) {
    Rollback();
  }
}

void ColWriter::EnsureOut() {
  if (_out) {
    return;
  }
  _out = format_utils::PrepareOutput(_tracker, kColFile);
  _write_ctx = std::make_unique<WriteContext>(_db->GetBufferManager(), *_out);
}

void ColWriter::SetFieldOptions(
  const IndexFieldOptions* field_options) noexcept {
  SDB_ASSERT(
    !_field_options || CompatibleFieldOptions(_field_options, field_options),
    "ColWriter::SetFieldOptions: encodings differ mid-segment");
  _field_options = field_options;
}

ColumnWriter& ColWriter::OpenColumn(field_id id, duckdb::LogicalType type,
                                    ColumnWriterOptions options) {
  SDB_ASSERT(options.row_group_size != 0);
  options.codec_params.tier = _tier;
  if (const auto it = _by_id.find(id); it != _by_id.end()) {
    SDB_ASSERT(_columns[it->second].writer);
    auto& existing = *_columns[it->second].writer;
    SDB_ASSERT(existing.Type() == type && existing.Options() == options);
    return existing;
  }
  if (!_deferred) {
    EnsureOut();
  }
  _by_id.emplace(id, _columns.size());
  auto& writer =
    _columns.emplace_back(ColumnEntry{.meta = ColumnMeta{_alloc}}).writer;
  writer = MakeTrackedUnique<ColumnWriter>(_alloc, *this, id, std::move(type),
                                           options, _deferred);
  return *writer;
}

ColumnWriter& ColWriter::OpenColumn(field_id id, duckdb::LogicalType type) {
  ColumnWriterOptions options;
  if (_field_options) {
    const auto opts = _field_options->GetColumnOptions(id);
    options = {
      .skip_validity = opts.skip_validity,
      .row_group_size = _field_options->row_group_size,
      .compression = opts.compression,
      .distinct = opts.distinct,
      .codec_params = _field_options->CodecParams(opts),
    };
  }
  return OpenColumn(id, std::move(type), options);
}

void ColWriter::Close(ColumnEntry& entry) {
  SDB_ASSERT(entry.writer);
  entry.writer->Finish();
  entry.meta = entry.writer->TakeMeta();
  entry.writer.reset();
}

void ColWriter::Rollback() noexcept {
  _reader.reset();
  _write_ctx.reset();
  _out.reset();
}

std::vector<StagedColumn> ColWriter::Snapshot(uint64_t rows,
                                              TrackedAllocator<> alloc) const {
  std::vector<StagedColumn> columns;
  columns.reserve(_columns.size());
  for (const auto& entry : _columns) {
    SDB_ASSERT(entry.writer);
    const auto& writer = *entry.writer;
    columns.push_back(StagedColumn{.id = writer.Id(),
                                   .type = writer.Type(),
                                   .chunks = writer.Snapshot(rows, alloc),
                                   .distinct = writer.Options().distinct});
  }
  return columns;
}

size_t ColWriter::StagedBytes() const noexcept {
  size_t bytes = 0;
  for (const auto& entry : _columns) {
    bytes += entry.writer->StagedBytes();
  }
  return bytes;
}

constexpr auto kNoCancel = [] { return true; };

bool ColWriter::Commit(uint64_t target_row) {
  return Commit(target_row, kNoCancel);
}

uint64_t ColWriter::RowGroupRows(uint64_t row,
                                 uint64_t uniform) const noexcept {
  const auto next = absl::c_upper_bound(_row_group_starts, row);
  return next == _row_group_starts.end() ? uniform - row % uniform
                                         : *next - row;
}

bool ColWriter::Commit(uint64_t target_row,
                       absl::FunctionRef<bool()> progress) {
  if (_committed) {
    return true;
  }
  ColFooter footer;
  if (_columns.empty() && !_out) {
    _reader =
      std::make_shared<const SegmentColumns>(*_db, nullptr, ColFooter{});
    _committed = true;
    return true;
  }
  EnsureOut();
  for (auto& entry : _columns) {
    if (!progress()) {
      return false;
    }
    Close(entry);
  }
  auto row_groups =
    _row_group_starts.empty() ? size_t{0} : _row_group_starts.size() - 1;
  SDB_IF_FAILURE("irs::ColWriterOmitsRowGroupStarts") { row_groups = 0; }
  footer.row_group_starts.assign(_row_group_starts.begin(),
                                 _row_group_starts.begin() + row_groups);
  footer.columns.reserve(_columns.size());
  for (auto& entry : _columns) {
    footer.columns.push_back(std::move(entry.meta));
  }
  const auto footer_len = format_utils::WriteFooter(
    *_out, _alloc, [&](duckdb::BinarySerializer& out) {
      out.WriteOptionalList(
        kColFieldColumns, "columns", footer.columns.size(),
        [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
          list.WriteObject([&](duckdb::BinarySerializer& obj) {
            SerializeColumnMeta(obj, footer.columns[i]);
          });
        });
      out.WriteOptionalList(
        kColFieldRowGroupStarts, "row_group_starts",
        footer.row_group_starts.size(),
        [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
          list.WriteElement(footer.row_group_starts[i]);
        });
    });
  auto file = format_utils::CloseOutput(*_out, _tracker, kColFile, footer_len);
  _out.reset();
  _reader = std::make_shared<const SegmentColumns>(*_db, std::move(file),
                                                   std::move(footer));
  _committed = true;
  return true;
}

}  // namespace irs
