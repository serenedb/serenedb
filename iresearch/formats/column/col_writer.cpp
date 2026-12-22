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

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/main/database.hpp>
#include <iterator>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {

ColWriter::ColWriter(duckdb::DatabaseInstance& db, FileTracker& tracker,
                     WriteTier tier)
  : _tracker{tracker},
    _db{&db},
    _tier{tier},
    _file{
      [&tracker] { return format_utils::PrepareOutput(tracker, kColFile); }},
    _write_ctx{db.GetBufferManager(), _file} {}

ColWriter::~ColWriter() = default;

void ColWriter::SetFieldOptions(
  const IndexFieldOptions* field_options) noexcept {
  SDB_ASSERT(
    !_field_options || CompatibleFieldOptions(_field_options, field_options),
    "ColWriter::SetFieldOptions: encodings differ mid-segment");
  _field_options = field_options;
}

void ColWriter::AddColumn(field_id id, uint32_t parts) {
  SDB_ASSERT(parts == 1 || (parts != 0 && !_deferred));
  const bool added = _by_id.try_emplace(id, _columns.size()).second;
  SDB_ASSERT(added);
  _columns.emplace_back(parts);
}

ColumnWriter& ColWriter::OpenColumn(field_id id, duckdb::LogicalType type,
                                    ColumnWriterOptions options) {
  SDB_ASSERT(options.row_group_size != 0);
  options.codec_params.tier = _tier;
  if (const auto it = _by_id.find(id); it != _by_id.end()) {
    auto& column = _columns[it->second];
    SDB_ASSERT(column.size() == 1 && column.front().writer);
    auto& existing = *column.front().writer;
    SDB_ASSERT(existing.Type() == type && existing.Options() == options);
    return existing;
  }
  auto writer = [&] -> std::unique_ptr<ColumnWriter> {
    if (_idle && !_deferred) {
      if (auto& idle = (*_idle)[id];
          idle && idle->Type() == type && idle->Options() == options) {
        idle->Restart(*this);
        return std::move(idle);
      }
    }
    return std::make_unique<ColumnWriter>(*this, id, std::move(type), options,
                                          _deferred, 0);
  }();
  AddColumn(id, 1);
  auto& added = _columns.back().front().writer;
  added = std::move(writer);
  return *added;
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

ColumnWriter& ColWriter::OpenedColumn(field_id id) noexcept {
  auto& column = ColumnOf(id);
  SDB_ASSERT(column.size() == 1 && column.front().writer);
  return *column.front().writer;
}

void ColWriter::CloseColumn(field_id id) {
  auto& column = ColumnOf(id);
  SDB_ASSERT(column.size() == 1);
  Close(column.front());
}

ColWriter::Column& ColWriter::ColumnOf(field_id id) {
  const auto it = _by_id.find(id);
  SDB_ASSERT(it != _by_id.end());
  return _columns[it->second];
}

ColWriter::ColumnEntry& ColWriter::PartOf(field_id id, uint32_t part) {
  auto& column = ColumnOf(id);
  SDB_ASSERT(part < column.size());
  return column[part];
}

void ColWriter::Close(ColumnEntry& entry) {
  SDB_ASSERT(entry.writer);
  entry.writer->Finish();
  entry.meta = entry.writer->TakeMeta();
  if (_idle && !_deferred) {
    (*_idle)[entry.meta.id] = std::move(entry.writer);
  }
  entry.writer.reset();
}

ColumnWriter& ColWriter::OpenColumnPart(field_id id, uint32_t part,
                                        uint64_t first_row,
                                        duckdb::LogicalType type,
                                        const ColumnWriterOptions& options) {
  SDB_ASSERT(options.row_group_size != 0 &&
             options.distinct == DistinctStats::None);
  auto& writer = PartOf(id, part).writer;
  SDB_ASSERT(!writer);
  auto part_options = options;
  part_options.codec_params.tier = _tier;
  writer = std::make_unique<ColumnWriter>(*this, id, std::move(type),
                                          part_options, false, first_row);
  return *writer;
}

void ColWriter::CloseColumnPart(field_id id, uint32_t part) {
  Close(PartOf(id, part));
}

ColumnMeta ColWriter::Assemble(Column& column) {
  SDB_ASSERT(absl::c_all_of(column, [](const ColumnEntry& part) {
    return !part.writer &&
           part.meta.type.id() != duckdb::LogicalTypeId::INVALID;
  }));
  if (column.size() == 1) {
    return std::move(column.front().meta);
  }
  ColumnMeta meta;
  for (auto& part : column) {
    AppendPart(meta, std::move(part.meta));
  }
  return meta;
}

void ColWriter::Rollback() noexcept { _reader.reset(); }

void ColWriter::Reorder(uint64_t rows, std::span<const uint32_t> new2old) {
  SDB_ASSERT(new2old.empty() || new2old.size() == rows);
  for (auto& column : _columns) {
    auto& writer = *column.front().writer;
    writer.PadNullsTo(rows);
    writer.Reorder(new2old);
  }
}

std::vector<irs::StagedColumn> ColWriter::Snapshot(uint64_t rows) const {
  std::vector<irs::StagedColumn> columns;
  columns.reserve(_columns.size());
  for (const auto& column : _columns) {
    SDB_ASSERT(column.size() == 1 && column.front().writer);
    const auto& writer = *column.front().writer;
    columns.push_back(irs::StagedColumn{.id = writer.Id(),
                                        .type = writer.Type(),
                                        .chunks = writer.Snapshot(rows),
                                        .distinct = writer.Options().distinct});
  }
  return columns;
}

ColWriter::StagedSize ColWriter::Staged() const noexcept {
  StagedSize size;
  for (const auto& column : _columns) {
    size_t bytes = 0;
    for (const auto& part : column) {
      if (part.writer) {
        bytes += part.writer->StagedBytes();
      }
    }
    size.total += bytes;
    size.largest = std::max(size.largest, bytes);
  }
  return size;
}

constexpr auto kNoCancel = [] { return true; };

bool ColWriter::Commit(uint64_t target_row, std::span<const uint32_t> new2old) {
  return Commit(target_row, kNoCancel, new2old);
}

void ColWriter::EndRowGroup(uint64_t row, std::span<const field_id> behind) {
  SDB_ASSERT(!_deferred && _row_group_starts.empty());
  if (row == (_row_group_ends.empty() ? 0 : _row_group_ends.back())) {
    return;
  }
  _row_group_ends.push_back(row);
  for (auto& column : _columns) {
    auto& writer = column.front().writer;
    if (writer && !absl::c_linear_search(behind, writer->Id())) {
      writer->EndRowGroup(row);
    }
  }
}

uint64_t ColWriter::RowGroupRows(uint64_t row,
                                 uint64_t uniform) const noexcept {
  if (!_row_group_starts.empty()) {
    const auto next = absl::c_upper_bound(_row_group_starts, row);
    return next == _row_group_starts.end() ? uniform - row % uniform
                                           : *next - row;
  }
  const auto next = absl::c_upper_bound(_row_group_ends, row);
  const auto begin = next == _row_group_ends.begin() ? 0 : *std::prev(next);
  const auto left = uniform - (row - begin) % uniform;
  return next == _row_group_ends.end() ? left : std::min(left, *next - row);
}

uint64_t ColWriter::RowGroupSize() const noexcept {
  return _field_options ? _field_options->row_group_size
                        : DEFAULT_ROW_GROUP_SIZE;
}

bool ColWriter::KeepsRowGroups(
  uint64_t row, uint64_t rows,
  std::span<const uint64_t> starts) const noexcept {
  const auto uniform = RowGroupSize();
  if (row != 0 && RowGroupRows(row - 1, uniform) != 1) {
    return false;
  }
  for (uint64_t at = 0, group = 1; at < rows; ++group) {
    const auto end = [&] {
      if (starts.empty()) {
        return std::min(rows, at + uniform);
      }
      return group < starts.size() ? starts[group] : rows;
    }();
    if (RowGroupRows(row + at, uniform) != end - at) {
      return false;
    }
    at = end;
  }
  return true;
}

std::vector<uint64_t> ColWriter::EndedRowGroups(uint64_t rows) const {
  const auto uniform = RowGroupSize();
  std::vector<uint64_t> starts;
  bool ended = false;
  for (uint64_t row = 0; row < rows; row += RowGroupRows(row, uniform)) {
    ended = ended || row != starts.size() * uniform;
    starts.push_back(row);
  }
  if (!ended) {
    starts.clear();
  }
  return starts;
}

bool ColWriter::Commit(uint64_t target_row, absl::FunctionRef<bool()> progress,
                       std::span<const uint32_t> new2old) {
  if (_committed) {
    return true;
  }
  SDB_ASSERT(new2old.empty() || _deferred);
  if (!new2old.empty()) {
    Reorder(target_row, new2old);
  }
  SegmentMeta meta;
  if (_columns.empty()) {
    _reader = std::make_shared<SegmentReader>(*_db, nullptr, SegmentMeta{});
    _committed = true;
    return true;
  }
  for (auto& column : _columns) {
    auto& entry = column.front();
    if (!entry.writer) {
      continue;
    }
    if (!progress()) {
      return false;
    }
    SDB_ASSERT(column.size() == 1);
    Close(entry);
  }
  if (!_row_group_starts.empty()) {
    _row_group_starts.pop_back();
    meta.row_group_starts = std::move(_row_group_starts);
  } else if (!_row_group_ends.empty()) {
    meta.row_group_starts = EndedRowGroups(target_row);
  }
  SDB_IF_FAILURE("irs::ColWriterOmitsRowGroupStarts") {
    meta.row_group_starts.clear();
  }
  meta.columns.reserve(_columns.size());
  for (auto& column : _columns) {
    meta.columns.push_back(Assemble(column));
  }
  const auto out = _file.Finish();
  auto file =
    out ? format_utils::CloseOutput(*out, _tracker, kColFile) : nullptr;
  _reader =
    std::make_shared<SegmentReader>(*_db, std::move(file), std::move(meta));
  _committed = true;
  return true;
}

}  // namespace irs
