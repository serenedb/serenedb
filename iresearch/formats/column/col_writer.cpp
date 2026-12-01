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
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/main/database.hpp>
#include <iterator>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

uint64_t BlockRows(const std::vector<ColumnBlockMeta>& blocks) {
  uint64_t rows = 0;
  for (const auto& block : blocks) {
    rows += block.tuple_count;
  }
  return rows;
}

uint64_t MetaRows(const ColumnMeta& meta) {
  return BlockRows(meta.data.empty() ? meta.validity : meta.data);
}

void AppendPart(ColumnMeta& meta, ColumnMeta& part) {
  SDB_ASSERT(part.list_parts.empty() && part.variant_rgs.empty() &&
             !part.distinct);
  if (meta.type.id() == duckdb::LogicalTypeId::INVALID) {
    meta.id = part.id;
    meta.type = std::move(part.type);
    meta.compression_level = part.compression_level;
  }
  if (meta.children.empty()) {
    meta.children.resize(part.children.size());
  }
  SDB_ASSERT(meta.children.size() == part.children.size());
  if (meta.type.InternalType() == duckdb::PhysicalType::LIST &&
      !meta.data.empty()) {
    meta.list_parts.push_back(ListPart{
      .row = BlockRows(meta.data),
      .code = MetaRows(meta.children[1]),
      .elem = MetaRows(meta.children[0]),
    });
  }
  absl::c_move(part.data, std::back_inserter(meta.data));
  absl::c_move(part.validity, std::back_inserter(meta.validity));
  for (size_t i = 0; i != part.children.size(); ++i) {
    AppendPart(meta.children[i], part.children[i]);
  }
}

}  // namespace

ColWriter::ColWriter(duckdb::DatabaseInstance& db, FileTracker& tracker,
                     WriteTier tier)
  : _tracker{tracker}, _db{&db}, _tier{tier} {}

ColWriter::~ColWriter() {
  if (_file && !_committed) {
    Rollback();
  }
}

void ColWriter::EnsureOut() {
  if (_file) {
    return;
  }
  _file = std::make_unique<ColFileWriter>(
    format_utils::PrepareOutput(_tracker, kColFile));
  _write_ctx = std::make_unique<WriteContext>(_db->GetBufferManager(), *_file);
}

void ColWriter::SetFieldOptions(
  const IndexFieldOptions* field_options) noexcept {
  SDB_ASSERT(
    !_field_options || CompatibleFieldOptions(_field_options, field_options),
    "ColWriter::SetFieldOptions: encodings differ mid-segment");
  _field_options = field_options;
}

ColWriter::Column& ColWriter::AddColumn(field_id id, uint32_t parts,
                                        bool whole) {
  SDB_ASSERT(whole || !_deferred);
  if (!_deferred) {
    EnsureOut();
  }
  const bool added = _by_id.try_emplace(id, _columns.size()).second;
  SDB_ASSERT(added);
  return *_columns.emplace_back(std::make_unique<Column>(parts, whole));
}

ColumnWriter& ColWriter::OpenColumn(field_id id, duckdb::LogicalType type,
                                    ColumnWriterOptions options) {
  SDB_ASSERT(options.row_group_size != 0);
  options.codec_params.tier = _tier;
  if (const auto it = _by_id.find(id); it != _by_id.end()) {
    auto& column = *_columns[it->second];
    SDB_ASSERT(column.whole && column.parts.front().writer);
    auto& existing = *column.parts.front().writer;
    SDB_ASSERT(existing.Type() == type && existing.Options() == options);
    return existing;
  }
  auto& writer = AddColumn(id, 1, true).parts.front().writer;
  writer = std::make_unique<ColumnWriter>(*this, id, std::move(type), options,
                                          _deferred, 0);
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

ColumnWriter& ColWriter::OpenedColumn(field_id id) noexcept {
  auto& column = ColumnOf(id);
  SDB_ASSERT(column.whole && column.parts.front().writer);
  return *column.parts.front().writer;
}

void ColWriter::CloseColumn(field_id id) {
  auto& column = ColumnOf(id);
  SDB_ASSERT(column.whole);
  Close(column.parts.front());
}

void ColWriter::PlanParts(field_id id, uint32_t parts) {
  AddColumn(id, parts, false);
}

ColWriter::Column& ColWriter::ColumnOf(field_id id) {
  const auto it = _by_id.find(id);
  SDB_ASSERT(it != _by_id.end());
  return *_columns[it->second];
}

ColWriter::ColumnEntry& ColWriter::PartOf(field_id id, uint32_t part) {
  auto& column = ColumnOf(id);
  SDB_ASSERT(!column.whole && part < column.parts.size());
  return column.parts[part];
}

void ColWriter::Close(ColumnEntry& entry) {
  SDB_ASSERT(entry.writer);
  entry.writer->Finish();
  entry.meta = entry.writer->TakeMeta();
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
  if (column.whole) {
    auto& entry = column.parts.front();
    SDB_ASSERT(!entry.writer);
    return std::move(entry.meta);
  }
  ColumnMeta meta;
  for (auto& part : column.parts) {
    SDB_ASSERT(!part.writer &&
               part.meta.type.id() != duckdb::LogicalTypeId::INVALID);
    AppendPart(meta, part.meta);
  }
  return meta;
}

void ColWriter::Rollback() noexcept {
  _reader.reset();
  _write_ctx.reset();
  _file.reset();
}

void ColWriter::Reorder(uint64_t rows, std::span<const uint32_t> new2old) {
  SDB_ASSERT(new2old.empty() || new2old.size() == rows);
  for (auto& column : _columns) {
    auto& writer = *column->parts.front().writer;
    writer.PadNullsTo(rows);
    writer.Reorder(new2old);
  }
}

std::vector<irs::StagedColumn> ColWriter::Snapshot(uint64_t rows) const {
  std::vector<irs::StagedColumn> columns;
  columns.reserve(_columns.size());
  for (const auto& column : _columns) {
    const auto& entry = column->parts.front();
    SDB_ASSERT(column->whole && entry.writer);
    const auto& writer = *entry.writer;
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
    for (const auto& part : column->parts) {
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

uint64_t ColWriter::RowGroupRows(uint64_t row,
                                 uint64_t uniform) const noexcept {
  const auto next = absl::c_upper_bound(_row_group_starts, row);
  return next == _row_group_starts.end() ? uniform - row % uniform
                                         : *next - row;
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
  ColFooter footer;
  if (_columns.empty() && !_file) {
    _reader =
      std::make_shared<const SegmentColumns>(*_db, nullptr, ColFooter{});
    _committed = true;
    return true;
  }
  EnsureOut();
  for (auto& column : _columns) {
    auto& entry = column->parts.front();
    if (!column->whole || !entry.writer) {
      continue;
    }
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
  for (auto& column : _columns) {
    footer.columns.push_back(Assemble(*column));
  }
  auto finished = _file->Finish([&](duckdb::BinarySerializer& out) {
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
  auto file = format_utils::CloseOutput(*finished.out, _tracker, kColFile,
                                        finished.footer);
  _file.reset();
  auto reader =
    std::make_shared<SegmentColumns>(*_db, std::move(file), std::move(footer));
  reader->SetDecodedBytes(_decoded);
  _reader = std::move(reader);
  _committed = true;
  return true;
}

}  // namespace irs
