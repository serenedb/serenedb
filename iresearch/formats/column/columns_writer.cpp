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

#include "iresearch/formats/column/columns_writer.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <limits>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/formats/segment_file.hpp"
#include "iresearch/io/files/path.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace irs {
namespace {

void AppendPart(ColumnMeta& meta, ColumnMeta& part) {
  SDB_ASSERT(!part.distinct);
  if (meta.type.id() == duckdb::LogicalTypeId::INVALID) {
    meta.id = part.id;
    meta.type = std::move(part.type);
    meta.compression = part.compression;
  }
  if (meta.children.empty()) {
    meta.children.resize(part.children.size());
  }
  SDB_ASSERT(meta.children.size() == part.children.size());
  meta.data.append_range(std::views::as_rvalue(part.data));
  meta.validity.append_range(std::views::as_rvalue(part.validity));
  meta.variant_rgs.append_range(std::views::as_rvalue(part.variant_rgs));
  for (size_t i = 0; i != part.children.size(); ++i) {
    AppendPart(meta.children[i], part.children[i]);
  }
}

}  // namespace

ColWriter::ColWriter(FileTracker& tracker, PartOrder order)
  : _tracker{tracker},
    _remote{duckdb::Path::IsRemote(tracker.Root())},
    _file{
      [&tracker] { return format_utils::PrepareOutput(tracker, kColFile); }},
    _write_ctx{irs::Runtime::Get().Buffers(), _file},
    _parts{_write_ctx, order} {}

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

ColumnWriter& ColWriter::Open(
  field_id id, duckdb::LogicalType type,
  absl::FunctionRef<ColumnWriterOptions()> declared) {
  const auto make_options = [&] {
    const auto options = declared();
    SDB_ASSERT(options.row_group_size != 0);
    return ForStorage(options);
  };
  if (const auto it = _by_id.find(id); it != _by_id.end()) {
    auto& column = _columns[it->second];
    SDB_ASSERT(column.size() == 1 && column.front().writer);
    auto& existing = *column.front().writer;
    SDB_ASSERT(existing.Type() == type && existing.Options() == make_options());
    return existing;
  }
  auto writer = std::make_unique<ColumnWriter>(*this, id, std::move(type),
                                               make_options(), _deferred, 0);
  AddColumn(id, 1);
  auto& added = _columns.back().front().writer;
  added = std::move(writer);
  return *added;
}

ColumnWriterOptions ColWriter::ForStorage(
  ColumnWriterOptions options) const noexcept {
  options.compression = options.compression.For(_remote);
  return options;
}

ColumnWriter& ColWriter::OpenColumn(field_id id, duckdb::LogicalType type,
                                    ColumnWriterOptions options) {
  return Open(id, std::move(type), [&] { return options; });
}

ColumnWriter& ColWriter::OpenColumn(field_id id, duckdb::LogicalType type) {
  return Open(id, std::move(type), [&] {
    ColumnWriterOptions options;
    if (_field_options) {
      const auto opts = _field_options->GetColumnOptions(id);
      options = {
        .skip_validity = opts.skip_validity,
        .row_group_size = _field_options->row_group_size,
        .compression = opts.compression,
        .distinct = opts.distinct,
      };
    }
    return options;
  });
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
  entry.column = entry.writer->Take();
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
  writer = std::make_unique<ColumnWriter>(*this, id, std::move(type),
                                          ForStorage(options), false,
                                          first_row);
  return *writer;
}

void ColWriter::PlaceParts() {
  constexpr auto kNowhere = std::numeric_limits<uint64_t>::max();
  _parts.Finish();
  containers::FlatHashMap<std::pair<const duckdb::InputFile*, uint64_t>,
                          uint64_t>
    sources;
  const auto for_each = [&](auto&& f) {
    for (auto& column : _columns) {
      for (auto& entry : column) {
        f(entry.column);
      }
    }
  };
  for_each([&](const WrittenColumn& column) {
    for (const auto& [blocks, block, place] : column.placed) {
      auto& meta = (*blocks)[block];
      meta.codec =
        codecs::GetCodec(place->kind, meta.statistics.GetType().InternalType());
      meta.file_offset = place->offset;
      meta.byte_size = place->size;
      meta.front_size = place->front_size;
      meta.source_offset = place->source_offset;
      meta.source_size = place->source_size;
    }
    for (const auto& source : column.sources) {
      sources.try_emplace(std::pair{source.file, source.from}, kNowhere);
    }
  });
  if (sources.empty()) {
    return;
  }
  for_each([&](const WrittenColumn& column) {
    for (const auto& copied : column.copied) {
      const auto it = sources.find(std::pair{copied.file, copied.from});
      if (it != sources.end()) {
        it->second = copied.to;
      }
    }
  });
  for_each([&](const WrittenColumn& column) {
    for (const auto& source : column.sources) {
      auto& meta = (*source.blocks)[source.block];
      auto& place = sources.at(std::pair{source.file, source.from});
      if (place == kNowhere) {
        ReadContext from{source.file};
        place = CopyBytes(from, source.from, meta.source_size, _file);
      }
      meta.source_offset = place;
    }
  });
}

ColumnMeta ColWriter::Assemble(Column& column) {
  SDB_ASSERT(absl::c_all_of(column, [](const ColumnEntry& part) {
    return !part.writer &&
           part.column.meta->type.id() != duckdb::LogicalTypeId::INVALID;
  }));
  if (column.size() == 1) {
    return std::move(*column.front().column.meta);
  }
  ColumnMeta meta;
  for (auto& part : column) {
    AppendPart(meta, *part.column.meta);
  }
  return meta;
}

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

uint64_t ColWriter::RowGroupRows(uint64_t row,
                                 uint64_t uniform) const noexcept {
  const auto next = absl::c_upper_bound(_row_group_starts, row);
  return next == _row_group_starts.end() ? uniform - row % uniform
                                         : *next - row;
}

void ColWriter::Commit(uint64_t target_row, std::span<const uint32_t> new2old) {
  SDB_ASSERT(!_committed);
  SDB_ASSERT(new2old.empty() || _deferred);
  if (!new2old.empty()) {
    Reorder(target_row, new2old);
  }
  SegmentMeta meta;
  if (_columns.empty()) {
    _reader = std::make_shared<SegmentReader>(nullptr, SegmentMeta{});
    _committed = true;
    return;
  }
  for (auto& column : _columns) {
    auto& entry = column.front();
    if (!entry.writer) {
      continue;
    }
    SDB_ASSERT(column.size() == 1);
    Close(entry);
  }
  PlaceParts();
  auto row_groups =
    _row_group_starts.empty() ? size_t{0} : _row_group_starts.size() - 1;
  SDB_IF_FAILURE("irs::ColWriterOmitsRowGroupStarts") { row_groups = 0; }
  meta.row_group_starts.assign(_row_group_starts.begin(),
                               _row_group_starts.begin() + row_groups);
  meta.columns.reserve(_columns.size());
  for (auto& column : _columns) {
    meta.columns.push_back(Assemble(column));
  }
  const auto out = _file.Finish();
  auto file =
    out ? format_utils::CloseOutput(*out, _tracker, kColFile) : nullptr;
  _reader = std::make_shared<SegmentReader>(std::move(file), std::move(meta));
  _committed = true;
}

}  // namespace irs
