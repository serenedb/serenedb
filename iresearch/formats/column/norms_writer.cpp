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

#include "iresearch/formats/column/norms_writer.hpp"

#include <absl/algorithm/container.h>

#include <utility>

#include "iresearch/utils/assert.hpp"

namespace irs {
namespace {

void SerializeNormRegion(duckdb::BinarySerializer& s, const NormRegionMeta& r) {
  s.WriteProperty(0, "rows", r.stats.rows);
  s.WriteProperty(1, "sum", r.stats.sum);
  s.WriteProperty(2, "non_zero", r.stats.non_zero);
  s.WriteProperty(3, "wide8", r.stats.wide8);
  s.WriteProperty(4, "wide16", r.stats.wide16);
  s.WriteProperty(5, "min", r.stats.min);
  s.WriteProperty(6, "max", r.stats.max);
  s.WriteProperty(7, "bits", r.bits);
  s.WritePropertyWithDefault<uint32_t>(15, "windows", r.windows, 0);
  if (r.bits == 0) {
    s.WriteProperty(8, "value", r.value);
    if (r.windows == 0) {
      return;
    }
  }
  s.WriteProperty(9, "file_offset", r.file_offset);
  if (r.windows != 0) {
    s.WriteProperty(16, "window_offset", r.window_offset);
  }
  s.WritePropertyWithDefault<uint32_t>(10, "exceptions", r.exceptions, 0);
  if (r.exceptions != 0) {
    s.WriteProperty(11, "overflow", r.overflow);
    s.WriteProperty(12, "shift", r.shift);
    s.WriteProperty(13, "exception_bytes", r.exception_bytes);
    s.WriteProperty(14, "table_offset", r.table_offset);
  }
}

void SerializeNormColumn(duckdb::BinarySerializer& out,
                         const NormColumnSpec& norm) {
  const auto& meta = norm.meta;
  out.WriteProperty(0, "id", static_cast<uint64_t>(norm.id));
  out.WriteList(1, "regions", meta.regions.size(),
                [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
                  list.WriteObject([&](duckdb::BinarySerializer& obj) {
                    SerializeNormRegion(obj, meta.regions[i]);
                  });
                });
}

}  // namespace

FieldGroupsMeta WriteNormColumns(duckdb::MemoryStream& out,
                                 std::span<const NormColumnSpec> specs) {
  FieldIds ids;
  for (const auto& spec : specs) {
    [[maybe_unused]] const bool added = ids.Add(spec.id);
    SDB_ASSERT(added);
  }
  return WriteFieldGroups(
    out, std::move(ids), [&](duckdb::BinarySerializer& group, size_t columns) {
      group.WriteList(
        kNormGroupColumns, "columns", columns,
        [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
          list.WriteObject([&](duckdb::BinarySerializer& obj) {
            SerializeNormColumn(obj, specs[i]);
          });
        });
      specs = specs.subspan(columns);
    });
}

SegmentNormsWriter::SegmentNormsWriter(FileTracker& tracker) {
  _out.Prepare(tracker);
}

NormColumnWriter& SegmentNormsWriter::Add(field_id id,
                                          uint32_t row_group_size) {
  auto& writer = *_writers.emplace_back(std::make_unique<NormColumnWriter>(
    id, _deferred ? 0 : row_group_size,
    [this]() -> duckdb::WriteStream& { return _out.Get(); }));
  _by_id.emplace(id, &writer);
  return writer;
}

NormColumnWriter& SegmentNormsWriter::Open(field_id id,
                                           uint32_t row_group_size) {
  SDB_ASSERT(row_group_size != 0);
  if (const auto it = _by_id.find(id); it != _by_id.end()) {
    return *it->second;
  }
  if (_deferred) {
    SDB_ASSERT(_row_group_size == 0 || _row_group_size == row_group_size);
    _row_group_size = row_group_size;
  }
  return Add(id, row_group_size);
}

NormColumnWriter& SegmentNormsWriter::Stream(field_id id) {
  SDB_ASSERT(!_deferred && !_by_id.contains(id));
  return Add(id, 0);
}

void SegmentNormsWriter::Reorder(uint64_t rows, const DocOrder& order) {
  SDB_ASSERT(_deferred && !_reordered);
  _reordered = true;
  for (auto& writer : _writers) {
    if (!order.Empty()) {
      writer->PadTo(rows);
    }
    writer->Reorder(order.new2old, order.old2doc, _row_group_size);
  }
}

uint64_t SegmentNormsWriter::StagedBytes() const noexcept {
  if (!_deferred || _reordered) {
    return 0;
  }
  uint64_t bytes = 0;
  for (const auto& writer : _writers) {
    bytes += writer->StagedBytes();
  }
  return bytes;
}

WrittenNorms SegmentNormsWriter::Commit(uint64_t rows) {
  if (_deferred && !_reordered) {
    Reorder(rows, {});
  }
  WrittenNorms written;
  written.specs.reserve(_writers.size());
  for (auto& writer : _writers) {
    if (writer->RowCount() < rows) {
      writer->PadTo(rows);
    }
    writer->Finalize();
    SDB_ASSERT(writer->Meta().row_count == rows);
    if (!writer->Meta().regions.empty()) {
      written.specs.push_back({.id = writer->Id(), .meta = writer->TakeMeta()});
    }
  }
  absl::c_sort(written.specs,
               [](const NormColumnSpec& lhs, const NormColumnSpec& rhs) {
                 return lhs.id < rhs.id;
               });
  written.file = _out.Opened() ? _out.Close() : nullptr;
  written.norms = SegmentNorms{written.file, written.specs};
  _writers.clear();
  _by_id.clear();
  return written;
}

}  // namespace irs
