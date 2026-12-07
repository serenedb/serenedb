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
  if (r.bits == 0) {
    s.WriteProperty(8, "value", r.value);
    return;
  }
  s.WriteProperty(9, "file_offset", r.file_offset);
  s.WritePropertyWithDefault<uint32_t>(10, "exceptions", r.exceptions, 0);
  if (r.exceptions != 0) {
    s.WriteProperty(11, "overflow", r.overflow);
    s.WriteProperty(12, "shift", r.shift);
    s.WriteProperty(13, "exception_bytes", r.exception_bytes);
    s.WriteProperty(14, "table_offset", r.table_offset);
  }
}

}  // namespace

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

SegmentNormsWriter::SegmentNormsWriter(FileTracker& tracker,
                                       TrackedAllocator<> alloc)
  : _arena{alloc.Budget()}, _by_id{alloc}, _regions{alloc} {
  _out.Prepare(tracker);
}

SegmentNormsWriter::~SegmentNormsWriter() {
  DropWriters();
  _writers.Free(_arena.Account());
  for (auto& regions : _regions) {
    regions.Free(_regions.get_allocator());
  }
}

void SegmentNormsWriter::DropWriters() noexcept {
  for (auto* writer : _writers) {
    DeleteTracked(_arena.Account(), writer);
  }
  _writers.clear();
  _by_id.clear();
}

NormColumnWriter& SegmentNormsWriter::Add(field_id id,
                                          uint32_t row_group_size) {
  auto& writer = containers::EmplaceTracked<NormColumnWriter>(
    _writers, _arena.Account(), id, row_group_size,
    [this]() -> duckdb::WriteStream& { return _out.Get(); }, _arena);
  _by_id.emplace(id, &writer);
  return writer;
}

NormColumnWriter& SegmentNormsWriter::Open(field_id id,
                                           uint32_t row_group_size) {
  SDB_ASSERT(row_group_size != 0);
  if (const auto it = _by_id.find(id); it != _by_id.end()) {
    return *it->second;
  }
  return Add(id, row_group_size);
}

NormColumnWriter& SegmentNormsWriter::Stream(field_id id) {
  SDB_ASSERT(!_by_id.contains(id));
  return Add(id, 0);
}

WrittenNorms SegmentNormsWriter::Commit(uint64_t rows) {
  size_t count = 0;
  for (auto* writer : _writers) {
    if (writer->RowCount() < rows) {
      writer->PadTo(rows);
    }
    writer->Finalize();
    SDB_ASSERT(writer->Meta().row_count == rows);
    count += !writer->Meta().regions.empty();
  }
  const std::span<NormColumnSpec> specs{
    count == 0 ? nullptr : _arena.Allocate<NormColumnSpec>(count), count};
  _regions.reserve(_regions.size() + count);
  auto spec = specs.begin();
  for (auto* writer : _writers) {
    if (const auto meta = writer->Meta(); !meta.regions.empty()) {
      *spec++ = {.id = writer->Id(), .meta = meta};
      _regions.emplace_back(writer->TakeRegions());
    }
  }
  DropWriters();
  if (specs.empty()) {
    return {};
  }
  return {.file = _out.Opened() ? _out.Close() : nullptr, .specs = specs};
}

}  // namespace irs
