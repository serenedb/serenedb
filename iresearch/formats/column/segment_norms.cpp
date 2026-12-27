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

#include "iresearch/formats/column/segment_norms.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <utility>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/formats/norm_reader_impl.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {
namespace {

NormRegionMeta DeserializeNormRegion(duckdb::BinaryDeserializer& d, field_id id,
                                     uint64_t file_size) {
  NormRegionMeta r;
  r.stats.rows = d.ReadProperty<uint64_t>(0, "rows");
  r.stats.sum = d.ReadProperty<uint64_t>(1, "sum");
  r.stats.non_zero = d.ReadProperty<uint64_t>(2, "non_zero");
  r.stats.wide8 = d.ReadProperty<uint64_t>(3, "wide8");
  r.stats.wide16 = d.ReadProperty<uint64_t>(4, "wide16");
  r.stats.min = d.ReadProperty<uint32_t>(5, "min");
  r.stats.max = d.ReadProperty<uint32_t>(6, "max");
  r.bits = d.ReadProperty<uint8_t>(7, "bits");
  if (!(r.stats.rows != 0 && r.stats.rows <= doc_limits::kMaxDocs &&
        r.stats.non_zero <= r.stats.rows && r.stats.wide8 <= r.stats.non_zero &&
        r.stats.wide16 <= r.stats.wide8 && r.stats.min <= r.stats.max &&
        (r.bits == 0 || r.bits == 8 || r.bits == 16 || r.bits == 32)))
    [[unlikely]] {
    ThrowCorruptedNorms(
      absl::StrCat("norm region on field id ", id, " is corrupt"));
  }
  r.windows = d.ReadPropertyWithExplicitDefault<uint32_t>(15, "windows", 0);
  if (r.bits == 0) {
    r.value = d.ReadProperty<uint32_t>(8, "value");
    if (r.windows == 0) {
      return r;
    }
  }
  r.file_offset = d.ReadProperty<uint64_t>(9, "file_offset");
  if (r.windows != 0) {
    r.window_offset = d.ReadProperty<uint64_t>(16, "window_offset");
    if (!(r.windows <= r.stats.non_zero &&
          r.windows <= ((r.stats.rows - 1) >> kNormWindowShift) + 1 &&
          r.file_offset <= r.window_offset && r.window_offset <= file_size))
      [[unlikely]] {
      ThrowCorruptedNorms(
        absl::StrCat("norm windows on field id ", id, " are corrupt"));
    }
  }
  if (!format_utils::InRange(r.file_offset, NormDataSize(r), file_size))
    [[unlikely]] {
    ThrowCorruptedNorms(absl::StrCat("norm data on field id ", id,
                                     " out of range (offset ", r.file_offset,
                                     ")"));
  }
  r.exceptions =
    d.ReadPropertyWithExplicitDefault<uint32_t>(10, "exceptions", 0);
  if (r.exceptions == 0) {
    return r;
  }
  r.overflow = d.ReadProperty<uint32_t>(11, "overflow");
  r.shift = d.ReadProperty<uint8_t>(12, "shift");
  r.exception_bytes = d.ReadProperty<uint8_t>(13, "exception_bytes");
  r.table_offset = d.ReadProperty<uint64_t>(14, "table_offset");
  if (!((r.bits == 8 || r.bits == 16) && r.exceptions <= r.stats.rows &&
        r.overflow <= r.exceptions && r.shift <= kNormMaxShift &&
        (r.exception_bytes == 2 || r.exception_bytes == 4))) [[unlikely]] {
    ThrowCorruptedNorms(
      absl::StrCat("norm exceptions on field id ", id, " are corrupt"));
  }
  if (!format_utils::InRange(r.table_offset, NormTableSize(r), file_size))
    [[unlikely]] {
    ThrowCorruptedNorms(absl::StrCat("norm exceptions on field id ", id,
                                     " out of range (offset ", r.table_offset,
                                     ")"));
  }
  return r;
}

NormColumnSpec DeserializeNormColumn(duckdb::BinaryDeserializer& in,
                                     uint64_t file_size) {
  NormColumnSpec spec{
    .id = static_cast<field_id>(in.ReadProperty<uint64_t>(0, "id")),
  };
  auto& meta = spec.meta;
  in.ReadList(1, "regions",
              [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
                list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
                  const auto& r = meta.regions.emplace_back(
                    DeserializeNormRegion(obj, spec.id, file_size));
                  meta.row_count += r.stats.rows;
                });
              });
  if (meta.regions.empty() || meta.row_count > doc_limits::kMaxDocs)
    [[unlikely]] {
    ThrowCorruptedNorms(absl::StrCat("norms of field id ", spec.id, " hold ",
                                     meta.row_count, " rows across ",
                                     meta.regions.size(), " regions"));
  }
  return spec;
}

}  // namespace

SegmentNorms::SegmentNorms(std::shared_ptr<duckdb::InputFile> file,
                           std::span<const NormColumnSpec> specs)
  : _file{std::move(file)} {
  for (const auto& spec : specs) {
    _columns.Append(spec.id).columns.push_back(
      std::make_unique<LazyColumn>(spec.meta));
  }
}

SegmentNorms::SegmentNorms(std::shared_ptr<duckdb::InputFile> file,
                           FieldIds&& ids, StoredGroups&& groups)
  : _file{std::move(file)}, _columns{std::move(ids), std::move(groups)} {}

uint64_t SegmentNorms::ColumnGroup::MemoryBytes() const noexcept {
  uint64_t bytes =
    sizeof(ColumnGroup) +
    columns.size() * (sizeof(std::unique_ptr<LazyColumn>) + sizeof(LazyColumn));
  for (const auto& column : columns) {
    bytes += column->meta.regions.capacity() * sizeof(NormRegionMeta);
  }
  return bytes;
}

SegmentNorms::ColumnGroup SegmentNorms::Load(duckdb::BinaryDeserializer& in,
                                             size_t first) const {
  const auto& ids = _columns.Ids();
  const auto count = std::min(kFieldsPerGroup, ids.size() - first);
  ColumnGroup group;
  auto& columns = group.columns;
  columns.reserve(count);
  auto id = ids.From(first);
  in.ReadList(
    kNormGroupColumns, "columns",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
        auto spec = DeserializeNormColumn(obj, _file ? _file->GetSize() : 0);
        if (columns.size() == count || *id++ != spec.id) {
          ThrowCorruptedNorms(
            absl::StrCat("norms of field id ", spec.id, " are out of order"));
        }
        columns.push_back(std::make_unique<LazyColumn>(std::move(spec.meta)));
      });
    });
  if (columns.size() != count) {
    ThrowCorruptedNorms(absl::StrCat("no norms of field id ", *id));
  }
  return group;
}

const NormColumnReader* SegmentNorms::Column(field_id id) const {
  const auto [group, at] = _columns.Find(
    id, [&](duckdb::BinaryDeserializer& in, duckdb::InputFileReader&,
            size_t first) { return Load(in, first); });
  if (!group) {
    return nullptr;
  }
  const auto& column = *group->columns[at];
  return &column.reader.Get(
    [&] { return NormColumnReader{id, column.meta, _file.get()}; });
}

NormReader::ptr SegmentNorms::Reader(field_id id) const {
  const auto* column = Column(id);
  return column ? MakePersistedNormReader(*column) : NormReader::ptr{};
}

}  // namespace irs
