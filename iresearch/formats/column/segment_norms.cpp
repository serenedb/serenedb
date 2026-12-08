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

#include <absl/algorithm/container.h>

#include "iresearch/formats/norm_reader_impl.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {
namespace {

bool InRange(uint64_t offset, uint64_t size, uint64_t end) noexcept {
  return size <= end && offset <= end - size;
}

template<typename... Parts>
[[noreturn]] void ThrowCorrupted(const Parts&... parts) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED), ERR_MSG(parts...));
}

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
        r.stats.min <= r.stats.max &&
        (r.bits == 0 || r.bits == 8 || r.bits == 16 || r.bits == 32)))
    [[unlikely]] {
    ThrowCorrupted(".nrm reader: norm region on field id ", id, " is corrupt");
  }
  if (r.bits == 0) {
    r.value = d.ReadProperty<uint32_t>(8, "value");
    return r;
  }
  r.file_offset = d.ReadProperty<uint64_t>(9, "file_offset");
  if (!InRange(r.file_offset, NormSlotsSize(r), file_size)) [[unlikely]] {
    ThrowCorrupted(".nrm reader: norm data on field id ", id,
                   " out of range (offset ", r.file_offset, ")");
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
  if (!(r.bits != 32 && r.exceptions <= r.stats.rows &&
        r.overflow <= r.exceptions && r.shift <= kNormMaxShift &&
        (r.exception_bytes == 2 || r.exception_bytes == 4))) [[unlikely]] {
    ThrowCorrupted(".nrm reader: norm exceptions on field id ", id,
                   " are corrupt");
  }
  if (!InRange(r.table_offset, NormTableSize(r), file_size)) [[unlikely]] {
    ThrowCorrupted(".nrm reader: norm exceptions on field id ", id,
                   " out of range (offset ", r.table_offset, ")");
  }
  return r;
}

}  // namespace

NormColumnSpec DeserializeNormColumn(duckdb::BinaryDeserializer& in,
                                     uint64_t file_size,
                                     ArenaAllocator& arena) {
  NormColumnSpec spec{
    .id = static_cast<field_id>(in.ReadProperty<uint64_t>(0, "id")),
  };
  auto& meta = spec.meta;
  ArenaAppender<NormRegionMeta> regions{arena};
  in.ReadList(
    1, "regions", [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
        const auto& r =
          regions.emplace_back(DeserializeNormRegion(obj, spec.id, file_size));
        meta.row_count += r.stats.rows;
      });
    });
  meta.regions = regions.Finish();
  if (meta.regions.empty() || meta.row_count > doc_limits::kMaxDocs)
    [[unlikely]] {
    ThrowCorrupted(".nrm reader: norms of field id ", spec.id, " hold ",
                   meta.row_count, " rows across ", meta.regions.size(),
                   " regions");
  }
  return spec;
}

SegmentNorms::SegmentNorms(TrackedAllocator<> alloc,
                           duckdb::shared_ptr<duckdb::InputFile> file,
                           std::span<const NormColumnSpec> specs)
  : _file{std::move(file)} {
  if (specs.empty()) {
    return;
  }
  _columns = MakeTrackedUnique<Columns>(alloc, alloc.Budget());
  auto& arena = _columns->arena;
  auto& by_id = _columns->by_id;
  by_id.reserve(specs.size());
  for (const auto& spec : specs) {
    const auto stored = spec.meta.regions;
    auto* regions = arena.Allocate<NormRegionMeta>(stored.size());
    absl::c_copy(stored, regions);
    const NormColumnMeta meta{
      .row_count = spec.meta.row_count,
      .regions = {regions, stored.size()},
    };
    if (!by_id.try_emplace(spec.id, alloc, meta).second) [[unlikely]] {
      ThrowCorrupted(".nrm reader: duplicate norms of field id ", spec.id);
    }
  }
}

const NormColumnReader* SegmentNorms::Column(field_id id) const {
  if (!_columns) {
    return nullptr;
  }
  const auto& by_id = _columns->by_id;
  const auto it = by_id.find(id);
  if (it == by_id.end()) {
    return nullptr;
  }
  const auto& column = it->second;
  return &column.reader
            .Get([&] {
              return OpenColumn{column.budget, id, column.meta, _file.get()};
            })
            .reader;
}

TrackedUniquePtr<NormReader> SegmentNorms::Reader(
  field_id id, TrackedAllocator<> alloc) const {
  const auto* column = Column(id);
  return column ? MakePersistedNormReader(*column, alloc)
                : TrackedUniquePtr<NormReader>{};
}

NormReader::ptr SegmentNorms::Reader(PlanMemory& memory, field_id id) const {
  const auto* column = Column(id);
  return column ? MakePersistedNormReader(memory, *column) : nullptr;
}

}  // namespace irs
