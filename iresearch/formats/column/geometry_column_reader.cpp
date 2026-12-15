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

#include "iresearch/formats/column/geometry_column_reader.hpp"

#include <iresearch/common/types/geometry.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <memory>
#include <utility>

#include "iresearch/utils/assert.hpp"

namespace irs {

GeometryColumnReader::GeometryColumnReader(field_id id,
                                           duckdb::LogicalType type,
                                           std::span<const GeometryRgMeta> rgs,
                                           uint64_t cache_id)
  : RowGroupColumnReader{id, std::move(type), nullptr, rgs.size()} {
  _layouts.reserve(rgs.size());
  auto stats = duckdb::BaseStatistics::CreateEmpty(_type);
  for (const auto& rg : rgs) {
    auto part = Make(*rg.column, cache_id);
    auto& layout = _layouts.emplace_back();
    RowGroup parts;
    if (rg.storage == duckdb::GeometryStorageType::WKB) {
      stats.Merge(part->MergedStatistics());
      parts.unshredded = std::move(part);
    } else {
      SDB_ASSERT(rg.statistics);
      const auto [geometry, vertex] =
        duckdb::Geometry::GetSpecializedType(rg.storage);
      SDB_ASSERT(part->Type() ==
                 duckdb::Geometry::GetVectorizedType(geometry, vertex));
      layout.geometry = geometry;
      layout.vertex = vertex;
      layout.statistics = rg.statistics.get();
      stats.Merge(*rg.statistics);
      parts.shredded = std::move(part);
    }
    AddRowGroup(std::move(parts), rg.row_count);
  }
  _stats = stats.ToUnique();
}

ColumnReader::Zone GeometryColumnReader::ZoneAt(uint64_t row,
                                                BlockWindow) const noexcept {
  const auto rg = RowGroupSpan(row);
  const auto& parts = _rgs[rg.block];
  if (parts.shredded) {
    return {rg, _layouts[rg.block].statistics};
  }
  auto zone = parts.unshredded->ZoneAt(row - rg.begin, {});
  zone.window.begin += rg.begin;
  zone.window.end += rg.begin;
  return zone;
}

void GeometryColumnReader::ScanRun(ScanState& s, size_t rg,
                                   duckdb::idx_t local_start, duckdb::idx_t run,
                                   duckdb::Vector& result,
                                   duckdb::idx_t out_off, bool in_place) const {
  const auto& parts = _rgs[rg];
  SeekRowGroup(s, rg, local_start);
  auto& rgs = *s.row_groups;
  auto& rs = rgs.rgs[rg];
  if (parts.unshredded) {
    parts.unshredded->ScanCount(*rs.unshredded, result, run, out_off);
  } else {
    const auto& layout = _layouts[rg];
    auto& values = ResetScratch(rs.intermediate, parts.shredded->Type(), run);
    parts.shredded->Scan(*rs.shredded, values, run);
    if (in_place) {
      duckdb::Geometry::FromVectorizedFormat(
        values, result, run, layout.geometry, layout.vertex, out_off);
    } else {
      auto& scratch = ResetScratch(rgs.scratch, result.GetType(), run);
      duckdb::Geometry::FromVectorizedFormat(values, scratch, run,
                                             layout.geometry, layout.vertex, 0);
      duckdb::VectorOperations::Copy(scratch, result, run, 0, out_off);
    }
  }
  rs.local_pos += run;
}

bool GeometryColumnReader::FetchPoint(PointReader& reader, uint64_t row,
                                      duckdb::Vector& out,
                                      duckdb::idx_t out_offset) const {
  auto& valid = duckdb::FlatVector::ValidityMutable(out);
  if (row >= _row_count) {
    valid.SetInvalid(out_offset);
    return false;
  }
  const auto rg = RowGroupSpan(row);
  const auto local = row - rg.begin;
  const auto& parts = _rgs[rg.block];
  if (parts.unshredded) {
    return reader.Part(rg.block, *parts.unshredded)
      .FetchRow(local, out, out_offset);
  }
  auto& part = reader.Part(rg.block, *parts.shredded);
  auto& cursor = part.ScanCursor();
  if (!cursor.scan || local < cursor.row) {
    cursor.scan =
      std::make_unique<ScanState>(parts.shredded->InitScan(part.Context()));
    cursor.row = 0;
  }
  if (local > cursor.row) {
    parts.shredded->Skip(*cursor.scan, local - cursor.row);
  }
  auto& values = ResetScratch(cursor.values, parts.shredded->Type(), 1);
  parts.shredded->Scan(*cursor.scan, values, 1);
  cursor.row = local + 1;
  const auto& layout = _layouts[rg.block];
  auto& rebuilt = ResetScratch(cursor.rebuilt, _type, 1);
  duckdb::Geometry::FromVectorizedFormat(values, rebuilt, 1, layout.geometry,
                                         layout.vertex, 0);
  if (!duckdb::FlatVector::Validity(rebuilt).RowIsValid(0)) {
    valid.SetInvalid(out_offset);
    return false;
  }
  valid.SetValid(out_offset);
  duckdb::FlatVector::GetDataMutable<duckdb::string_t>(out)[out_offset] =
    duckdb::StringVector::AddStringOrBlob(
      out, duckdb::FlatVector::GetData<duckdb::string_t>(rebuilt)[0]);
  return true;
}

bool GeometryColumnReader::ValidPoint(PointReader& reader, uint64_t row,
                                      duckdb::Vector& scratch) const {
  if (row >= _row_count) {
    return false;
  }
  const auto rg = RowGroupSpan(row);
  const auto& parts = _rgs[rg.block];
  return reader
    .Part(rg.block, parts.unshredded ? *parts.unshredded : *parts.shredded)
    .ValidRow(row - rg.begin, scratch);
}

}  // namespace irs
