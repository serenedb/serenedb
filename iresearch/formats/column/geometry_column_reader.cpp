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
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/reserve.hpp"

namespace irs {

GeometryColumnReader::GeometryColumnReader(field_id id,
                                           duckdb::LogicalType type,
                                           std::span<const RowGroupMeta> rgs,
                                           uint64_t cache_id)
  : RowGroupColumnReader{id, std::move(type), nullptr, rgs.size()},
    _metas{rgs} {
  _zone_offsets.push_back(0);
  auto stats = duckdb::BaseStatistics::CreateEmpty(_type);
  for (const auto& rg : rgs) {
    const auto begin = _row_count;
    RowGroup parts;
    if (rg.unshredded) {
      parts.unshredded = Make(*rg.unshredded, cache_id);
      const auto& part = *parts.unshredded;
      stats.Merge(part.MergedStatistics());
      part.ForEachZone(0, rg.row_count, [&](const auto& zone) {
        _zone_offsets.push_back(begin + zone.end);
        _zone_stats.push_back(zone.statistics);
      });
    } else {
      parts.shredded = Make(*rg.shredded, cache_id);
      SDB_ASSERT(parts.shredded->Type() == duckdb::Geometry::GetVectorizedType(
                                             rg.shape.type, rg.shape.vertex));
      auto end = begin;
      irs::containers::ReserveMore(_zone_offsets, rg.zones.size());
      irs::containers::ReserveMore(_zone_stats, rg.zones.size());
      for (const auto& zone : rg.zones) {
        end += zone.row_count;
        _zone_offsets.push_back(end);
        _zone_stats.push_back(&zone.statistics);
        stats.Merge(zone.statistics);
      }
    }
    AddRowGroup(std::move(parts), rg.row_count);
  }
  _stats = stats.ToUnique();
}

ColumnReader::Zone GeometryColumnReader::ZoneAt(
  uint64_t row, const Zone& hint) const noexcept {
  const auto window =
    LocateWindow(_zone_offsets, row,
                 {.block = hint.index, .begin = hint.begin, .end = hint.end});
  return {
    .index = window.block,
    .begin = window.begin,
    .end = window.end,
    .statistics = _zone_stats[window.block],
  };
}

void GeometryColumnReader::ScanNumbers(ScanState& s, duckdb::Vector& result,
                                       duckdb::idx_t count) const {
  NewOutputVector(s);
  auto& rgs = RowGroups(s);
  const auto rg = RowGroupSpan(rgs.cursor);
  SDB_ASSERT(NumbersOf(rgs.cursor, count));
  SeekRowGroup(s, rg.block, rgs.cursor - rg.begin);
  auto& rs = rgs.rgs[rg.block];
  _rgs[rg.block].shredded->Scan(*rs.shredded, result, count);
  rs.local_pos += count;
  rgs.cursor += count;
}

void GeometryColumnReader::ScanRun(ScanState& s, size_t rg,
                                   duckdb::idx_t local_start, duckdb::idx_t run,
                                   duckdb::Vector& result,
                                   duckdb::idx_t out_off, bool) const {
  const auto& parts = _rgs[rg];
  SeekRowGroup(s, rg, local_start);
  auto& rs = RowGroups(s).rgs[rg];
  if (parts.unshredded) {
    parts.unshredded->ScanCount(*rs.unshredded, result, run, out_off);
  } else {
    const auto shape = _metas[rg].shape;
    auto& values = ResetScratch(rs.intermediate, parts.shredded->Type(), run);
    parts.shredded->Scan(*rs.shredded, values, run);
    duckdb::Geometry::FromVectorizedFormat(values, result, run, shape.type,
                                           shape.vertex, out_off);
  }
  rs.local_pos += run;
}

}  // namespace irs
