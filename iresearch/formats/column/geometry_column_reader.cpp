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
#include <memory>
#include <utility>

#include "iresearch/formats/column/internal/column_reader_scan.hpp"
#include "iresearch/formats/column/internal/gather_arms.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/reserve.hpp"

namespace irs {

GeometryColumnReader::GeometryColumnReader(field_id id,
                                           duckdb::LogicalType type,
                                           std::span<const RowGroupMeta> rgs,
                                           uint64_t cache_id)
  : RowGroupColumnReader{id, std::move(type), nullptr, rgs.size()},
    _metas{rgs} {
  _frame_point_reads = true;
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

void GeometryColumnReader::ReadRows(ScanState& s, size_t rg,
                                    duckdb::idx_t first, duckdb::idx_t span,
                                    duckdb::idx_t rows, duckdb::Vector& out,
                                    duckdb::idx_t at, ReadPart read) const {
  SeekRowGroup(s, rg, first);
  const auto& parts = _rgs[rg];
  auto& rs = RowGroups(s).rgs[rg];
  if (parts.unshredded) {
    read(*parts.unshredded, *rs.unshredded, out, at);
    rs.local_pos = parts.unshredded->GatherCursor(*rs.unshredded);
    return;
  }
  auto& numbers = ResetScratch(rs.intermediate, parts.shredded->Type(), span);
  read(*parts.shredded, *rs.shredded, numbers, 0);
  rs.local_pos = parts.shredded->GatherCursor(*rs.shredded);
  duckdb::FlatVector::SetSize(numbers, rows);
  const auto shape = _metas[rg].shape;
  duckdb::Geometry::FromVectorizedFormat(numbers, out, rows, shape.type,
                                         shape.vertex, at);
}

void GeometryColumnReader::ScanRun(ScanState& s, size_t rg,
                                   duckdb::idx_t local_start, duckdb::idx_t run,
                                   duckdb::Vector& result,
                                   duckdb::idx_t out_off, bool in_place) const {
  ReadRows(s, rg, local_start, run, run, result, out_off,
           [&](const ColumnReader& part, ScanState& state, duckdb::Vector& out,
               duckdb::idx_t at) {
             if (in_place || &out != &result) {
               part.Scan(state, out, run);
             } else {
               part.ScanCount(state, out, run, at);
             }
           });
}

duckdb::idx_t GeometryColumnReader::GatherFilter(
  ScanState& s, uint64_t anchor, duckdb::idx_t span,
  duckdb::SelectionVector& sel, duckdb::idx_t sel_count,
  const duckdb::TableFilter& filter, duckdb::TableFilterState& filter_state,
  NullCheckKind null_check, duckdb::Vector& result) const {
  const auto cur = GatherCursor(s);
  SDB_ASSERT(anchor >= cur);
  const auto rg = RowGroupSpan(anchor);
  const auto& parts = _rgs[rg.block];
  if (anchor + span > rg.end ||
      (parts.shredded && null_check == NullCheckKind::None)) {
    Skip(s, anchor - cur);
    Scan(s, result, span);
    return codecs::FilterRows(sel, result, filter_state, span, sel_count);
  }
  const auto local = anchor - rg.begin;
  auto& rgs = RowGroups(s);
  auto& rs = rgs.rgs[rg.block];
  ReleaseBefore(rgs, anchor);
  rgs.cursor = anchor + span;
  if (parts.unshredded) {
    SeekRowGroup(s, rg.block, local);
    rs.local_pos = local + span;
    return parts.unshredded->GatherFilter(*rs.unshredded, local, span, sel,
                                          sel_count, filter, filter_state,
                                          null_check, result);
  }
  const auto& mask = column_internal::ResetAllValid(result, span);
  if (const auto* validity = parts.shredded->Validity()) {
    if (!rs.nulls) {
      rs.nulls = std::make_unique<ScanState>(validity->InitScan(s.ctx));
    }
    ResetOutput(*validity, *rs.nulls);
    validity->Skip(*rs.nulls, local - validity->GatherCursor(*rs.nulls));
    validity->ScanCount(*rs.nulls, result, span, 0);
  }
  return column_internal::FilterNulls(mask, null_check, span, sel, sel_count);
}

bool GeometryColumnReader::FetchPoint(PointReader& reader, uint64_t row,
                                      duckdb::Vector& out,
                                      duckdb::idx_t out_offset) const {
  auto& valid = duckdb::FlatVector::ValidityMutable(out);
  if (row >= _row_count) {
    valid.SetInvalid(out_offset);
    return false;
  }
  auto& cursor = reader.ScanCursor();
  if (!cursor.scan || row < cursor.row) {
    cursor.scan = std::make_unique<ScanState>(InitScan(reader.Context()));
    cursor.row = 0;
  }
  Skip(*cursor.scan, row - cursor.row);
  if (out_offset == 0) {
    NewOutputVector(*cursor.scan);
  }
  valid.SetValid(out_offset);
  ScanCount(*cursor.scan, out, 1, out_offset);
  cursor.row = row + 1;
  return valid.RowIsValid(out_offset);
}

bool GeometryColumnReader::ValidPoint(PointReader& reader, uint64_t row,
                                      duckdb::Vector& scratch) const {
  return FetchPoint(reader, row, scratch, 0);
}

void GeometryColumnReader::GatherScatter(ScanState& s, uint64_t anchor,
                                         const duckdb::SelectionVector& sel,
                                         duckdb::idx_t hits,
                                         duckdb::Vector& out,
                                         duckdb::idx_t at) const {
  if (at == 0) {
    NewOutputVector(s);
  }
  const auto rg = RowGroupSpan(anchor);
  if (anchor + sel.get_index(hits - 1) >= rg.end) {
    column_internal::ScatterRuns(*this, s, anchor, sel, 0, hits, out, at);
    return;
  }
  const auto first = anchor - rg.begin;
  ReadRows(s, rg.block, first, hits, hits, out, at,
           [&](const ColumnReader& part, ScanState& state,
               duckdb::Vector& values, duckdb::idx_t offset) {
             part.GatherScatter(state, first, sel, hits, values, offset);
           });
  auto& rgs = RowGroups(s);
  rgs.cursor = rg.begin + rgs.rgs[rg.block].local_pos;
}

void GeometryColumnReader::GatherDense(ScanState& s, uint64_t anchor,
                                       const duckdb::SelectionVector& sel,
                                       duckdb::idx_t hits, duckdb::idx_t span,
                                       duckdb::Vector& out) const {
  NewOutputVector(s);
  const auto rg = RowGroupSpan(anchor);
  if (anchor + span > rg.end) {
    column_internal::DenseRuns(*this, s, anchor, sel, hits, span, out);
    return;
  }
  const auto first = anchor - rg.begin;
  ReadRows(s, rg.block, first, span, hits, out, 0,
           [&](const ColumnReader& part, ScanState& state,
               duckdb::Vector& values, duckdb::idx_t) {
             part.GatherDense(state, first, sel, hits, span, values);
           });
  auto& rgs = RowGroups(s);
  rgs.cursor = rg.begin + rgs.rgs[rg.block].local_pos;
}

}  // namespace irs
