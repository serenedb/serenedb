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

#include "iresearch/formats/column/geometry_reader.hpp"

#include <algorithm>
#include <memory>
#include <utility>

#include "iresearch/formats/column/gather.hpp"
#include "iresearch/formats/column/reader_scan.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/string.hpp"

namespace irs {
namespace {

bool FetchValidity(ColumnReader::PointReader& reader, const ColumnReader& part,
                   uint64_t row, duckdb::Vector& out, duckdb::idx_t at) {
  auto& valid = duckdb::FlatVector::ValidityMutable(out);
  valid.SetValid(at);
  if (const auto* validity = part.Validity()) {
    reader.FetchPart(*validity, row, 1, out, at);
  }
  return valid.RowIsValid(at);
}

bool FetchRow(ColumnReader::PointReader& reader, const ColumnReader& part,
              uint64_t row, duckdb::Vector& out, duckdb::idx_t at) {
  if (!FetchValidity(reader, part, row, out, at)) {
    return false;
  }
  part.FetchValues(reader, row, 1, out, at);
  return duckdb::FlatVector::Validity(out).RowIsValid(at);
}

void FetchRows(ColumnReader::PointReader& reader, const ColumnReader& part,
               std::span<const doc_id_t> rows, duckdb::Vector& out) {
  if (const auto* validity = part.Validity()) {
    reader.FetchPart(*validity, rows, out, 0);
  }
  part.FetchScattered(reader, rows, out, 0);
}

bool MayHoldNanPoints(const duckdb::BaseStatistics& stats) {
  using enum duckdb::GeometryType;
  const auto& types = duckdb::GeometryStats::GetTypes(stats);
  const auto& flags = duckdb::GeometryStats::GetFlags(stats);
  return (types.Has(POINT) || types.Has(MULTIPOINT)) &&
         (flags.HasEmptyGeometry() || flags.HasEmptyPart() ||
          !duckdb::GeometryStats::GetExtent(stats).HasXY());
}

uint64_t CornersOf(const RowGroupMeta& rows) {
  uint64_t corners = 0;
  if (rows.shredded) {
    const auto* axis = rows.shredded.get();
    while (!axis->children.empty()) {
      axis = &axis->children.front();
    }
    for (const auto& block : axis->data) {
      corners += block.tuple_count;
    }
  }
  if (rows.unshredded) {
    for (const auto& block : rows.unshredded->data) {
      corners += block.byte_size / (2 * sizeof(double));
    }
  }
  return corners;
}

void OwnString(duckdb::Vector& strings, duckdb::idx_t row) {
  auto& value =
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(strings)[row];
  if (!value.IsInlined()) {
    value = duckdb::StringVector::CopyBlob(strings, value);
  }
}

}  // namespace

GeometryColumnReader::GeometryColumnReader(field_id id,
                                           duckdb::LogicalType type,
                                           std::span<const RowGroupMeta> rgs,
                                           uint64_t cache_id)
  : RowGroupColumnReader{id, std::move(type), nullptr, rgs.size()},
    _metas{rgs} {
  _shredded_types.reserve(rgs.size());
  _nan_points.reserve(rgs.size());
  _zone_offsets.push_back(0);
  auto stats = duckdb::BaseStatistics::CreateEmpty(_type);
  for (const auto& rg : rgs) {
    _corners += CornersOf(rg);
    const auto begin = _row_count;
    RowGroup parts;
    if (rg.unshredded) {
      parts.unshredded = Make(*rg.unshredded, cache_id);
      _frame_point_reads |= parts.unshredded->PointReadsDecodeFrames();
    }
    auto& shredded_type = _shredded_types.emplace_back();
    _nan_points.push_back(true);
    if (!rg.shredded) {
      stats.Merge(parts.unshredded->MergedStatistics());
      parts.unshredded->ForEachZone(0, rg.row_count, [&](const auto& zone) {
        _zone_offsets.push_back(begin + zone.end);
        _zone_stats.push_back(zone.statistics);
      });
      AddRowGroup(std::move(parts), rg.row_count);
      continue;
    }
    parts.shredded = Make(*rg.shredded, cache_id);
    if (!geo::IsShapeType(parts.shredded->Type())) {
      codecs::ThrowCorrupted("geometry", "shapes of unknown type");
    }
    shredded_type = geo::ShreddedType(_type, parts.shredded->Type());
    if (rg.kinds) {
      parts.kinds = Make(*rg.kinds, cache_id);
    } else if (!geo::IsLayoutOf(geo::LayoutOf(parts.shredded->Type()),
                                rg.kind)) {
      codecs::ThrowCorrupted("geometry", "shapes of unknown kind");
    }
    auto end = begin;
    bool nan_points = rg.zones.empty();
    irs::containers::ReserveMore(_zone_offsets, rg.zones.size());
    irs::containers::ReserveMore(_zone_stats, rg.zones.size());
    for (const auto& zone : rg.zones) {
      end += zone.row_count;
      _zone_offsets.push_back(end);
      _zone_stats.push_back(&zone.statistics);
      nan_points |= MayHoldNanPoints(zone.statistics);
      stats.Merge(zone.statistics);
    }
    _nan_points.back() = nan_points;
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

void GeometryColumnReader::StartRowGroup(const ScanState& s, size_t rg,
                                         RowGroupScan& scan) const {
  const auto& shapes = _rgs[rg].shredded;
  if (!shapes || _nan_points[rg]) {
    return;
  }
  const auto layout = geo::LayoutOf(shapes->Type());
  const auto stored = duckdb::GeometryAxes::Of(layout.vertex);
  const auto axes = s.column.Axes() & stored;
  if (axes == stored) {
    return;
  }
  scan.shape_type = geo::ShapeType(layout.lists, axes);
  scan.shredded_type = geo::ShreddedType(_type, scan.shape_type);
  auto* vertices = scan.shredded.get();
  for (uint8_t level = 0; level != layout.lists; ++level) {
    vertices = &vertices->child_states[1];
  }
  uint32_t child = 0;
  for (size_t axis = 0; axis != geo::kAxes; ++axis) {
    if (stored.Has(axis)) {
      vertices->unread_children |= uint32_t{!axes.Has(axis)} << child++;
    }
  }
}

geo::ShreddedRows GeometryColumnReader::Rows(
  size_t rg, duckdb::idx_t rows, const duckdb::Vector& shapes,
  const duckdb::Vector* kinds, const duckdb::Vector* others) const {
  const duckdb::count_t count{rows};
  geo::ShreddedRows out{
    duckdb::Vector::Ref(shapes),
    kinds ? duckdb::Vector::Ref(*kinds)
          : duckdb::Vector{duckdb::Value::UTINYINT(_metas[rg].kind), count},
    others ? duckdb::Vector::Ref(*others)
           : duckdb::Vector{duckdb::Value{_type}, count}};
  if (kinds) {
    geo::Check(out, rows, geo::LayoutOf(_rgs[rg].shredded->Type()));
  }
  return out;
}

void GeometryColumnReader::ReadRows(ScanState& s, size_t rg,
                                    duckdb::idx_t first, duckdb::idx_t span,
                                    duckdb::idx_t rows, duckdb::Vector& out,
                                    duckdb::idx_t at, bool whole,
                                    ReadPart read) const {
  SeekRowGroup(s, rg, first);
  const auto& parts = _rgs[rg];
  auto& rs = RowGroups(s).rgs[rg];
  if (!parts.shredded) {
    read(*parts.unshredded, *rs.unshredded, out, at);
    return;
  }
  const auto values = [&](const std::unique_ptr<ColumnReader>& part,
                          const std::unique_ptr<ScanState>& state,
                          const duckdb::LogicalType& type,
                          std::unique_ptr<VectorScratch>& scratch) {
    auto& vector = ResetScratch(scratch, type, span);
    read(*part, *state, vector, 0);
    duckdb::FlatVector::SetSize(vector, rows);
    return &vector;
  };
  const auto values_of = [&](const std::unique_ptr<ColumnReader>& part,
                             const std::unique_ptr<ScanState>& state,
                             std::unique_ptr<VectorScratch>& scratch) {
    return part ? values(part, state, part->Type(), scratch) : nullptr;
  };
  const bool some_axes = rs.shape_type.id() != duckdb::LogicalTypeId::INVALID;
  auto shredded =
    Rows(rg, rows,
         *values(parts.shredded, rs.shredded,
                 some_axes ? rs.shape_type : parts.shredded->Type(),
                 rs.intermediate),
         values_of(parts.kinds, rs.kinds, rs.kind_rows),
         values_of(parts.unshredded, rs.unshredded, rs.other_rows));
  if (!whole) {
    geo::Unshred(shredded, rows, out, at);
    return;
  }
  auto data = std::move(shredded).Assemble(
    some_axes ? rs.shredded_type : _shredded_types[rg], rows);
  out.Shred(data, rows);
}

void GeometryColumnReader::ScanRun(ScanState& s, size_t rg,
                                   duckdb::idx_t local_start, duckdb::idx_t run,
                                   duckdb::Vector& result,
                                   duckdb::idx_t out_off, bool in_place) const {
  ReadRows(s, rg, local_start, run, run, result, out_off, in_place,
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
  duckdb::TableFilterState& filter_state, NullCheckKind null_check,
  duckdb::Vector& result) const {
  const auto cur = GatherCursor(s);
  SDB_ASSERT(anchor >= cur);
  const auto rg = RowGroupSpan(anchor);
  const auto& parts = _rgs[rg.block];
  const bool needs_shapes =
    parts.shredded && (null_check == NullCheckKind::None || parts.unshredded);
  if (anchor + span > rg.end || needs_shapes) {
    Skip(s, anchor - cur);
    Scan(s, result, span);
    return codecs::FilterRows(sel, result, filter_state, span, sel_count);
  }
  const auto local = anchor - rg.begin;
  auto& rgs = RowGroups(s);
  auto& rs = rgs.rgs[rg.block];
  ReleaseBefore(rgs, anchor);
  rgs.cursor = anchor + span;
  if (!parts.shredded) {
    SeekRowGroup(s, rg.block, local);
    return parts.unshredded->GatherFilter(*rs.unshredded, local, span, sel,
                                          sel_count, filter_state, null_check,
                                          result);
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

void GeometryColumnReader::FetchShapes(PointReader& reader,
                                       const BlockWindow& rg,
                                       std::span<const doc_id_t> docs,
                                       duckdb::Vector& out,
                                       duckdb::idx_t at) const {
  const auto& parts = _rgs[rg.block];
  auto& shapes = reader.Values(*parts.shredded);
  auto* kinds = parts.kinds ? &reader.Values(*parts.kinds) : nullptr;
  auto* others = parts.unshredded ? &reader.Values(*parts.unshredded) : nullptr;
  const auto rows = reader.RowsFrom(rg.begin, docs);
  FetchRows(reader, *parts.shredded, rows, shapes);
  if (kinds) {
    FetchRows(reader, *parts.kinds, rows, *kinds);
  }
  if (others) {
    const auto& is_shape = duckdb::FlatVector::Validity(shapes);
    for (size_t i = 0; i != rows.size(); ++i) {
      if (is_shape.RowIsValid(i)) {
        duckdb::FlatVector::ValidityMutable(*others).SetInvalid(i);
      } else if (FetchRow(reader, *parts.unshredded, rows[i], *others, i)) {
        OwnString(*others, i);
      }
    }
  }
  for (auto* part : {&shapes, kinds, others}) {
    if (part) {
      duckdb::FlatVector::SetSize(*part, docs.size());
    }
  }
  geo::Unshred(Rows(rg.block, docs.size(), shapes, kinds, others), docs.size(),
               out, at);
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
  const auto& parts = _rgs[rg.block];
  if (!parts.shredded) {
    return FetchRow(reader, *parts.unshredded, row - rg.begin, out, out_offset);
  }
  const auto doc = static_cast<doc_id_t>(row);
  FetchShapes(reader, rg, {&doc, 1}, out, out_offset);
  return valid.RowIsValid(out_offset);
}

void GeometryColumnReader::FetchPoints(PointReader& reader,
                                       std::span<const doc_id_t> docs,
                                       duckdb::Vector& out,
                                       duckdb::idx_t at) const {
  while (!docs.empty()) {
    const uint64_t row = static_cast<uint32_t>(docs.front());
    const auto rg = row < _row_count
                      ? RowGroupSpan(row)
                      : BlockWindow{.end = static_cast<duckdb::idx_t>(-1)};
    const auto count = static_cast<size_t>(
      absl::c_find_if(
        docs,
        [&](doc_id_t doc) { return static_cast<uint32_t>(doc) >= rg.end; }) -
      docs.begin());
    const auto rows = docs.first(count);
    if (row >= _row_count || !_rgs[rg.block].shredded) {
      ColumnReader::FetchPoints(reader, rows, out, at);
    } else {
      FetchShapes(reader, rg, rows, out, at);
    }
    docs = docs.subspan(count);
    at += count;
  }
}

duckdb::idx_t GeometryColumnReader::PointDensity() const noexcept {
  constexpr duckdb::idx_t kOfPoints = 24;
  constexpr duckdb::idx_t kOfLists = 16;
  return duckdb::GeometryStats::GetTypes(*_stats).HasOnly(
           duckdb::GeometryType::POINT)
           ? kOfPoints
           : kOfLists;
}

bool GeometryColumnReader::ValidPoint(PointReader& reader, uint64_t row,
                                      duckdb::Vector& scratch) const {
  if (row >= _row_count) {
    return false;
  }
  const auto rg = RowGroupSpan(row);
  const auto& parts = _rgs[rg.block];
  if (parts.shredded &&
      FetchValidity(reader, *parts.shredded, row - rg.begin, scratch, 0)) {
    return true;
  }
  return parts.unshredded &&
         FetchRow(reader, *parts.unshredded, row - rg.begin, scratch, 0);
}

void GeometryColumnReader::MoveCursor(ScanState& s, size_t rg) const {
  auto& rgs = RowGroups(s);
  uint64_t cursor = 0;
  ForEachPart(_rgs[rg], rgs.rgs[rg],
              [&](const ColumnReader& part, const auto& state) {
                cursor = std::max(cursor, part.GatherCursor(*state));
              });
  rgs.cursor = _rg_offsets[rg] + cursor;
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
  ReadRows(s, rg.block, first, hits, hits, out, at, /*whole=*/false,
           [&](const ColumnReader& part, ScanState& state,
               duckdb::Vector& values, duckdb::idx_t offset) {
             part.GatherScatter(state, first, sel, hits, values, offset);
           });
  MoveCursor(s, rg.block);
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
  ReadRows(s, rg.block, first, span, hits, out, 0, /*whole=*/true,
           [&](const ColumnReader& part, ScanState& state,
               duckdb::Vector& values, duckdb::idx_t) {
             part.GatherDense(state, first, sel, hits, span, values);
           });
  MoveCursor(s, rg.block);
}

}  // namespace irs
