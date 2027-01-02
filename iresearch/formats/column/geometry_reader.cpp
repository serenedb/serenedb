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
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/shredded.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"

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
               std::span<const doc_id_t> rows, duckdb::Vector& out,
               duckdb::idx_t at) {
  if (const auto* validity = part.Validity()) {
    reader.FetchPart(*validity, rows, out, at);
  }
  part.FetchScattered(reader, rows, out, at);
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

void FetchOthers(ColumnReader::PointReader& reader, const ColumnReader& part,
                 std::span<const doc_id_t> rows,
                 const duckdb::ValidityMask& is_shape, duckdb::Vector& out) {
  for (size_t i = 0; i != rows.size(); ++i) {
    if (is_shape.RowIsValid(i)) {
      duckdb::FlatVector::ValidityMutable(out).SetInvalid(i);
    } else if (FetchRow(reader, part, static_cast<uint32_t>(rows[i]), out, i)) {
      auto& blob = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(out)[i];
      if (!blob.IsInlined()) {
        blob = duckdb::StringVector::CopyBlob(out, blob);
      }
    }
  }
}

void ShareNulls(duckdb::Vector& points) {
  if (points.GetVectorType() != duckdb::VectorType::FLAT_VECTOR) {
    return;
  }
  const auto& valid = duckdb::FlatVector::Validity(points);
  if (valid.CannotHaveNull()) {
    return;
  }
  for (auto& axis : duckdb::StructVector::GetEntries(points)) {
    axis.Flatten();
    duckdb::FlatVector::SetValidity(axis, valid);
  }
}

}  // namespace

GeometryColumnReader::GeometryColumnReader(field_id id,
                                           duckdb::LogicalType type,
                                           std::span<const RowGroupMeta> rgs,
                                           uint64_t cache_id)
  : RowGroupColumnReader{id, std::move(type), nullptr, rgs.size()},
    _metas{rgs} {
  _shapes.reserve(rgs.size());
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
    auto& shapes = _shapes.emplace_back();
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
    shapes.layout = geo::LayoutOf(parts.shredded->Type());
    if (rg.kinds) {
      parts.kinds = Make(*rg.kinds, cache_id);
    } else if (!geo::IsLayoutOf(shapes.layout, rg.kind)) {
      codecs::ThrowCorrupted("geometry", "shapes of unknown kind");
    }
    auto end = begin;
    irs::containers::ReserveMore(_zone_offsets, rg.zones.size());
    irs::containers::ReserveMore(_zone_stats, rg.zones.size());
    for (const auto& zone : rg.zones) {
      end += zone.row_count;
      _zone_offsets.push_back(end);
      _zone_stats.push_back(&zone.statistics);
      shapes.nan_points |= MayHoldNanPoints(zone.statistics);
      stats.Merge(zone.statistics);
    }
    if (end != begin + rg.row_count) {
      codecs::ThrowCorrupted("geometry", "zones of another row group");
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

duckdb::GeometryAxes GeometryColumnReader::AxesToRead(
  size_t rg, const ScanColumn& column) const noexcept {
  const auto& shapes = _shapes[rg];
  const auto stored = duckdb::GeometryAxes::Of(shapes.layout.vertex);
  return shapes.nan_points ? stored : column.Axes() & stored;
}

uint32_t GeometryColumnReader::UnreadAxes(
  size_t rg, duckdb::GeometryAxes axes) const noexcept {
  const auto stored = duckdb::GeometryAxes::Of(_shapes[rg].layout.vertex);
  uint32_t unread = 0;
  uint32_t child = 0;
  for (size_t axis = 0; axis != geo::kAxes; ++axis) {
    if (stored.Has(axis)) {
      unread |= uint32_t{!axes.Has(axis)} << child++;
    }
  }
  return unread;
}

void GeometryColumnReader::StartRowGroup(const ScanState& s, size_t rg,
                                         RowGroupScan& scan) const {
  if (!scan.shredded) {
    return;
  }
  scan.axes = AxesToRead(rg, s.column);
  auto* vertices = scan.shredded.get();
  for (uint8_t level = 0; level != _shapes[rg].layout.lists; ++level) {
    vertices = &vertices->child_states[1];
  }
  vertices->unread_children = UnreadAxes(rg, scan.axes);
}

bool GeometryColumnReader::AppendShapes(size_t rg, duckdb::GeometryAxes axes,
                                        duckdb::idx_t rows, duckdb::Vector& out,
                                        duckdb::idx_t at, ReadPart read) const {
  const auto& parts = _rgs[rg];
  const auto layout = _shapes[rg].layout;
  auto data = duckdb::Vector::Ref(duckdb::ShreddedVector::GetData(out));
  if (!parts.shredded || parts.unshredded ||
      data.GetType() != geo::ShreddedType(_type, layout.lists, axes)) {
    return false;
  }
  auto& fields = duckdb::StructVector::GetEntries(data);
  if (fields[0].GetVectorType() != duckdb::VectorType::CONSTANT_VECTOR) {
    return false;
  }
  auto& shredded = duckdb::StructVector::GetEntries(fields[1]);
  auto& kinds = shredded[0];
  auto& shapes = shredded[1];
  if (layout.lists == 0) {
    for (auto& axis : duckdb::StructVector::GetEntries(shapes)) {
      duckdb::FlatVector::ValidityMutable(axis).Reset(STANDARD_VECTOR_SIZE);
    }
  }
  read(*parts.shredded, shapes, at);
  const bool one_kind =
    kinds.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR;
  const auto kind_before =
    one_kind ? *duckdb::ConstantVector::GetData<uint8_t>(kinds) : uint8_t{0};
  if (parts.kinds || !one_kind || kind_before != _metas[rg].kind) {
    if (one_kind) {
      duckdb::Vector each{duckdb::LogicalType::UTINYINT, STANDARD_VECTOR_SIZE};
      std::fill_n(duckdb::FlatVector::GetDataMutable<uint8_t>(each), at,
                  kind_before);
      kinds.Reference(each);
    }
    if (parts.kinds) {
      read(*parts.kinds, kinds, at);
    } else {
      std::fill_n(duckdb::FlatVector::GetDataMutable<uint8_t>(kinds) + at, rows,
                  _metas[rg].kind);
    }
  }
  const auto count = at + rows;
  duckdb::FlatVector::SetSize(data, count);
  if (layout.lists == 0) {
    ShareNulls(shapes);
  }
  if (parts.kinds) {
    geo::Check(geo::ShreddedRows{data}, at, count, layout);
  }
  out.Shred(data, count);
  return true;
}

void GeometryColumnReader::AddRows(size_t rg, duckdb::GeometryAxes axes,
                                   duckdb::idx_t rows, duckdb::Vector& out,
                                   duckdb::idx_t at, bool as_numbers,
                                   EmptyVector empty, ReadPart read) const {
  if (at != 0 && out.GetVectorType() == duckdb::VectorType::SHREDDED_VECTOR) {
    if (AppendShapes(rg, axes, rows, out, at, read)) {
      return;
    }
    out.Flatten();
  }
  const auto& parts = _rgs[rg];
  if (!parts.shredded) {
    read(*parts.unshredded, out, at);
    return;
  }
  const auto layout = _shapes[rg].layout;
  const auto values = [&](const ColumnReader& part,
                          const duckdb::LogicalType& type) {
    auto& vector = empty(part, type);
    read(part, vector, 0);
    duckdb::FlatVector::SetSize(vector, rows);
    return duckdb::Vector::Ref(vector);
  };
  const duckdb::count_t count{rows};
  geo::ShreddedRows shredded{
    values(*parts.shredded, geo::ShapeType(layout.lists, axes)),
    parts.kinds
      ? values(*parts.kinds, parts.kinds->Type())
      : duckdb::Vector{duckdb::Value::UTINYINT(_metas[rg].kind), count},
    parts.unshredded ? values(*parts.unshredded, parts.unshredded->Type())
                     : duckdb::Vector{duckdb::Value{_type}, count}};
  if (layout.lists == 0) {
    ShareNulls(shredded.shapes);
  }
  if (parts.kinds) {
    geo::Check(shredded, 0, rows, layout);
  }
  if (at != 0 || !as_numbers) {
    geo::Unshred(shredded, rows, out, at);
    return;
  }
  auto data = std::move(shredded).Assemble(
    geo::ShreddedType(_type, layout.lists, axes), rows);
  out.Shred(data, rows);
}

void GeometryColumnReader::ScanRows(ScanState& s, size_t rg,
                                    duckdb::idx_t first, duckdb::idx_t span,
                                    duckdb::idx_t rows, duckdb::Vector& out,
                                    duckdb::idx_t at, bool whole,
                                    ScanPart scan) const {
  SeekRowGroup(s, rg, first);
  const auto& parts = _rgs[rg];
  auto& rs = RowGroups(s).rgs[rg];
  AddRows(
    rg, rs.axes, rows, out, at, whole || s.column.TakesShredded(),
    [&](const ColumnReader& part,
        const duckdb::LogicalType& type) -> duckdb::Vector& {
      auto& scratch = &part == parts.shredded.get() ? rs.intermediate
                      : &part == parts.kinds.get()  ? rs.kind_rows
                                                    : rs.other_rows;
      return ResetScratch(scratch, type, span);
    },
    [&](const ColumnReader& part, duckdb::Vector& values,
        duckdb::idx_t offset) {
      const auto& state = &part == parts.shredded.get() ? rs.shredded
                          : &part == parts.kinds.get()  ? rs.kinds
                                                        : rs.unshredded;
      scan(part, *state, values, offset);
    });
}

void GeometryColumnReader::ScanRun(ScanState& s, size_t rg,
                                   duckdb::idx_t local_start, duckdb::idx_t run,
                                   duckdb::Vector& result,
                                   duckdb::idx_t out_off, bool in_place) const {
  const bool grows = !in_place && s.column.TakesShredded();
  ScanRows(s, rg, local_start, run, run, result, out_off, in_place,
           [&](const ColumnReader& part, ScanState& state, duckdb::Vector& out,
               duckdb::idx_t at) {
             if (in_place || (&out != &result && !grows)) {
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
                                       duckdb::Vector& out, duckdb::idx_t at,
                                       bool as_numbers) const {
  const auto& parts = _rgs[rg.block];
  const auto axes = AxesToRead(rg.block, reader.Column());
  reader.SetUnreadChildren(UnreadAxes(rg.block, axes));
  const auto rows = reader.RowsFrom(rg.begin, docs);
  const duckdb::Vector* shapes = nullptr;
  AddRows(
    rg.block, axes, rows.size(), out, at, as_numbers,
    [&](const ColumnReader& part,
        const duckdb::LogicalType& type) -> duckdb::Vector& {
      auto& values = reader.Values(part, type);
      if (&part == parts.shredded.get()) {
        shapes = &values;
      }
      return values;
    },
    [&](const ColumnReader& part, duckdb::Vector& values,
        duckdb::idx_t offset) {
      if (&part != parts.unshredded.get()) {
        FetchRows(reader, part, rows, values, offset);
        return;
      }
      FetchOthers(reader, part, rows, duckdb::FlatVector::Validity(*shapes),
                  values);
    });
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
  FetchShapes(reader, rg, {&doc, 1}, out, out_offset, /*as_numbers=*/false);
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
    if (row < _row_count && _rgs[rg.block].shredded) {
      FetchShapes(reader, rg, rows, out, at, reader.Column().TakesShredded());
    } else {
      ColumnReader::FetchPoints(reader, rows, out, at);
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
  ScanRows(s, rg.block, first, hits, hits, out, at, /*whole=*/false,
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
  ScanRows(s, rg.block, first, span, hits, out, 0, /*whole=*/true,
           [&](const ColumnReader& part, ScanState& state,
               duckdb::Vector& values, duckdb::idx_t) {
             part.GatherDense(state, first, sel, hits, span, values);
           });
  MoveCursor(s, rg.block);
}

}  // namespace irs
