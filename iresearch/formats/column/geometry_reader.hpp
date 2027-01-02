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

#pragma once

#include <absl/functional/function_ref.h>

#include <span>
#include <vector>

#include "iresearch/formats/column/row_group_reader.hpp"
#include "iresearch/utils/geo/shredding.hpp"

namespace irs {

class GeometryColumnReader final : public RowGroupColumnReader {
 public:
  GeometryColumnReader(field_id id, duckdb::LogicalType type,
                       std::span<const RowGroupMeta> rgs, uint64_t cache_id);

  Zone ZoneAt(uint64_t row, const Zone& hint) const noexcept final;

  const GeometryColumnReader* ShreddedGeometry() const noexcept final {
    return this;
  }

  std::span<const RowGroupMeta> Metas() const noexcept { return _metas; }

  double CornersPerRow() const noexcept {
    return static_cast<double>(_corners) /
           static_cast<double>(std::max<uint64_t>(_row_count, 1));
  }

  const ColumnReader& Blobs(size_t rg) const noexcept {
    return *_rgs[rg].unshredded;
  }

  duckdb::idx_t GatherFilter(ScanState& s, uint64_t anchor, duckdb::idx_t span,
                             duckdb::SelectionVector& sel,
                             duckdb::idx_t sel_count,
                             duckdb::TableFilterState& filter_state,
                             NullCheckKind null_check,
                             duckdb::Vector& result) const final;

  bool FetchPoint(PointReader& reader, uint64_t row, duckdb::Vector& out,
                  duckdb::idx_t out_offset) const final;

  void FetchPoints(PointReader& reader, std::span<const doc_id_t> docs,
                   duckdb::Vector& out, duckdb::idx_t at) const final;

  duckdb::idx_t PointDensity() const noexcept final;

  bool ValidPoint(PointReader& reader, uint64_t row,
                  duckdb::Vector& scratch) const final;

  void GatherScatter(ScanState& s, uint64_t anchor,
                     const duckdb::SelectionVector& sel, duckdb::idx_t hits,
                     duckdb::Vector& out, duckdb::idx_t at) const final;

  void GatherDense(ScanState& s, uint64_t anchor,
                   const duckdb::SelectionVector& sel, duckdb::idx_t hits,
                   duckdb::idx_t span, duckdb::Vector& out) const final;

 private:
  struct Shapes {
    duckdb::GeometryLayout layout;
    bool nan_points = false;
  };

  using ScanPart = absl::FunctionRef<void(const ColumnReader&, ScanState&,
                                          duckdb::Vector&, duckdb::idx_t)>;
  using ReadPart = absl::FunctionRef<void(const ColumnReader&, duckdb::Vector&,
                                          duckdb::idx_t)>;
  using EmptyVector = absl::FunctionRef<duckdb::Vector&(
    const ColumnReader&, const duckdb::LogicalType&)>;

  duckdb::GeometryAxes AxesToRead(size_t rg,
                                  const ScanColumn& column) const noexcept;

  uint32_t UnreadAxes(size_t rg, duckdb::GeometryAxes axes) const noexcept;

  bool AppendShapes(size_t rg, duckdb::GeometryAxes axes, duckdb::idx_t rows,
                    duckdb::Vector& out, duckdb::idx_t at, ReadPart read) const;

  void AddRows(size_t rg, duckdb::GeometryAxes axes, duckdb::idx_t rows,
               duckdb::Vector& out, duckdb::idx_t at, bool as_numbers,
               EmptyVector empty, ReadPart read) const;

  void ScanRows(ScanState& s, size_t rg, duckdb::idx_t first,
                duckdb::idx_t span, duckdb::idx_t rows, duckdb::Vector& out,
                duckdb::idx_t at, bool whole, ScanPart scan) const;

  void ScanRun(ScanState& s, size_t rg, duckdb::idx_t local_start,
               duckdb::idx_t run, duckdb::Vector& result, duckdb::idx_t out_off,
               bool in_place) const final;

  void FetchShapes(PointReader& reader, const BlockWindow& rg,
                   std::span<const doc_id_t> docs, duckdb::Vector& out,
                   duckdb::idx_t at, bool as_numbers) const;

  void MoveCursor(ScanState& s, size_t rg) const;

  void StartRowGroup(const ScanState& s, size_t rg,
                     RowGroupScan& scan) const final;

  std::span<const RowGroupMeta> _metas;
  std::vector<Shapes> _shapes;
  std::vector<uint64_t> _zone_offsets;
  std::vector<const duckdb::BaseStatistics*> _zone_stats;
  uint64_t _corners = 0;
};

}  // namespace irs
