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

#include <span>
#include <vector>

#include "iresearch/formats/column/row_group_column_reader.hpp"

namespace irs {

class GeometryColumnReader final : public RowGroupColumnReader {
 public:
  GeometryColumnReader(field_id id, duckdb::LogicalType type,
                       std::span<const GeometryRgMeta> rgs, uint64_t cache_id);

  Zone ZoneAt(uint64_t row, BlockWindow hint) const noexcept final;

  bool FetchPoint(PointReader& reader, uint64_t row, duckdb::Vector& out,
                  duckdb::idx_t out_offset) const final;

  bool ValidPoint(PointReader& reader, uint64_t row,
                  duckdb::Vector& scratch) const final;

 private:
  struct Layout {
    duckdb::GeometryType geometry = duckdb::GeometryType::INVALID;
    duckdb::VertexType vertex = duckdb::VertexType::XY;
    const duckdb::BaseStatistics* statistics = nullptr;
  };

  void ScanRun(ScanState& s, size_t rg, duckdb::idx_t local_start,
               duckdb::idx_t run, duckdb::Vector& result, duckdb::idx_t out_off,
               bool in_place) const final;

  std::vector<Layout> _layouts;
};

}  // namespace irs
