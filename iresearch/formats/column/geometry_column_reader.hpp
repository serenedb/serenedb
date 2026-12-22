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
                       std::span<const RowGroupMeta> rgs, uint64_t cache_id);

  Zone ZoneAt(uint64_t row, const Zone& hint) const noexcept final;

  const GeometryColumnReader* ShreddedGeometry() const noexcept final {
    return this;
  }

  std::span<const RowGroupMeta> Metas() const noexcept { return _metas; }

  const ColumnReader& Blobs(size_t rg) const noexcept {
    return *_rgs[rg].unshredded;
  }

  const RowGroupMeta* NumbersOf(uint64_t row, uint64_t count) const noexcept {
    const auto rg = RowGroupSpan(row);
    const auto& meta = _metas[rg.block];
    return meta.shredded && row + count <= rg.end ? &meta : nullptr;
  }

  void ScanNumbers(ScanState& s, duckdb::Vector& result,
                   duckdb::idx_t count) const;

 private:
  void ScanRun(ScanState& s, size_t rg, duckdb::idx_t local_start,
               duckdb::idx_t run, duckdb::Vector& result, duckdb::idx_t out_off,
               bool in_place) const final;

  std::span<const RowGroupMeta> _metas;
  std::vector<uint64_t> _zone_offsets;
  std::vector<const duckdb::BaseStatistics*> _zone_stats;
};

}  // namespace irs
