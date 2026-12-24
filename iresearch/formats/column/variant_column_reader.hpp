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

#include "iresearch/formats/column/internal/gather_arms.hpp"
#include "iresearch/formats/column/row_group_column_reader.hpp"

namespace irs {

class VariantColumnReader final : public RowGroupColumnReader {
 public:
  VariantColumnReader(field_id id, duckdb::LogicalType type,
                      std::unique_ptr<ColumnReader> validity,
                      std::span<const RowGroupMeta> rgs, uint64_t cache_id);

  bool CachedUniformShreddedLeaf(ScanState& s,
                                 std::span<const std::string_view> path,
                                 duckdb::LogicalType& leaf_type) const final {
    auto& vs = RowGroups(s);
    if (vs.leaf_resolved < 0) {
      vs.leaf_resolved =
        ResolveUniformShreddedLeaf(path, vs.leaf_type, vs.rg_leaf) ? 1 : 0;
    }
    leaf_type = vs.leaf_type;
    return vs.leaf_resolved == 1;
  }

  uint64_t RowGroupEnd(uint64_t row) const noexcept final {
    return RowGroupSpan(row).end;
  }

  bool RgLeafOk(ScanState& s, size_t rg) const {
    return RowGroups(s).rg_leaf[rg];
  }

  std::pair<const ColumnReader*, ScanState*> ShreddedLeafScan(
    ScanState& s, size_t rg, std::span<const std::string_view> path) const;

  void ReleaseLeavesBefore(ScanState& s, uint64_t row) const;

  IRS_COLUMN_READER_GATHER_SCATTER
  IRS_COLUMN_READER_GATHER_DENSE

 private:
  void ScanRun(ScanState& s, size_t rg, duckdb::idx_t local_start,
               duckdb::idx_t run, duckdb::Vector& result, duckdb::idx_t out_off,
               bool in_place) const final;
  bool ResolveUniformShreddedLeaf(std::span<const std::string_view> path,
                                  duckdb::LogicalType& leaf_type,
                                  std::vector<bool>& rg_leaf) const;
  static const ColumnReader* FindShreddedLeaf(
    const ColumnReader& node, std::span<const std::string_view> path);
  std::vector<duckdb::LogicalType> _intermediate_types;
};

}  // namespace irs
