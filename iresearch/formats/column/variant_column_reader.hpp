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

#include <absl/algorithm/container.h>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/column/internal/gather_arms.hpp"

namespace irs {

struct VariantRgScan {
  std::unique_ptr<ColumnReader::ScanState> unshredded;
  std::unique_ptr<ColumnReader::ScanState> shredded;
  std::unique_ptr<ColumnReader::VectorScratch> intermediate;
  uint64_t local_pos = 0;
  std::unique_ptr<ColumnReader::ScanState> leaf;
  const ColumnReader* leaf_reader = nullptr;
};

struct VariantScanState {
  std::vector<VariantRgScan> rgs;
  uint64_t cursor = 0;
  std::unique_ptr<ColumnReader::VectorScratch> scratch;
  int8_t leaf_resolved = -1;
  duckdb::LogicalType leaf_type;
  std::vector<bool> rg_leaf;
};

class VariantColumnReader final : public ColumnReader {
 public:
  VariantColumnReader(field_id id, duckdb::LogicalType type,
                      std::unique_ptr<ColumnReader> validity,
                      std::vector<VariantRgMeta>&& rgs, uint64_t file_id);

  uint64_t GatherCursor(const ScanState& s) const noexcept final {
    return s.variant ? s.variant->cursor : 0;
  }

  duckdb::idx_t Scan(ScanState& s, duckdb::Vector& result,
                     duckdb::idx_t count) const final;

  duckdb::idx_t ScanCount(ScanState& s, duckdb::Vector& result,
                          duckdb::idx_t count,
                          duckdb::idx_t result_offset) const final;

  void Skip(ScanState& s, duckdb::idx_t count) const final;

  IRS_COLUMN_READER_GATHER_SCATTER
  IRS_COLUMN_READER_GATHER_DENSE

  bool CachedUniformShreddedLeaf(ScanState& s,
                                 std::span<const std::string_view> path,
                                 duckdb::LogicalType& leaf_type) const final {
    auto& vs = VariantState(s);
    if (vs.leaf_resolved < 0) {
      vs.leaf_resolved =
        ResolveUniformShreddedLeaf(path, vs.leaf_type, vs.rg_leaf) ? 1 : 0;
    }
    leaf_type = vs.leaf_type;
    return vs.leaf_resolved == 1;
  }

  bool RgLeafOk(ScanState& s, size_t rg) const {
    return VariantState(s).rg_leaf[rg];
  }

  std::pair<const ColumnReader*, ScanState*> ShreddedLeafScan(
    ScanState& s, size_t rg, std::span<const std::string_view> path) const;

  void ReleaseLeavesBefore(ScanState& s, uint64_t row) const;

  uint64_t RowGroupEnd(uint64_t row) const noexcept final {
    return VariantRgSpan(row).end;
  }

  void CollectBlocks(uint64_t first, uint64_t last,
                     std::vector<duckdb::FileRange>& out) const final;

  template<typename Visit>
  void VisitRowGroups(Visit&& visit) const {
    for (size_t rg = 0; rg != _variant_rgs.size(); ++rg) {
      visit(_variant_offsets[rg + 1] - _variant_offsets[rg],
            *_variant_rgs[rg].unshredded, _variant_rgs[rg].shredded.get());
    }
  }

  BlockWindow VariantRgSpan(uint64_t row) const {
    const auto it = absl::c_upper_bound(_variant_offsets, row);
    const auto rg = static_cast<size_t>(it - _variant_offsets.begin()) - 1;
    return {rg, _variant_offsets[rg], _variant_offsets[rg + 1]};
  }

  template<typename Fn>
  void ForEachVariantRun(uint64_t start_row, duckdb::idx_t count,
                         Fn&& fn) const {
    for (duckdb::idx_t done = 0; done < count;) {
      const uint64_t row = start_row + done;
      const auto rg = VariantRgSpan(row);
      const auto run = std::min<duckdb::idx_t>(count - done, rg.end - row);
      fn(rg.block, static_cast<duckdb::idx_t>(row - rg.begin), run, done);
      done += run;
    }
  }

  void NewOutputVector(ScanState& s) const final;

 private:
  struct VariantRg {
    std::unique_ptr<ColumnReader> unshredded;
    std::unique_ptr<ColumnReader> shredded;
    duckdb::LogicalType intermediate_type;
  };

  VariantScanState& VariantState(ScanState& s) const {
    if (!s.variant) {
      s.variant = std::make_unique<VariantScanState>();
      s.variant->rgs.resize(_variant_rgs.size());
    }
    return *s.variant;
  }

  bool ResolveUniformShreddedLeaf(std::span<const std::string_view> path,
                                  duckdb::LogicalType& leaf_type,
                                  std::vector<bool>& rg_leaf) const;
  void SeekVariantRg(ScanState& s, size_t rg, duckdb::idx_t target_local) const;
  void ReconstructVariantRun(ScanState& s, size_t rg, duckdb::idx_t local_start,
                             duckdb::idx_t run, duckdb::Vector& result,
                             duckdb::idx_t out_off, bool in_place) const;
  duckdb::idx_t ScanRuns(ScanState& s, duckdb::Vector& result,
                         duckdb::idx_t count, duckdb::idx_t result_offset,
                         bool fresh) const;
  static const ColumnReader* FindShreddedLeaf(
    const ColumnReader& node, std::span<const std::string_view> path);
  std::vector<VariantRg> _variant_rgs;
  std::vector<uint64_t> _variant_offsets;
};

}  // namespace irs
