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

#include <vector>

#include "iresearch/formats/column/reader.hpp"

namespace irs {

struct RowGroupScan {
  std::unique_ptr<ColumnReader::ScanState> unshredded;
  std::unique_ptr<ColumnReader::ScanState> shredded;
  std::unique_ptr<ColumnReader::ScanState> kinds;
  std::unique_ptr<ColumnReader::VectorScratch> intermediate;
  std::unique_ptr<ColumnReader::VectorScratch> kind_rows;
  std::unique_ptr<ColumnReader::VectorScratch> other_rows;
  std::unique_ptr<ColumnReader::ScanState> nulls;
  std::unique_ptr<ColumnReader::ScanState> leaf;
  const ColumnReader* leaf_reader = nullptr;
  duckdb::LogicalType shape_type;
  duckdb::LogicalType shredded_type;
};

struct RowGroupScanState {
  std::vector<RowGroupScan> rgs;
  uint64_t cursor = 0;
  size_t released = 0;
  size_t leaves_released = 0;
  std::unique_ptr<ColumnReader::VectorScratch> scratch;
  int8_t leaf_resolved = -1;
  duckdb::LogicalType leaf_type;
  std::vector<bool> rg_leaf;
};

class RowGroupColumnReader : public ColumnReader {
 public:
  uint64_t GatherCursor(const ScanState& s) const noexcept final {
    return s.row_groups ? s.row_groups->cursor : 0;
  }

  duckdb::idx_t Scan(ScanState& s, duckdb::Vector& result,
                     duckdb::idx_t count) const final;

  duckdb::idx_t ScanCount(ScanState& s, duckdb::Vector& result,
                          duckdb::idx_t count,
                          duckdb::idx_t result_offset) const final;

  void Skip(ScanState& s, duckdb::idx_t count) const final;

  uint64_t CollectBlocks(uint64_t first, uint64_t last,
                         std::vector<duckdb::FileRange>& out) const final;

  BlockWindow RowGroupSpan(uint64_t row) const {
    const auto it = absl::c_upper_bound(_rg_offsets, row);
    const auto rg = static_cast<size_t>(it - _rg_offsets.begin()) - 1;
    return {rg, _rg_offsets[rg], _rg_offsets[rg + 1]};
  }

  template<typename Fn>
  void ForEachRun(uint64_t start_row, duckdb::idx_t count, Fn&& fn) const {
    for (duckdb::idx_t done = 0; done < count;) {
      const uint64_t row = start_row + done;
      const auto rg = RowGroupSpan(row);
      const auto run = std::min<duckdb::idx_t>(count - done, rg.end - row);
      fn(rg.block, static_cast<duckdb::idx_t>(row - rg.begin), run, done);
      done += run;
    }
  }

  void NewOutputVector(ScanState& s) const final;

 protected:
  struct RowGroup {
    std::unique_ptr<ColumnReader> unshredded;
    std::unique_ptr<ColumnReader> shredded;
    std::unique_ptr<ColumnReader> kinds;
  };

  template<typename Fn>
  static void ForEachPart(const RowGroup& rg, RowGroupScan& scan, Fn&& fn) {
    const auto visit = [&](const std::unique_ptr<ColumnReader>& part,
                           std::unique_ptr<ScanState>& state) {
      if (part) {
        fn(*part, state);
      }
    };
    visit(rg.unshredded, scan.unshredded);
    visit(rg.shredded, scan.shredded);
    visit(rg.kinds, scan.kinds);
  }

  RowGroupColumnReader(field_id id, duckdb::LogicalType type,
                       std::unique_ptr<ColumnReader> validity,
                       size_t row_groups);

  void AddRowGroup(RowGroup rg, uint64_t rows);

  RowGroupScanState& RowGroups(ScanState& s) const;

  void SeekRowGroup(ScanState& s, size_t rg, duckdb::idx_t target_local) const;

  virtual void StartRowGroup(const ScanState&, size_t, RowGroupScan&) const {}

  void ReleaseBefore(RowGroupScanState& rgs, uint64_t row) const;

  virtual void ScanRun(ScanState& s, size_t rg, duckdb::idx_t local_start,
                       duckdb::idx_t run, duckdb::Vector& result,
                       duckdb::idx_t out_off, bool in_place) const = 0;

  std::vector<RowGroup> _rgs;
  std::vector<uint64_t> _rg_offsets;

 private:
  duckdb::idx_t ScanRuns(ScanState& s, duckdb::Vector& result,
                         duckdb::idx_t count, duckdb::idx_t result_offset,
                         bool fresh) const;
};

}  // namespace irs
