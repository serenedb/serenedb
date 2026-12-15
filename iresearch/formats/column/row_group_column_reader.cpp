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

#include "iresearch/formats/column/row_group_column_reader.hpp"

#include <limits>
#include <memory>
#include <utility>

namespace irs {

RowGroupColumnReader::RowGroupColumnReader(
  field_id id, duckdb::LogicalType type, std::unique_ptr<ColumnReader> validity,
  size_t row_groups)
  : ColumnReader{id, std::move(type), {}, std::move(validity), {}} {
  _rgs.reserve(row_groups);
  _rg_offsets.reserve(row_groups + 1);
  _rg_offsets.push_back(0);
}

void RowGroupColumnReader::AddRowGroup(RowGroup rg, uint64_t rows) {
  if (rg.unshredded) {
    _row_group_columns.emplace_back(*rg.unshredded, 1, _row_count);
  }
  if (rg.shredded) {
    _row_group_columns.emplace_back(*rg.shredded, 2, _row_count);
  }
  _rgs.push_back(std::move(rg));
  _row_count += rows;
  _rg_offsets.push_back(_row_count);
}

RowGroupScanState& RowGroupColumnReader::RowGroups(ScanState& s) const {
  if (!s.row_groups) {
    s.row_groups = std::make_unique<RowGroupScanState>();
    s.row_groups->rgs.resize(_rgs.size());
  }
  return *s.row_groups;
}

uint64_t RowGroupColumnReader::CollectBlocks(
  uint64_t first, uint64_t last, std::vector<duckdb::FileRange>& out) const {
  const auto end = ColumnReader::CollectBlocks(first, last, out);
  if (first >= _row_count) {
    return end;
  }
  const auto count = std::min(last, _row_count - 1) - first + 1;
  uint64_t run_end = 0;
  ForEachRun(
    first, count,
    [&](size_t rg, duckdb::idx_t local, duckdb::idx_t run, duckdb::idx_t) {
      auto local_end = std::numeric_limits<uint64_t>::max();
      for (const auto* part :
           {_rgs[rg].unshredded.get(), _rgs[rg].shredded.get()}) {
        if (part) {
          local_end = std::min(
            local_end, part->CollectBlocks(local, local + run - 1, out));
        }
      }
      const auto rg_begin = _rg_offsets[rg];
      const auto rg_end = _rg_offsets[rg + 1];
      run_end = local_end < rg_end - rg_begin ? rg_begin + local_end : rg_end;
    });
  return std::min(end, run_end);
}

void RowGroupColumnReader::NewOutputVector(ScanState& s) const {
  ColumnReader::NewOutputVector(s);
  if (!s.row_groups) {
    return;
  }
  for (size_t i = 0; i < s.row_groups->rgs.size(); ++i) {
    auto& rs = s.row_groups->rgs[i];
    if (_rg_offsets[i + 1] <= s.row_groups->cursor) {
      rs.unshredded.reset();
      rs.shredded.reset();
      rs.intermediate.reset();
      continue;
    }
    if (rs.unshredded) {
      ResetOutput(*_rgs[i].unshredded, *rs.unshredded);
    }
    if (rs.shredded) {
      ResetOutput(*_rgs[i].shredded, *rs.shredded);
    }
  }
}

void RowGroupColumnReader::SeekRowGroup(ScanState& s, size_t rg,
                                        duckdb::idx_t target_local) const {
  const auto& parts = _rgs[rg];
  auto& rs = RowGroups(s).rgs[rg];
  if (!rs.unshredded && !rs.shredded) {
    if (parts.unshredded) {
      rs.unshredded =
        std::make_unique<ScanState>(parts.unshredded->InitScan(s.ctx));
    }
    if (parts.shredded) {
      rs.shredded =
        std::make_unique<ScanState>(parts.shredded->InitScan(s.ctx));
    }
    rs.local_pos = 0;
  }
  if (target_local > rs.local_pos) {
    const auto skip = static_cast<duckdb::idx_t>(target_local - rs.local_pos);
    if (parts.unshredded) {
      parts.unshredded->Skip(*rs.unshredded, skip);
    }
    if (parts.shredded) {
      parts.shredded->Skip(*rs.shredded, skip);
    }
    rs.local_pos = target_local;
  }
}

duckdb::idx_t RowGroupColumnReader::Scan(ScanState& s, duckdb::Vector& result,
                                         duckdb::idx_t count) const {
  NewOutputVector(s);
  return ScanRuns(s, result, count, /*result_offset=*/0, /*fresh=*/true);
}

duckdb::idx_t RowGroupColumnReader::ScanCount(
  ScanState& s, duckdb::Vector& result, duckdb::idx_t count,
  duckdb::idx_t result_offset) const {
  return ScanRuns(s, result, count, result_offset, /*fresh=*/false);
}

duckdb::idx_t RowGroupColumnReader::ScanRuns(ScanState& s,
                                             duckdb::Vector& result,
                                             duckdb::idx_t count,
                                             duckdb::idx_t result_offset,
                                             bool fresh) const {
  if (count == 0) {
    return 0;
  }
  auto& rgs = RowGroups(s);
  ForEachRun(rgs.cursor, count,
             [&](size_t rg, duckdb::idx_t local_start, duckdb::idx_t run,
                 duckdb::idx_t done) {
               ScanRun(s, rg, local_start, run, result, result_offset + done,
                       fresh && run == count);
             });
  if (_validity) {
    _validity->ColumnReader::ScanCount(s.child_states[0], result, count,
                                       result_offset);
  }
  rgs.cursor += count;
  return count;
}

duckdb::idx_t RowGroupColumnReader::GatherFilter(
  ScanState& s, uint64_t anchor, duckdb::idx_t span,
  duckdb::SelectionVector& sel, duckdb::idx_t sel_count,
  const duckdb::TableFilter&, duckdb::TableFilterState& filter_state,
  NullCheckKind, duckdb::Vector& result) const {
  const auto cur = GatherCursor(s);
  SDB_ASSERT(anchor >= cur);
  Skip(s, anchor - cur);
  result.Reference(duckdb::Vector{Type(), span});
  Scan(s, result, span);
  return codecs::FilterRows(sel, result, filter_state, span, sel_count);
}

void RowGroupColumnReader::Skip(ScanState& s, duckdb::idx_t count) const {
  if (count == 0) {
    return;
  }
  if (_validity) {
    _validity->ColumnReader::Skip(s.child_states[0], count);
  }
  auto& rgs = RowGroups(s);
  ForEachRun(rgs.cursor, count,
             [&](size_t rg, duckdb::idx_t local_start, duckdb::idx_t run,
                 duckdb::idx_t /*done*/) {
               if (_rg_offsets[rg] + local_start + run != _rg_offsets[rg + 1]) {
                 SeekRowGroup(s, rg, local_start + run);
               }
             });
  rgs.cursor += count;
}

}  // namespace irs
