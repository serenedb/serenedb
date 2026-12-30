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

#include <algorithm>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/column_extract.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/execution/index_scan/table_filter_iterator.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/filter/state.hpp"
#include "server/planner/filter/table_filter.hpp"
#include "server/storage/different_rows_scanner.hpp"

namespace sdb::connector {

struct MultiColumnCheck {
  const duckdb::ExpressionFilter* filter;
  std::vector<const irs::ColumnReader*> readers;
  std::vector<duckdb::BaseStatistics> stats;
};

class FullScanner {
 public:
  FullScanner(
    const irs::SegmentView& segment,
    std::span<const irs::ColumnstoreProjection> projections,
    std::span<const irs::ColFilterSpec> filters,
    std::span<const MultiColumnCheck> multi, duckdb::ClientContext* context,
    irs::ColFilterStateCache& states, bool share_payloads,
    double read_share = 0,
    std::vector<irs::ColumnReader::CodesPlace>* unread_codes = nullptr,
    const irs::EmptyRows* known = nullptr);

  FullScanner(const FullScanner&) = delete;
  FullScanner& operator=(const FullScanner&) = delete;

  // The exclusive end row this scanner has advanced to (max start_row + count
  // over Filter calls). The column cursors only move forward, so a Filter
  // below this row is invalid -- the caller rebuilds the scanner instead (see
  // ColScanLocalState::StartUnit, where a scan order can hand out units of one
  // segment out of row order).
  uint64_t ScannedEnd() const noexcept { return _scanned_end; }

  double ReadShare() const noexcept { return irs::LargestReadShare(_bound); }

  // Zonemap skip for the bulk loop: no row before the returned end can pass
  // the pushed filters (0 = no skip), so the caller jumps the scan cursor.
  uint64_t DeadUntil(uint64_t row) {
    const auto dead_end = _filters.Empty() ? 0 : _filters.DeadUntil(row);
    return _multi.empty() ? dead_end : std::max(dead_end, MultiDeadUntil(row));
  }

  duckdb::idx_t Filter(uint64_t start_row, duckdb::idx_t count,
                       duckdb::DataChunk& output,
                       const duckdb::SelectionVector* live = nullptr,
                       duckdb::idx_t live_count = 0);

  void Project(uint64_t start_row, duckdb::idx_t count, duckdb::idx_t survivors,
               duckdb::DataChunk& output);
  duckdb::idx_t Scan(uint64_t start_row, duckdb::idx_t count,
                     duckdb::DataChunk& output,
                     const duckdb::SelectionVector* live = nullptr,
                     duckdb::idx_t live_count = 0);

  const duckdb::SelectionVector* Selection() const noexcept {
    return _selection;
  }

  irs::ColumnReader::ScanState* OnlyColumn(uint64_t row) noexcept;
  duckdb::TableFilterState* ValueFilter() const noexcept {
    return _filters.ValueFilter();
  }
  bool FiltersOutput() const noexcept { return _filters_output; }

  void KeepEveryRow(bool keep) noexcept { _keeps_every_row = keep; }
  bool KeepsEveryRow() const noexcept { return _keeps_every_row; }

  bool CanSkipRepeats(uint64_t row) const noexcept {
    return _different && !_different->IsPaused(row);
  }
  std::optional<DifferentRows> ScanDifferent(
    uint64_t start_row, uint64_t end_row, duckdb::idx_t most,
    duckdb::DataChunk& output, absl::FunctionRef<void()> read_ahead);

 private:
  void FillAbsent(duckdb::DataChunk& output) const;
  uint64_t MultiDeadUntil(uint64_t row);

  struct MultiFilter {
    const duckdb::ExpressionFilter* filter;
    std::vector<const irs::ColumnReader*> readers;
    std::vector<irs::BlockWindow> windows;
    std::vector<size_t> loaded;
    std::vector<duckdb::BaseStatistics> stats;
    uint64_t live_begin = 0;
    uint64_t live_end = 0;
  };

  struct Binding {
    const irs::ColumnReader* reader = nullptr;
    duckdb::idx_t output_slot = 0;
    bool is_list_like = false;
    std::unique_ptr<irs::ColumnReader::ScanState> state;
    std::unique_ptr<irs::ExtractBinding> extract;
  };

  std::shared_ptr<irs::ReadContext> _ctx;
  std::vector<Binding> _bound;
  std::vector<duckdb::idx_t> _absent;
  irs::ColFilterChain _filters;
  std::vector<MultiFilter> _multi;
  duckdb::ClientContext* _context;
  std::shared_ptr<duckdb::SelectionData> _sel_data;
  duckdb::SelectionVector _sel;
  const duckdb::SelectionVector* _selection = nullptr;
  uint64_t _scanned_end = 0;
  bool _filters_output = false;
  bool _keeps_every_row = false;
  std::unique_ptr<DifferentRowsScanner> _different;
};

void ScanLiveRows(duckdb::ClientContext& context,
                  const irs::SegmentView& segment, uint64_t begin, uint64_t end,
                  std::span<const irs::ColumnstoreProjection> projections,
                  irs::ColFilterStateCache& filter_states,
                  duckdb::SelectionVector& live, duckdb::DataChunk& chunk,
                  absl::FunctionRef<bool(duckdb::DataChunk&, uint64_t,
                                         std::span<const duckdb::sel_t>)>
                    visit);

}  // namespace sdb::connector
