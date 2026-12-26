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
#include <array>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/index/column_extract.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/index/table_filter_iterator.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/table_filter.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iresearch/storage/statistics/base_statistics.hpp>
#include <iresearch/utils/bit_utils.hpp>
#include <iresearch/utils/default_init_allocator.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <vector>

namespace sdb::connector {

struct MultiColumnCheck {
  const duckdb::ExpressionFilter* filter;
  std::vector<const irs::ColumnReader*> readers;
  std::vector<duckdb::BaseStatistics> stats;
};

class FullScanner {
 public:
  FullScanner(const irs::SegmentView& segment,
              std::span<const irs::ColumnstoreProjection> projections,
              std::span<const irs::ColFilterSpec> filters,
              std::span<const MultiColumnCheck> multi,
              duckdb::ClientContext* context, irs::ColFilterStateCache& states,
              bool share_payloads);

  FullScanner(const FullScanner&) = delete;
  FullScanner& operator=(const FullScanner&) = delete;

  // The exclusive end row this scanner has advanced to (max start_row + count
  // over Filter calls). The column cursors only move forward, so a Filter
  // below this row is invalid -- the caller rebuilds the scanner instead (see
  // ColScanLocalState::StartUnit, where a scan order can hand out units of one
  // segment out of row order).
  uint64_t ScannedEnd() const noexcept { return _scanned_end; }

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

  struct DifferentRows {
    uint64_t scanned = 0;
    duckdb::idx_t count = 0;
  };

  bool CanSkipRepeats();
  std::optional<DifferentRows> ScanDifferent(
    uint64_t start_row, uint64_t end_row, duckdb::optional_idx limit,
    duckdb::DataChunk& output, absl::FunctionRef<void()> read_ahead);

 private:
  void FillAbsent(duckdb::DataChunk& output) const;
  uint64_t MultiDeadUntil(uint64_t row);

  static constexpr uint64_t kNoRow = std::numeric_limits<uint64_t>::max();
  static constexpr uint64_t kMostRows = 256 * STANDARD_VECTOR_SIZE;
  static constexpr uint32_t kBits = irs::BitsRequired<uint64_t>();

  struct Instructions {
    static constexpr double kJudgeRow = 4;
    static constexpr double kSelectRow = 60;
    static constexpr double kMergeRun = 21;
  };

  struct DifferentColumn {
    const irs::ColumnReader* reader;
    irs::ColumnReader::ScanState* state;
    duckdb::idx_t output_slot;
    irs::ColumnReader::ScanState own_state;
    irs::codecs::FrameRuns runs;
    irs::ScratchVector<uint64_t> ends;
    irs::ScratchVector<uint64_t> valid;
    irs::ColumnReader::ScanState validity;
    std::unique_ptr<irs::ColumnReader::VectorScratch> judged;
    irs::ColumnReader::ScanState judged_validity;
    uint32_t ended = 0;
    uint32_t changes = 0;
  };

  using PickedBits = std::array<uint64_t, STANDARD_VECTOR_SIZE / kBits + 1>;

  struct MergedRuns {
    uint32_t Pick(std::span<const uint64_t> rows, uint32_t begin,
                  uint32_t words, PickedBits& picked) const;

    irs::ScratchVector<uint64_t> ends;
    irs::ScratchVector<uint32_t> before;
    uint64_t begin = 0;
    uint64_t next = kNoRow;
    uint32_t returned = 0;
  };

  std::optional<DifferentRows> ScanColumn(uint64_t start_row, uint64_t end_row,
                                          duckdb::optional_idx limit,
                                          irs::ColFilterChain::Col* filter,
                                          duckdb::DataChunk& output);
  duckdb::idx_t NextEntries(uint32_t room, duckdb::Vector& output);
  static DifferentRows ReadRuns(const DifferentColumn& column,
                                const irs::codecs::FrameRuns& runs,
                                uint64_t begin, uint64_t end, uint32_t room,
                                duckdb::Vector& output, duckdb::idx_t at);
  duckdb::idx_t KeepPassing(irs::ColFilterChain::Col& filter,
                            duckdb::idx_t count, duckdb::DataChunk& output);
  bool JudgeRuns(irs::ColFilterChain::Col& filter, uint64_t begin,
                 uint64_t end);
  std::optional<DifferentRows> ScanColumns(
    uint64_t start_row, uint64_t end_row, irs::ColFilterChain::Col* filter,
    duckdb::DataChunk& output, absl::FunctionRef<void()> read_ahead);
  static bool TooMany(uint64_t runs, uint64_t rows, double passing);
  void Continue();
  void Pause(uint64_t begin, uint64_t end);
  bool MergeRuns(uint64_t begin, uint64_t end, double passing);
  void MarkRuns(DifferentColumn& column, uint64_t begin, uint32_t rows);
  void MarkNulls(DifferentColumn& column, uint64_t begin, uint32_t rows);
  uint64_t ReadValidity(DifferentColumn& column,
                        irs::ColumnReader::ScanState& state, uint64_t begin,
                        uint64_t rows);
  bool AddMerged(uint64_t row, duckdb::DataChunk& output, DifferentRows& rows);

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
  uint64_t _repeats_until = 0;
  uint64_t _stretch = STANDARD_VECTOR_SIZE;
  uint64_t _pause = STANDARD_VECTOR_SIZE;
  uint64_t _judged_end = 0;
  double _passing = 1;
  size_t _whole_block = kNoRow;
  uint32_t _next_entry = 0;
  irs::codecs::BlockEntries _entries;
  std::vector<DifferentColumn> _different;
  MergedRuns _merged;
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
