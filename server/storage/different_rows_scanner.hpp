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

#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/formats/column/patch.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/column_extract.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/index_scan/table_filter_iterator.hpp"

namespace sdb::connector {

struct DifferentRows {
  uint64_t scanned = 0;
  duckdb::idx_t count = 0;
};

class DifferentRowsScanner {
 public:
  using Filter = irs::ColFilterChain::Col;

  struct Column {
    const irs::ColumnReader* reader;
    irs::ColumnReader::ScanState state;
    const irs::ColumnPatch* patch = nullptr;
    duckdb::idx_t slot = 0;
    duckdb::TableFilterState* filter = nullptr;
    std::unique_ptr<irs::ColumnReader::VectorScratch> judged;
    irs::BlockWindow block;
    const duckdb::BaseStatistics* stats = nullptr;
    irs::codecs::FrameRuns runs;
    irs::ScratchVector<uint64_t> ends;
    irs::ScratchVector<uint64_t> valid;
    uint64_t first_end = 0;
    uint64_t last_end = 0;
  };

  static std::unique_ptr<DifferentRowsScanner> Create(
    const irs::SegmentView& segment,
    std::span<const irs::ColumnstoreProjection> projections,
    irs::ReadContext& ctx,
    std::span<irs::ColumnReader::CodesPlace> unread_codes);

  bool IsPaused(uint64_t row) const noexcept { return row < _resume_at; }

  std::optional<DifferentRows> Scan(uint64_t begin, uint64_t end,
                                    duckdb::idx_t most,
                                    std::span<Filter> filters,
                                    duckdb::DataChunk& output,
                                    absl::FunctionRef<void()> read_ahead);

 private:
  static constexpr uint64_t kNone = std::numeric_limits<uint64_t>::max();

  struct WholeBlock {
    uint64_t block = kNone;
    irs::codecs::BlockEntries entries;
    uint32_t given = 0;
    uint64_t updated = 0;
    uint64_t deleted = 0;
    bool updates = false;
    bool gives_null = false;
    bool has_dead = false;
  };

  struct Live {
    uint64_t rows = 0;
    uint64_t runs = 0;
  };

  DifferentRowsScanner(irs::ReadContext& ctx, const irs::DocumentMask* deleted)
    : _ctx{ctx}, _deleted{deleted} {}

  uint64_t DeletedIn(uint64_t begin, uint64_t end) const noexcept {
    return _deleted ? _deleted->CountInRange(begin, end) : 0;
  }

  bool SetFilters(uint64_t& end, std::span<Filter> filters);
  bool StopAtUpdatedRow(uint64_t begin, uint64_t& end);
  void LocateBlocks(uint64_t begin, uint64_t& end);
  std::optional<DifferentRows> ScanBlocks(uint64_t begin, uint64_t end,
                                          duckdb::idx_t most,
                                          duckdb::DataChunk& output,
                                          absl::FunctionRef<void()> read_ahead);
  bool ReturnsOnlyFiltered() const;
  bool ListsBlock(uint64_t begin, uint64_t end);
  void OpenBlock(Column& column);
  bool FindDead(Column& column);
  bool FindDeadCodes(Column& column, bool doubts_all);
  void MarkEntries(Column& column, uint64_t row, bool doubts);
  bool FindDeadRuns(Column& column);
  bool GivesValuesOnce(uint64_t begin, uint64_t end) const;
  std::optional<DifferentRows> ScanColumn(Column& column, uint64_t begin,
                                          uint64_t end, duckdb::idx_t most,
                                          duckdb::DataChunk& output);
  void WriteConstants(uint64_t begin, duckdb::idx_t count,
                      duckdb::DataChunk& output);
  std::optional<DifferentRows> ScanColumns(
    uint64_t begin, uint64_t end, duckdb::idx_t most, duckdb::DataChunk& output,
    absl::FunctionRef<void()> read_ahead);
  bool MarkLive(uint64_t begin, uint64_t end);
  uint64_t KeepPassing(Column& column, uint64_t begin, bool few_rows);
  void ListLive(const irs::codecs::FrameRuns& runs, uint64_t begin,
                uint64_t end);
  uint64_t NextLive(uint64_t row) const;
  uint64_t EndOfLive(uint64_t row, uint64_t end) const;
  bool MergeRuns(uint64_t begin, uint64_t end);
  Live KeepLive(uint64_t begin);
  bool WriteMerged(duckdb::DataChunk& output, DifferentRows& rows);
  duckdb::idx_t DropDead(duckdb::idx_t count, duckdb::DataChunk& output,
                         const Column* filtered = nullptr);

  irs::ReadContext& _ctx;
  const irs::DocumentMask* _deleted;
  std::vector<Column> _columns;
  std::vector<std::optional<Column>> _unselected;
  std::vector<Column*> _changing;
  std::vector<Column*> _constant;
  std::vector<Column*> _filtered;
  uint64_t _resume_at = 0;
  uint64_t _pause = 0;
  uint64_t _read_until = 0;

  irs::ScratchVector<uint64_t> _merged;
  irs::ScratchVector<uint32_t> _merged_before;
  uint64_t _merged_begin = 0;
  uint64_t _merged_end = 0;
  uint64_t _rest_at = kNone;
  size_t _rest = 0;
  bool _lists = false;
  irs::ScratchVector<uint64_t> _live;
  uint64_t _live_begin = 0;
  uint64_t _live_end = 0;
  irs::ScratchVector<uint64_t> _passing;
  irs::ScratchVector<uint64_t> _live_ends;
  duckdb::ValidityMask _live_rows;
  irs::ScratchVector<uint32_t> _picked;
  uint64_t _rows_per_run = 0;
  WholeBlock _whole;
  irs::ScratchVector<uint64_t> _gone;
  irs::ScratchVector<uint32_t> _codes;
  irs::ScratchVector<uint8_t> _alive;
};

}  // namespace sdb::connector
