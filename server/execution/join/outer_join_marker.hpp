////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/meta/noncopyable.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/join/comparison_join.hpp"
#include "server/execution/operator.hpp"

namespace duckdb {

class OuterJoinMarker : private irs::util::Noncopyable {
 public:
  explicit OuterJoinMarker(bool enabled_p) : enabled(enabled_p) {}

  bool Enabled() const { return enabled; }
  //! Initializes the outer join counter
  void Initialize(idx_t count, Allocator& allocator);
  //! Resets the outer join counter
  void Reset();

  //! Sets an indiivdual match
  void SetMatch(idx_t position);

  //! Sets multiple matches
  void SetMatches(const SelectionVector& sel, idx_t count, idx_t base_idx = 0);

  //! Constructs a left-join result based on which tuples have not found matches
  void ConstructLeftJoinResult(DataChunk& left, DataChunk& result);

  //! Returns the maximum number of threads that can be associated with an
  //! right-outer join scan
  idx_t MaxThreads() const { return count / (STANDARD_VECTOR_SIZE * 10ULL); }

  //! Read-only matches vector
  const bool* GetMatches() const { return found_match; }

 private:
  bool enabled;
  bool* found_match = nullptr;
  irs::ScratchVector<uint8_t> owned_matches;
  idx_t count{0};
};

class OuterJoinLocalSourceState final : public LocalSourceState {
 public:
  explicit OuterJoinLocalSourceState(const ColumnDataCollection& rhs)
    : match_sel(STANDARD_VECTOR_SIZE) {
    rhs.InitializeScanChunk(scan_chunk);
  }

  bool SupportsReuse() const final { return true; }

  void Reset(ExecutionContext&, GlobalSourceState&) final {
    scan_chunk.Reset();
    local_scan = ColumnDataLocalScanState();
  }

  DataChunk scan_chunk;
  SelectionVector match_sel;
  ColumnDataLocalScanState local_scan;
};

class OuterJoinGlobalSourceState final : public GlobalSourceState {
 public:
  OuterJoinGlobalSourceState(const OuterJoinMarker& marker,
                             const ColumnDataCollection& rhs)
    : marker(marker), rhs(rhs) {
    rhs.InitializeScan(global_scan);
  }

  idx_t MaxThreads() final { return marker.MaxThreads(); }

  bool SupportsReuse() const final { return true; }

  void Reset(ClientContext& context) final {
    rows_scanned = 0;
    rhs.InitializeScan(global_scan);
    GlobalSourceState::Reset(context);
  }

  std::unique_ptr<LocalSourceState> GetLocalState() const {
    return std::make_unique<OuterJoinLocalSourceState>(rhs);
  }

  ProgressData GetProgress() const {
    return ProgressData::Of(rows_scanned.load(), rhs.Count());
  }

  SourceResultType GetData(LocalSourceState& lstate_p, DataChunk& result);

 private:
  const OuterJoinMarker& marker;
  const ColumnDataCollection& rhs;
  ColumnDataParallelScanState global_scan;
  std::atomic<idx_t> rows_scanned{0};
};

}  // namespace duckdb
