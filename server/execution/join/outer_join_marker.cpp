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

#include "server/execution/join/outer_join_marker.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

void OuterJoinMarker::Initialize(idx_t count_p, Allocator& allocator) {
  if (!enabled) {
    return;
  }
  this->count = count_p;
  owned_matches = irs::ScratchVector<uint8_t>(count, allocator);
  found_match = reinterpret_cast<bool*>(owned_matches.data());
  Reset();
}

void OuterJoinMarker::Reset() {
  if (!enabled) {
    return;
  }
  if (count == 0) {
    return;
  }
  memset(found_match, 0, sizeof(bool) * count);
}

void OuterJoinMarker::SetMatch(idx_t position) {
  if (!enabled) {
    return;
  }
  D_ASSERT(position < count);
  StoreRacy(found_match[position], true);
}

void OuterJoinMarker::SetMatches(const SelectionVector& sel, idx_t count,
                                 idx_t base_idx) {
  if (!enabled) {
    return;
  }
  for (idx_t i = 0; i < count; i++) {
    auto idx = sel.get_index(i);
    auto pos = base_idx + idx;
    D_ASSERT(pos < this->count);
    StoreRacy(found_match[pos], true);
  }
}

void OuterJoinMarker::ConstructLeftJoinResult(DataChunk& left,
                                              DataChunk& result) {
  if (!enabled) {
    return;
  }
  D_ASSERT(count == STANDARD_VECTOR_SIZE);
  SelectionVector remaining_sel(STANDARD_VECTOR_SIZE);
  auto true_count = SelectionVector::SelectFromBoolean(
    found_match, nullptr, left.size(), {},
    {remaining_sel.data(), remaining_sel.Capacity()});
  auto remaining_count = left.size() - true_count;
  if (remaining_count > 0) {
    result.Slice(left, remaining_sel, remaining_count);
    for (idx_t idx = left.ColumnCount(); idx < result.ColumnCount(); idx++) {
      ConstantVector::SetNull(result.data[idx], count_t(remaining_count));
    }
  }
}

SourceResultType OuterJoinGlobalSourceState::GetData(LocalSourceState& lstate_p,
                                                     DataChunk& result) {
  auto& lstate = downCast<OuterJoinLocalSourceState>(lstate_p);
  // fill in NULL values for the LHS
  while (rhs.Scan(global_scan, lstate.local_scan, lstate.scan_chunk)) {
    // figure out which tuples didn't find a match in the RHS
    const auto row_count = lstate.scan_chunk.size();
    const auto result_count =
      row_count - SelectionVector::SelectFromBoolean(
                    marker.GetMatches() + lstate.local_scan.current_row_index,
                    nullptr, row_count, {},
                    {lstate.match_sel.data(), lstate.match_sel.Capacity()});
    if (result_count > 0) {
      // if there were any tuples that didn't find a match, output them
      idx_t left_column_count =
        result.ColumnCount() - lstate.scan_chunk.ColumnCount();
      for (idx_t i = 0; i < left_column_count; i++) {
        ConstantVector::SetNull(result.data[i], count_t(result_count));
      }
      result.Slice(lstate.scan_chunk, lstate.match_sel, result_count,
                   left_column_count);
    }
    rows_scanned.fetch_add(row_count, std::memory_order_relaxed);
    if (result_count > 0) {
      return SourceResultType::HAVE_MORE_OUTPUT;
    }
  }
  return SourceResultType::FINISHED;
}

}  // namespace duckdb
