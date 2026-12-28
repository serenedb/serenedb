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

#include "iresearch/execution/pruned_merge.hpp"

#include <algorithm>

#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/vector/flat_vector.hpp"

namespace irs {
namespace {

using duckdb::FlatVector;
using duckdb::optional_idx;

constexpr size_t kLeastPackedRowWidth = 32;

bool MayPackBins(const PrunedMergeInput& input, size_t rows) {
  return input.pruning.value.amount == duckdb::PrunedAmount::COUNT &&
         rows > input.table_groups &&
         input.layout.GetRowWidth() >= kLeastPackedRowWidth;
}

bool DropsHalf(size_t kept, size_t rows) { return 2 * kept <= rows; }

bool FloorMayRise(const PrunedMergeInput& input, const PrunedMergePlan& plan) {
  if (plan.filter != RowFilter::WaitsForFloor || !input.candidates) {
    return false;
  }
  return plan.may_pack ||
         (input.has_combined_rows &&
          static_cast<double>(input.pruning.Floor()) > input.mean_amount);
}

bool GroupsFitTable(const PrunedMergeInput& input,
                    const PrunedMergePlan& plan) {
  return static_cast<double>(plan.rows) <=
         plan.rows_per_group * static_cast<double>(input.table_groups);
}

}  // namespace

size_t PrunedMergeInput::SliceBits(size_t rows) const {
  return duckdb::GroupedAggregateHashTable::PartitionChunks::SliceBits(
    layout, rows, table_groups, most_slice_bits);
}

size_t PrunedMergeInput::CapacityFor(size_t groups) const {
  return std::min<size_t>(
    duckdb::GroupedAggregateHashTable::GetCapacityForCount(groups),
    most_capacity);
}

PrunedMergePlan PlanMerge(const PrunedMergeInput& input,
                          duckdb::TupleDataCollection& rows) {
  auto& bins = input.bins;
  PrunedMergePlan plan{
    .rows = rows.Count(),
    .rows_per_group = bins.RowsPerGroup(rows),
    .may_pack = MayPackBins(input, rows.Count()),
  };
  size_t merged = plan.rows;
  if (bins.Prepare(plan.rows, input.mean_amount, plan.rows_per_group,
                   plan.may_pack, plan.rows)) {
    bins.Add(rows, true);
    plan.filter = RowFilter::Off;
    if (const size_t kept = bins.KeptRows(plan.rows);
        DropsHalf(kept, plan.rows)) {
      plan.filter = RowFilter::DropsRows;
      plan.heaviest_first = input.candidates && kept > input.table_groups &&
                            bins.MergeHeaviestFirst();
      merged = plan.heaviest_first ? bins.KeptRows(plan.rows) : kept;
    }
  }
  plan.is_open = plan.filter != RowFilter::DropsRows &&
                 plan.rows > input.table_groups &&
                 (FloorMayRise(input, plan) || GroupsFitTable(input, plan));
  if (plan.is_open) {
    plan.capacity = input.CapacityFor(input.table_groups);
    return plan;
  }
  const bool has_packed_bins =
    plan.filter == RowFilter::DropsRows && bins.Packed();
  if (!plan.heaviest_first && !has_packed_bins) {
    plan.slice_bits = input.SliceBits(merged);
  }
  plan.capacity = input.CapacityFor(merged >> plan.slice_bits);
  return plan;
}

PrunedMerge::PrunedMerge(const PrunedMergeInput& input,
                         const PrunedMergePlan& plan,
                         duckdb::GroupedAggregateHashTable& table,
                         std::unique_ptr<duckdb::TupleDataCollection>& rows,
                         duckdb::ValidityMask& alive)
  : _input{input},
    _plan{plan},
    _table{table},
    _alive{alive},
    _chunks{table, rows, alive, input.candidates != nullptr} {
  if (_plan.slice_bits != 0) {
    Slice(_plan.slice_bits);
  } else if (_input.candidates) {
    _input.candidates->Reset(_plan.rows);
  }
}

size_t PrunedMerge::Run(std::atomic<duckdb::idx_t>& merged_chunks) {
  while (NextChunk()) {
    const size_t merged = MergeChunk();
    merged_chunks.fetch_add(1, std::memory_order_relaxed);
    if (_input.candidates && merged != 0) {
      _input.candidates->Offer(_table.CombinedGroups(), _table.CombinedRows(),
                               merged);
    }
    TryStartFilter();
    if (_plan.is_open && IsTableFull() && _chunks.PendingRows() != 0) {
      ClosePlan();
    }
  }
  return _chunks.Finish();
}

bool PrunedMerge::NextChunk() {
  if (_chunks.Next()) {
    return true;
  }
  if (!_plan.heaviest_first) {
    return false;
  }
  _plan.heaviest_first = false;
  _input.candidates->Refresh();
  _input.bins.MergeRest();
  _chunks.NextRound();
  if (const size_t bits = _input.SliceBits(KeptRows(_plan.rows)); bits != 0) {
    _input.bins.MergeAll();
    Slice(bits);
  }
  return _chunks.Next();
}

size_t PrunedMerge::MergeChunk() {
  const size_t count = _chunks.Count();
  if (_plan.filter != RowFilter::DropsRows) {
    _chunks.LocateRows();
    CombineRows(*FlatVector::IncrementalSelectionVector(), count);
    return count;
  }
  const bool is_sliced = _chunks.Sliced();
  const bool finds_rows_later = !is_sliced && _input.bins.KnowsPositions() &&
                                !_input.layout.HasDestructor();
  if (!finds_rows_later) {
    _chunks.LocateRows();
  }
  const auto position =
    is_sliced ? optional_idx{} : optional_idx{_chunks.Offset()};
  const size_t kept =
    _input.bins.Keep(position, _chunks.Rows(), count, _kept, _dropped);
  if (kept != count) {
    _table.DropRows(_chunks.Rows(), _dropped, count, _alive, _chunks.Offset());
  }
  if (kept != 0) {
    if (finds_rows_later) {
      _chunks.LocateRows();
    }
    _kept_rows.SelectMask(_kept, count);
    CombineRows(_kept_rows, kept);
  }
  return kept;
}

void PrunedMerge::CombineRows(const duckdb::SelectionVector& sel,
                              size_t count) {
  _table.CombineRows(_chunks.Collection(), _chunks.RowLocations(), sel, count,
                     _alive, _chunks.Offset());
}

bool PrunedMerge::IsTableFull() const {
  return _table.Count() + STANDARD_VECTOR_SIZE > _table.ResizeThreshold();
}

void PrunedMerge::TryStartFilter() {
  const size_t rows = _chunks.UnfinishedRows();
  if (_plan.filter != RowFilter::WaitsForFloor ||
      2 * _chunks.PendingRows() < rows) {
    return;
  }
  if (const size_t groups = _chunks.FinishedGroups(); groups != 0) {
    _plan.rows_per_group =
      static_cast<double>(_chunks.FinishedRows()) / static_cast<double>(groups);
  }
  const bool is_sliced = _chunks.Sliced();
  if (!_input.bins.Prepare(rows, _input.mean_amount, _plan.rows_per_group,
                           _plan.may_pack && !is_sliced,
                           is_sliced ? 0 : _plan.rows)) {
    return;
  }
  _chunks.AddUnfinished(_input.bins);
  _plan.filter = DropsHalf(_input.bins.KeptRows(rows), rows)
                   ? RowFilter::DropsRows
                   : RowFilter::Off;
}

void PrunedMerge::ClosePlan() {
  _plan.is_open = false;
  if (_input.candidates) {
    _input.candidates->Refresh();
  }
  TryStartFilter();
  const bool has_packed_bins =
    _plan.filter == RowFilter::DropsRows && _input.bins.Packed();
  const size_t bits =
    has_packed_bins ? 0 : _input.SliceBits(KeptRows(_chunks.UnfinishedRows()));
  if (bits != 0) {
    Slice(bits);
    return;
  }
  const size_t needed =
    _input.CapacityFor(_table.Count() + KeptRows(_chunks.PendingRows()));
  if (needed > _table.Capacity()) {
    _table.Resize(needed);
  }
}

void PrunedMerge::Slice(size_t bits) {
  _chunks.Slice(bits, _input.radix_bits,
                _plan.filter == RowFilter::DropsRows ? &_input.bins : nullptr);
  if (_input.candidates) {
    _input.candidates->Reset(_chunks.UnfinishedRows());
  }
}

size_t PrunedMerge::KeptRows(size_t rows) const {
  return _plan.filter == RowFilter::DropsRows ? _input.bins.KeptRows(rows)
                                              : rows;
}

}  // namespace irs
