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

#include "server/execution/sort/top_n_rows.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <string>
#include <utility>

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"
#include "iresearch/utils/sort/select.hpp"

namespace irs {
namespace {

constexpr size_t kLeastRowsToDrop = 5 * STANDARD_VECTOR_SIZE;

size_t CapacityFor(size_t rows) {
  return std::bit_ceil(std::max<size_t>(rows, STANDARD_VECTOR_SIZE));
}

size_t RowsPerCut(size_t limit) {
  constexpr size_t kCutsPerLimit = 4;
  constexpr size_t kCutAtOnce = 128;
  return limit <= kCutAtOnce ? 1 : limit / kCutsPerLimit;
}

}  // namespace

TopNRows::TopNRows(duckdb::Allocator& allocator, const KeyedRows& columns,
                   Texts texts, size_t threads, KnownRows& known)
  : _allocator{allocator},
    _columns{columns},
    _texts{texts},
    _known{known},
    _limit{known.Limit()},
    _shares{threads > 1},
    _batch_rows{
      std::clamp<size_t>(_limit / (2 * threads), 1, STANDARD_VECTOR_SIZE)},
    _input_keys{columns.KeyTypes(), columns.KeyModifiers(),
                columns.KeyRanges()},
    _keys{columns.KeyTypes(), columns.KeyModifiers(), columns.KeyRanges()},
    _cut_after{RowsPerCut(_limit)},
    _batch_keys{columns, _limit} {
  SDB_ASSERT(_limit != 0);
  columns.Initialize(allocator, _input);
  if (!_shares) {
    _input_keys.ClearRanges();
    _keys.ClearRanges();
  }
}

size_t TopNRows::BytesFor(const KeyedRows& columns, size_t rows) {
  const size_t capacity = CapacityFor(rows);
  return absl::c_accumulate(
    columns.Types(), size_t{0}, [&](size_t bytes, const auto& type) {
      return bytes + capacity * duckdb::GetTypeIdSize(type.InternalType());
    });
}

size_t TopNRows::GrowthWith(size_t added) const {
  const size_t rows = _rows.size() + added;
  return rows > _rows.GetCapacity() ? BytesFor(_columns, rows) : 0;
}

void TopNRows::Initialize(duckdb::DataChunk& rows, size_t least) const {
  rows.Initialize(_allocator, _columns.Types(), CapacityFor(least));
  if (_texts == Texts::Borrowed) {
    _columns.BorrowTexts(rows);
  }
}

void TopNRows::SetKeys(KeyVectors& keys, const duckdb::DataChunk& rows) const {
  const auto columns = _columns.Keys();
  for (size_t i = 0; i < columns.size(); ++i) {
    keys.Set(i, rows.data[columns[i].column]);
  }
}

void TopNRows::ReloadWords() {
  if (!_best.empty()) {
    _keys.SortKeys().Load(_best.data(), _best.size(), 0);
  }
}

void TopNRows::ShareKeys(TopNRows& other) {
  if (_keys.ShareRanges(other._keys)) {
    ReloadWords();
    other.ReloadWords();
  }
}

void TopNRows::Expect(size_t rows) {
  containers::ReserveMore(_best, rows);
  if (_rows.ColumnCount() == 0) {
    Initialize(_rows, rows);
  }
}

void TopNRows::Add(const duckdb::DataChunk& input,
                   const duckdb::DataChunk& orders) {
  _columns.Fill(input, orders, _input);
  SetKeys(_input_keys, _input);
  if (!_shares && _input_keys.WidenRanges(0, input.size())) {
    _keys.TakeRanges(_input_keys);
    ReloadWords();
  }
  std::span added{RoomFor(_added, input.size()), input.size()};
  for (size_t i = 0; i < added.size(); ++i) {
    added[i].row = i;
  }
  const auto keys = _input_keys.SortKeys();
  keys.Load(added.data(), added.size(), 0);
  if (added.size() > _limit) {
    ordering::SelectRows(added.data(), added.size(), _limit - 1, keys);
    added = added.first(_limit);
  }
  Append(_input, added);
  _uncut += input.size();
  const bool is_full =
    _best.size() >= _limit && (!_is_cut || _uncut >= _cut_after);
  if (_shares && (is_full || _rows.size() - _shared >= _batch_rows)) {
    Share();
  }
  if (is_full) {
    Cut();
  }
}

void TopNRows::Append(const duckdb::DataChunk& source,
                      std::span<const WordRow> added) {
  Expect(added.size());
  const size_t first = _rows.size();
  _best.resize(_best.size() + added.size());
  WordRow* const best = std::to_address(_best.end()) - added.size();
  duckdb::sel_t* const from = _added_sel.data();
  for (size_t i = 0; i < added.size(); ++i) {
    from[i] = static_cast<duckdb::sel_t>(added[i].row);
    best[i] = {added[i].word, first + i};
  }
  _rows.Append(source, _added_sel, added.size(),
               duckdb::VectorAppendMode::ALLOW_RESIZE);
  SetKeys(_keys, _rows);
}

void TopNRows::Share() {
  constexpr size_t kSteps = 16;
  const auto sorted = _batch_keys.SortFirst(_rows, _shared);
  _bound.TryRefresh(_known.Boundary().Key());
  const auto beyond =
    _bound
      ? absl::c_partition_point(
          sorted,
          [&](auto row) { return _columns.SortKeyOf(_rows, row) <= *_bound; })
      : sorted.end();
  const auto count = static_cast<size_t>(beyond - sorted.begin());
  const size_t step = std::max<size_t>(math::DivCeil64(count, kSteps), 1);
  for (size_t begin = 0; begin < count; begin += step) {
    const size_t end = std::min(begin + step, count);
    _points.push_back(
      {_columns.SortKeyOf(_rows, sorted[end - 1]), end - begin});
  }
  _known.TryAdd(_points);
  _shared = _rows.size();
}

void TopNRows::Cut() {
  if (_best.size() < _limit || IsCutToLimit()) {
    return;
  }
  ordering::SelectRows(_best.data(), _best.size(), _limit - 1,
                       _keys.SortKeys());
  const size_t added = _best.size() - (_is_cut ? _limit : 0);
  _best.resize(_limit);
  SpaceCuts(added);
  _is_cut = true;
  _uncut = 0;
  _requests = 0;
  const std::string last = LastKey();
  _bound.TryRefresh(_known.Boundary().Key());
  if (!_bound || last < *_bound) {
    _known.Boundary().TryUpdate(duckdb::string_t{last});
  }
  if (_rows.size() >=
      std::max<size_t>(2 * _limit + STANDARD_VECTOR_SIZE, kLeastRowsToDrop)) {
    DropCutRows();
  }
  _rows_at_cut = _rows.size();
}

void TopNRows::PublishCut() {
  if (!IsCutToLimit()) {
    return;
  }
  _bound.Refresh(_known.Boundary().Key());
  if (const auto last = LastKey(); !_bound || last < *_bound) {
    _known.Boundary().Update(duckdb::string_t{last});
  }
}

void TopNRows::Tighten() {
  if (_shares) {
    if (_shared != _rows.size()) {
      Share();
    }
  } else if (++_requests > RequestsPerCut(_limit)) {
    Cut();
  }
}

bool TopNRows::AreBestIn(const duckdb::SortKeyBoundary& boundary) const {
  if (!IsCutToLimit()) {
    return false;
  }
  const auto bound = boundary.Key().Newest();
  return bound && LastKey() <= *bound;
}

void TopNRows::SpaceCuts(size_t added) {
  constexpr size_t kFewestCutsPerLimit = 2;
  constexpr size_t kLeastAdded = STANDARD_VECTOR_SIZE / 2;
  constexpr size_t kFewDropped = 16;
  const size_t dropped = std::exchange(_dropped, 0);
  if (!_is_cut || added < kLeastAdded) {
    return;
  }
  const size_t kept = absl::c_count_if(
    _best, [&](const WordRow& item) { return item.row >= _rows_at_cut; });
  const bool gets_better = kFewDropped * (dropped + added - kept) <= added;
  _cut_after = gets_better
                 ? std::min(2 * _cut_after, _limit / kFewestCutsPerLimit)
                 : RowsPerCut(_limit);
}

void TopNRows::DropCutRows() {
  duckdb::SelectionVector kept{_best.size()};
  for (size_t i = 0; i < _best.size(); ++i) {
    kept.set_index(i, _best[i].row);
    _best[i].row = i;
  }
  duckdb::DataChunk rows;
  Initialize(rows, _rows.size());
  rows.Append(_rows, kept, _best.size());
  _rows.Move(rows);
  SetKeys(_keys, _rows);
  _shared = _rows.size();
}

bool TopNRows::IsBefore(const WordRow& row, const TopNRows& other,
                        const WordRow& other_row) const {
  return row.word != other_row.word
           ? row.word < other_row.word
           : _keys.KeyRows().Less(row, other._keys.KeyRows(), other_row, 0);
}

bool TopNRows::IsBetterBaseThan(const TopNRows& other) const {
  if (_best.size() != other._best.size() || _best.size() != _limit) {
    return _best.size() > other._best.size();
  }
  return IsBefore(_best.back(), other, other._best.back());
}

void TopNRows::Merge(const TopNRows& other) {
  auto added = other._best;
  if (_best.size() == _limit) {
    std::erase_if(added, [&, last = _best.back()](const WordRow& row) {
      return !other.IsBefore(row, *this, last);
    });
  }
  for (size_t begin = 0; begin < added.size(); begin += STANDARD_VECTOR_SIZE) {
    const size_t count =
      std::min<size_t>(added.size() - begin, STANDARD_VECTOR_SIZE);
    Append(other._rows, std::span{added}.subspan(begin, count));
  }
  Cut();
}

std::vector<duckdb::sel_t> TopNRows::Sort() {
  Cut();
  ordering::RadixSortInPlace(std::span{_best}, _keys.SortKeys());
  size_t size = _best.size();
  if (const auto last = _known.Boundary().Key().Newest()) {
    size = PartitionIndex(0, size, [&](size_t i) {
      return _columns.SortKeyOf(_rows, _best[i].row) <= *last;
    });
  }
  std::vector<duckdb::sel_t> order;
  order.reserve(size);
  for (size_t i = 0; i < size; ++i) {
    order.push_back(static_cast<duckdb::sel_t>(_best[i].row));
  }
  return order;
}

void TopNRows::Clear() {
  _best.clear();
  _rows.Destroy();
  _is_cut = false;
  _uncut = 0;
  _requests = 0;
  _dropped = 0;
  _cut_after = RowsPerCut(_limit);
  _rows_at_cut = 0;
  _shared = 0;
}

}  // namespace irs
