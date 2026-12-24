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

#include "iresearch/execution/top_n_rows.hpp"

#include <algorithm>
#include <string>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/ordering/radix_sort.hpp"
#include "iresearch/utils/ordering/select.hpp"

namespace irs {

TopNRows::TopNRows(duckdb::Allocator& allocator, const KeyedRows& columns,
                   size_t threads, KnownRows& known)
  : _allocator{allocator},
    _columns{columns},
    _known{known},
    _limit{known.Limit()},
    _shares{threads > 1},
    _batch_rows{
      std::clamp<size_t>(_limit / (2 * threads), 1, STANDARD_VECTOR_SIZE)},
    _input_keys{columns.KeyTypes(), columns.KeyModifiers(),
                columns.KeyRanges()},
    _keys{columns.KeyTypes(), columns.KeyModifiers(), columns.KeyRanges()},
    _sorter{columns, _limit} {
  SDB_ASSERT(_limit != 0);
  columns.Initialize(allocator, _input);
}

void TopNRows::SetKeys(KeyVectors& keys, const duckdb::DataChunk& rows) const {
  const auto columns = _columns.Keys();
  for (size_t i = 0; i < columns.size(); ++i) {
    keys.Set(i, rows.data[columns[i].column]);
  }
}

size_t TopNRows::RowsPerCut(size_t kept, size_t offered) const {
  constexpr size_t kCutsPerLimit = 8;
  constexpr size_t kLeastWithoutDrops = STANDARD_VECTOR_SIZE / 2;
  if (!_is_cut) {
    return 0;
  }
  const size_t rows = _limit / kCutsPerLimit + 1;
  return 4 * kept <= 3 * offered ? rows : std::max(rows, kLeastWithoutDrops);
}

void TopNRows::Expect(size_t rows) {
  containers::ReserveMore(_best, rows);
  if (_rows.ColumnCount() == 0) {
    _rows.Initialize(
      _allocator, _columns.Types(),
      duckdb::NextPowerOfTwo(std::max<size_t>(rows, STANDARD_VECTOR_SIZE)));
  }
}

void TopNRows::Add(const duckdb::DataChunk& input,
                   const duckdb::DataChunk& orders, size_t offered) {
  _columns.Fill(input, orders, _input);
  SetKeys(_input_keys, _input);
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
    _best.size() >= _limit && _uncut >= RowsPerCut(input.size(), offered);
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
  for (size_t i = 0; i < added.size(); ++i) {
    _added_sel.set_index(i, added[i].row);
    _best.push_back({added[i].word, first + i});
  }
  _rows.Append(source, _added_sel, added.size(),
               duckdb::VectorAppendMode::ALLOW_RESIZE);
  SetKeys(_keys, _rows);
}

void TopNRows::Share() {
  auto batch = _sorter.Sort(_rows, _shared, BatchSorter::kQuantiles);
  batch.MovePoints(_points);
  _known.Add(_points);
  _shared = _rows.size();
}

void TopNRows::Cut() {
  if (_best.size() < _limit || (_is_cut && _best.size() == _limit)) {
    return;
  }
  ordering::SelectRows(_best.data(), _best.size(), _limit - 1,
                       _keys.SortKeys());
  _best.resize(_limit);
  _is_cut = true;
  _uncut = 0;
  const std::string last = _columns.SortKeyOf(_rows, _best.back().row);
  _known.Boundary().Update(duckdb::string_t{last});
  if (_rows.size() >= 2 * _limit + STANDARD_VECTOR_SIZE) {
    DropCutRows();
  }
}

void TopNRows::DropCutRows() {
  duckdb::SelectionVector kept{_best.size()};
  for (size_t i = 0; i < _best.size(); ++i) {
    kept.set_index(i, _best[i].row);
    _best[i].row = i;
  }
  duckdb::DataChunk rows;
  rows.Initialize(_allocator, _columns.Types(),
                  duckdb::NextPowerOfTwo(_rows.size()));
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
  std::vector<WordRow> added{other._best};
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
  _shared = 0;
}

}  // namespace irs
