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

#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/ordering/radix_sort.hpp"
#include "iresearch/utils/ordering/select.hpp"

namespace irs {

using duckdb::FlatVector;

TopNRows::TopNRows(duckdb::Allocator& allocator, const KeyedRows& columns,
                   size_t limit, duckdb::SortKeyBoundary& boundary)
  : _allocator{allocator},
    _columns{columns},
    _limit{limit},
    _boundary{boundary},
    _input_keys{columns.KeyTypes(), columns.KeyModifiers(),
                columns.KeyRanges()},
    _keys{columns.KeyTypes(), columns.KeyModifiers(), columns.KeyRanges()},
    _next_cut{limit},
    _next_report{std::max<size_t>(limit / 16, 1)} {
  SDB_ASSERT(limit != 0);
  SDB_ASSERT(columns.Keys().size() == columns.OrderTypes().size());
  columns.Initialize(allocator, _input);
}

void TopNRows::SetKeys(KeyVectors& keys, const duckdb::DataChunk& rows) const {
  const auto columns = _columns.Keys();
  for (size_t i = 0; i < columns.size(); ++i) {
    keys.Set(i, rows.data[columns[i].column]);
  }
}

void TopNRows::Add(const duckdb::DataChunk& input,
                   const duckdb::DataChunk& orders) {
  _columns.Reference(input, orders, _input);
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
}

void TopNRows::Append(const duckdb::DataChunk& source,
                      std::span<const WordRow> added) {
  if (_rows.ColumnCount() == 0) {
    _rows.Initialize(_allocator, _columns.Types());
  }
  const size_t first = _rows.size();
  for (size_t i = 0; i < added.size(); ++i) {
    _added_sel.set_index(i, added[i].row);
    _best.push_back({added[i].word, first + i});
  }
  _rows.Append(source, _added_sel, added.size(),
               duckdb::VectorAppendMode::ALLOW_RESIZE);
  SetKeys(_keys, _rows);
  if (_best.size() >= _next_cut) {
    Cut();
  }
}

void TopNRows::Cut() {
  if (_best.size() < _limit) {
    return;
  }
  ordering::SelectRows(_best.data(), _best.size(), _limit - 1,
                       _keys.SortKeys());
  _best.resize(_limit);
  _next_cut = _limit + _limit / 8 + 1;
  const std::string last = KeyOf(_best.back());
  _boundary.Update(duckdb::string_t{last});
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
}

void TopNRows::ShareQuantiles() {
  constexpr size_t kQuantiles = 8;
  if (_limit <= kQuantiles * STANDARD_VECTOR_SIZE || _best.size() >= _limit ||
      _best.size() < _next_report) {
    return;
  }
  if (!_producer) {
    _producer = _boundary.NewProducer();
  }
  std::vector<duckdb::SortKeyBoundary::Quantile> quantiles;
  quantiles.reserve(kQuantiles);
  size_t begin = 0;
  for (size_t quantile = 1; quantile <= kQuantiles; ++quantile) {
    const size_t end = (_best.size() * quantile + kQuantiles - 1) / kQuantiles;
    ordering::SelectRows(_best.data() + begin, _best.size() - begin,
                         end - begin - 1, _keys.SortKeys());
    quantiles.push_back({KeyOf(_best[end - 1]), end});
    begin = end;
  }
  _boundary.Contribute(*_producer, std::move(quantiles), _limit);
  _next_report = 2 * _best.size();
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
  if (std::string last; _boundary.Get(last)) {
    size = PartitionIndex(0, size,
                          [&](size_t i) { return KeyOf(_best[i]) <= last; });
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
  _next_cut = _limit;
}

std::string TopNRows::KeyOf(const WordRow& row) const {
  std::string bytes;
  const auto keys = _columns.Keys();
  for (size_t i = 0; i < keys.size(); ++i) {
    const auto& column = _rows.data[keys[i].column];
    if (keys[i].is_encoded) {
      bytes += FlatVector::GetData<duckdb::string_t>(column)[row.row].AsView();
      continue;
    }
    const auto& type = column.GetType();
    const auto* const value =
      FlatVector::Validity(column).RowIsValid(row.row)
        ? FlatVector::GetData(column) +
            row.row * duckdb::GetTypeIdSize(type.InternalType())
        : nullptr;
    duckdb::CreateSortKeyHelpers::AppendSortKey(
      type, value, _columns.OrderModifiers()[i], bytes);
  }
  return bytes;
}

}  // namespace irs
