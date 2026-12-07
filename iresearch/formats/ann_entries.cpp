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

#include "iresearch/formats/ann_entries.hpp"

#include <algorithm>
#include <duckdb/common/vector/flat_vector.hpp>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {
namespace {

constexpr uint64_t kMaxEntries = doc_limits::eof() - doc_limits::min();

void CheckLimit(uint64_t count) {
  if (count >= kMaxEntries) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("A segment of a vector index holds at most ",
                            kMaxEntries, " vectors"));
  }
}

void ScanAll(const ColumnReader& column, ReadContext& ctx, uint64_t rows,
             auto scan, auto visit) {
  ColumnReader::VectorScratch scratch{duckdb::LogicalType::UBIGINT};
  auto state = column.InitScan(ctx);
  for (uint64_t row = 0; row < rows;) {
    const auto want = static_cast<duckdb::idx_t>(
      std::min<uint64_t>(STANDARD_VECTOR_SIZE, rows - row));
    auto& out = scratch.Reset();
    const auto got = scan(state, out, want);
    SDB_ENSURE(got != 0 && got <= want, "list column: corrupted list codes");
    const auto* data = duckdb::FlatVector::GetData<uint64_t>(out);
    const auto& validity = duckdb::FlatVector::Validity(out);
    for (duckdb::idx_t i = 0; i < got; ++i) {
      visit(row + i, data[i], validity.RowIsValid(i));
    }
    row += got;
  }
}

}  // namespace

AnnEntries::AnnEntries(const ColumnReader& list, ReadContext& ctx) {
  const auto& ends = ListEndsColumn(list);
  const uint64_t lists = ends.RowCount();
  const uint64_t rows = list.RowCount();
  CheckLimit(lists);
  CheckLimit(rows);
  const auto none = static_cast<uint32_t>(lists);

  _list_first.assign(lists + 2, 0);
  ScanAll(
    ends, ctx, lists,
    [&](ColumnReader::ScanState& s, duckdb::Vector& out, duckdb::idx_t count) {
      return ends.ScanCount(s, out, count, 0);
    },
    [&](uint64_t k, uint64_t end, bool) {
      CheckLimit(end);
      SDB_ENSURE(end >= _list_first[k], "list column: corrupted list ends");
      _list_first[k + 1] = static_cast<uint32_t>(end);
    });
  _list_first[lists + 1] = _list_first[lists];

  _row_list.resize(rows);
  _rows_first.assign(lists + 2, 0);
  ScanAll(
    list, ctx, rows,
    [&](ColumnReader::ScanState& s, duckdb::Vector& out, duckdb::idx_t count) {
      return ScanListCodes(list, s, out, count);
    },
    [&](uint64_t row, uint64_t code, bool valid) {
      if (!valid) {
        _row_list[row] = none;
        return;
      }
      SDB_ENSURE(code < lists, "list column: corrupted list codes");
      _row_list[row] = static_cast<uint32_t>(code);
      ++_rows_first[code + 1];
    });

  for (size_t k = 1; k < _rows_first.size(); ++k) {
    _rows_first[k] += _rows_first[k - 1];
  }
  _rows.resize(_rows_first[lists]);
  std::vector<uint32_t> next{_rows_first.begin(), _rows_first.end() - 1};
  for (uint32_t row = 0; row < rows; ++row) {
    if (const auto code = _row_list[row]; code != none) {
      _rows[next[code]++] = row;
    }
  }
}

}  // namespace irs
