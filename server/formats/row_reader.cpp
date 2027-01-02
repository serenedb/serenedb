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

#include "server/formats/row_reader.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <exception>
#include <numeric>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/values/input_error.hpp"

namespace duckdb {
namespace {

std::span<const uint32_t> FirstRows(idx_t count) {
  static constexpr auto kRows = [] {
    std::array<uint32_t, STANDARD_VECTOR_SIZE> rows;
    std::iota(rows.begin(), rows.end(), 0);
    return rows;
  }();
  SDB_ASSERT(count <= kRows.size());
  return std::span{kRows}.first(count);
}

std::span<const uint32_t> RowsOf(const SelectionVector* selected, idx_t count) {
  return selected ? std::span<const uint32_t>{selected->data(), count}
                  : FirstRows(count);
}

}  // namespace

RowScan::RowScan(std::string_view path, const TableFunctionInitInput& input)
  : _path{path}, _filters{input.filters.get()} {
  const auto& file = TableFunctionFileInitInput::Get(input);
  for (const auto id : input.column_ids) {
    _columns.push_back(file.VirtualColumn(id) == kRowNumber ? kRowNumber : id);
  }
}

RowReader::RowReader(ClientContext& context, const RowScan& scan)
  : _scan{scan} {
  _filters.Initialize(context, scan.Filters());
}

template<typename Read>
void RowReader::InFile(Read&& read) const {
  try {
    read();
  } catch (const irs::SqlException& failed) {
    if (absl::StrContains(failed.Message(), _scan.Path())) {
      throw;
    }
    irs::pg::ThrowInContext(std::current_exception(),
                            absl::StrCat("file \"", _scan.Path(), "\""));
  }
}

void RowReader::DecodeAll(DataChunk& output, std::span<const uint32_t> rows,
                          idx_t offset) {
  for (idx_t column = 0; !rows.empty() && column != output.ColumnCount();
       ++column) {
    Decode(output.data[column], _scan.Columns()[column], rows, offset);
  }
}

idx_t RowReader::Write(DataChunk& output, idx_t count) {
  if (_filters.Empty()) {
    DecodeAll(output, FirstRows(count), 0);
    return count;
  }
  const auto kept = _filters.Scan(
    output, count,
    [&](idx_t column, const SelectionVector* selected, idx_t rows) {
      Decode(output.data[column], _scan.Columns()[column],
             RowsOf(selected, rows), 0);
    });
  const auto rows = RowsOf(kept == count ? nullptr : &_filters.Rows(), kept);
  for (idx_t column = 0; kept != 0 && column != output.ColumnCount();
       ++column) {
    if (!_filters.Filters(column)) {
      Decode(output.data[column], _scan.Columns()[column], rows, 0);
    }
  }
  return kept;
}

void RowReader::Scan(TableFunctionInput& input, DataChunk& output) {
  InFile([&] {
    _filters.UseOrder(input.filter_order);
    idx_t kept = 0;
    while (kept == 0) {
      const auto count = LoadNext();
      if (count == 0) {
        break;
      }
      output.Reset();
      kept = Write(output, count);
    }
    output.SetChildCardinality(kept);
  });
}

void RowReader::Lookup(TableFunctionInput& input, DataChunk& output) {
  InFile([&] {
    _filters.UseOrder(input.filter_order);
    idx_t found = 0;
    for (size_t done = 0; done != input.pk_lookups.size();) {
      _existing.clear();
      const auto taken = LoadRows(input.pk_lookups.subspan(done), _existing);
      DecodeAll(output, FirstRows(_existing.size()), found);
      for (const auto at : _existing) {
        input.pk_survivors[found++] = done + at;
      }
      done += taken;
    }
    output.SetChildCardinality(found);
    if (_filters.Empty() || found == 0) {
      return;
    }
    const auto kept = _filters.Scan(output, found);
    if (kept != found) {
      _filters.SliceRest(output, kept);
      _filters.Remap(input.pk_survivors, kept);
      output.SetChildCardinality(kept);
    }
  });
}

TableFunction RowReaderFunction(const char* name, table_function_bind_t bind,
                                table_function_init_global_t start) {
  TableFunction function{
    name,
    FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
    [](ClientContext&, TableFunctionInput& input, DataChunk& output) {
      downCast<RowReader>(*input.local_state).Scan(input, output);
    },
    bind,
    start,
    [](ExecutionContext& context, TableFunctionInitInput&,
       GlobalTableFunctionState* global) {
      return downCast<RowScan>(*global).NewReader(context.client);
    }};
  function.table_scan_progress = [](ClientContext&, const FunctionData*,
                                    const GlobalTableFunctionState* state) {
    return downCast<RowScan>(*state).Progress();
  };
  function.get_virtual_columns = MultiFileReader::FileRowNumberColumns;
  function.projection_pushdown = true;
  function.filter_pushdown = true;
  function.filter_prune = true;
  function.pushdown_expression = [](ClientContext&, const LogicalGet&,
                                    Expression&) { return true; };
  return function;
}

TableFunctionMultiFileSettings RowReaderSettings(const char* reader_type) {
  TableFunctionMultiFileSettings settings;
  settings.reader_type = reader_type;
  settings.claim_batch = [](ClientContext&, TableFunctionInput& input) {
    return downCast<RowReader>(*input.local_state).Claim();
  };
  settings.lookup = [](ClientContext&, TableFunctionInput& input,
                       DataChunk& output) {
    downCast<RowReader>(*input.local_state).Lookup(input, output);
  };
  settings.row_storage = true;
  settings.row_id_names = {"file_index", "file_row_number"};
  return settings;
}

}  // namespace duckdb
