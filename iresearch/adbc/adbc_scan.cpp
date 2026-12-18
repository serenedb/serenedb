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

#include "iresearch/adbc/adbc_scan.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>

#include <algorithm>

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

constexpr idx_t kVirtual = DConstants::INVALID_INDEX;

struct TableScanState final : GlobalTableFunctionState {
  idx_t MaxThreads() const final { return 1; }

  std::unique_ptr<AdbcStream> stream;
  ArrowSchemaWrapper schema;
  ArrowTableSchema table;
  std::unique_ptr<ArrowScanLocalState> local;
  DataChunk raw;
  // The column of raw each output column comes from, kVirtual for a column
  // the table does not have.
  std::vector<idx_t> sources;
  idx_t row = 0;
};

std::unique_ptr<GlobalTableFunctionState> InitTableScan(
  ClientContext& context, TableFunctionInitInput& input) {
  const auto& data = input.bind_data->Cast<AdbcTableScanData>();
  auto state = std::make_unique<TableScanState>();
  std::string columns;
  idx_t count = 0;
  for (const auto id : input.column_ids) {
    if (IsVirtualColumn(id)) {
      state->sources.push_back(kVirtual);
      continue;
    }
    absl::StrAppend(&columns, columns.empty() ? "" : ", ",
                    AdbcQuote(data.names[id], data.delimiter));
    state->sources.push_back(count++);
  }
  state->stream = std::make_unique<AdbcStream>(
    data.pool->Acquire(),
    absl::StrCat("SELECT ", count == 0 ? "1" : columns, " FROM ", data.table));
  state->stream->Schema(state->schema.arrow_schema);
  ArrowTableFunction::PopulateArrowTableSchema(context, state->table,
                                               state->schema.arrow_schema);
  if (count != 0 && state->table.GetTypes().size() != count) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FDW_ERROR),
      ERR_MSG("the ADBC driver returned ", state->table.GetTypes().size(),
              " columns of ", data.table, ", ", count, " were asked for"));
  }
  state->raw.Initialize(Allocator::Get(context), state->table.GetTypes());
  state->local = std::make_unique<ArrowScanLocalState>(
    std::make_unique<ArrowArrayWrapper>(), context);
  return state;
}

void TableScan(ClientContext& context, TableFunctionInput& input,
               DataChunk& output) {
  auto& state = input.global_state->Cast<TableScanState>();
  auto& local = *state.local;
  while (local.chunk_offset >=
         static_cast<idx_t>(local.chunk->arrow_array.length)) {
    auto next = state.stream->GetNextChunk();
    if (!next->arrow_array.release) {
      return;
    }
    local.Reset();
    local.chunk = std::move(next);
  }
  const auto count = std::min<idx_t>(
    STANDARD_VECTOR_SIZE, local.chunk->arrow_array.length - local.chunk_offset);
  output.SetChildCardinality(count);
  state.raw.Reset();
  state.raw.SetChildCardinality(count);
  ArrowTableFunction::ArrowToDuckDB(local, state.table.GetColumns(), state.raw);
  for (idx_t i = 0; i < output.ColumnCount(); ++i) {
    auto& target = output.data[i];
    const auto source = state.sources[i];
    if (source == kVirtual) {
      if (target.GetType().id() == LogicalTypeId::BIGINT) {
        target.Sequence(static_cast<int64_t>(state.row), 1, count);
      }
    } else if (state.raw.data[source].GetType() == target.GetType()) {
      target.Reference(state.raw.data[source]);
    } else {
      VectorOperations::Cast(context, state.raw.data[source], target, count);
    }
  }
  state.row += count;
  local.chunk_offset += count;
}

}  // namespace

std::string AdbcQuote(std::string_view identifier, std::string_view delimiter) {
  SDB_ASSERT(delimiter.size() == 2);
  const auto close = delimiter.substr(1);
  return absl::StrCat(
    delimiter.substr(0, 1),
    absl::StrReplaceAll(identifier, {{close, absl::StrCat(close, close)}}),
    close);
}

AdbcScanFactory::AdbcScanFactory(std::shared_ptr<AdbcPool> pool,
                                 std::string query)
  : _pool{std::move(pool)}, _query{std::move(query)} {}

void AdbcScanFactory::GetSchema(ArrowSchema& schema) {
  {
    auto session = _pool->Acquire();
    AdbcQuery query{*session};
    query.SetSql(_query);
    if (query.Describe(schema)) {
      return;
    }
  }
  _described = std::make_unique<AdbcStream>(_pool->Acquire(), _query);
  _described->Schema(schema);
}

std::unique_ptr<ArrowArrayStreamWrapper> AdbcScanFactory::ProduceStream(
  ArrowStreamParameters&) {
  if (_described) {
    return std::move(_described);
  }
  return std::make_unique<AdbcStream>(_pool->Acquire(), _query);
}

std::unique_ptr<ArrowScanFunctionData> BindAdbcScan(
  ClientContext& context, std::shared_ptr<AdbcScanFactory> factory) {
  auto data = std::make_unique<ArrowScanFunctionData>(std::move(factory));
  data->factory->GetSchema(data->schema_root.arrow_schema);
  ArrowTableFunction::PopulateArrowTableSchema(context, data->arrow_table,
                                               data->schema_root.arrow_schema);
  data->all_types = data->arrow_table.GetTypes();
  if (data->all_types.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                    ERR_MSG("the query returns no columns"));
  }
  return data;
}

TableFunction AdbcTableScanFunction() {
  TableFunction function{
    Identifier{"adbc_scan"}, {}, TableScan, nullptr, InitTableScan};
  function.projection_pushdown = true;
  function.filter_pushdown = false;
  return function;
}

}  // namespace duckdb
