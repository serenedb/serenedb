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

#include "server/planner/operator/column_data_get.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/parser/tableref/column_data.hpp"

namespace duckdb {

static std::vector<column_t> GenerateColumnDataColumnIds(idx_t column_count) {
  std::vector<column_t> column_ids;
  column_ids.reserve(column_count);
  for (idx_t i = 0; i < column_count; i++) {
    column_ids.push_back(i);
  }
  return column_ids;
}

LogicalColumnDataGet::LogicalColumnDataGet(
  TableIndex table_index, std::vector<LogicalType> types,
  std::unique_ptr<ColumnDataCollection> collection)
  : LogicalColumnDataGet(
      table_index, std::move(types),
      std::shared_ptr<ColumnDataCollection>(std::move(collection))) {}

LogicalColumnDataGet::LogicalColumnDataGet(
  TableIndex table_index, std::vector<LogicalType> types,
  optionally_owned_ptr<ColumnDataCollection> collection_p)
  : LogicalOperator(LogicalOperatorType::LOGICAL_CHUNK_GET),
    table_index(table_index),
    collection(std::move(collection_p)) {
  D_ASSERT(!types.empty());
  chunk_types = std::move(types);
  SetColumnIds(GenerateColumnDataColumnIds(chunk_types.size()));
}

void LogicalColumnDataGet::SetColumnIds(std::vector<column_t> column_ids_p) {
  for (auto column_id : column_ids_p) {
    if (column_id >= chunk_types.size()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("LogicalColumnDataGet column id ", column_id,
                " is out of bounds for ", chunk_types.size(), " chunk types"));
    }
  }
  column_ids = std::move(column_ids_p);
  ResolveTypes();
}

const std::vector<column_t>& LogicalColumnDataGet::GetColumnIds() const {
  return column_ids;
}

std::vector<ColumnBinding> LogicalColumnDataGet::GetColumnBindings() {
  return GenerateColumnBindings(table_index, column_ids.size());
}

std::vector<TableIndex> LogicalColumnDataGet::GetTableIndex() const {
  return std::vector<TableIndex>{table_index};
}

std::string LogicalColumnDataGet::GetName() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return absl::StrCat(LogicalOperator::GetName(), " #", table_index.index);
  }
#endif
  return LogicalOperator::GetName();
}

void LogicalColumnDataGet::Serialize(Serializer& serializer) const {
  LogicalOperator::Serialize(serializer);
  serializer.WritePropertyWithDefault<TableIndex>(200, "table_index",
                                                  table_index);
  serializer.WritePropertyWithDefault<std::vector<LogicalType>>(
    201, "chunk_types", chunk_types);
  serializer
    .WritePropertyWithDefault<optionally_owned_ptr<ColumnDataCollection>>(
      202, "collection", collection);
  serializer.WritePropertyWithDefault<std::vector<column_t>>(
    203, "column_ids", column_ids,
    GenerateColumnDataColumnIds(chunk_types.size()));
}

std::unique_ptr<LogicalOperator> LogicalColumnDataGet::Copy() const {
  auto copy = std::make_unique<LogicalColumnDataGet>(
    table_index, chunk_types, CopyCollection(collection));
  copy->SetColumnIds(column_ids);
  return copy;
}

}  // namespace duckdb
