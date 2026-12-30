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

#include "server/planner/operator/write.hpp"

#include <absl/strings/str_cat.h>

#include <string>
#include <variant>

#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/planner/relation/plan.hpp"

namespace duckdb {

idx_t LogicalWrite::EstimateCardinality(ClientContext& context) {
  return return_chunk ? LogicalOperator::EstimateCardinality(context) : 1;
}

std::string LogicalWrite::GetName() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return absl::StrCat(LogicalOperator::GetName(), " #", table_index.index);
  }
#endif
  return LogicalOperator::GetName();
}

void LogicalWrite::Serialize(Serializer& serializer) const {
  LogicalOperator::Serialize(serializer);
  serializer.WriteProperty(200, "table",
                           std::string{sdb::connector::NameOf(relation)});
}

std::vector<LogicalType> LogicalWrite::RowTypes() const {
  std::vector<LogicalType> row;
  if (const auto* remote =
        std::get_if<sdb::catalog::RemoteRelation>(&relation)) {
    row.reserve(remote->object->columns.size());
    for (const auto& column : remote->object->columns) {
      row.push_back(column.type);
    }
    return row;
  }
  const auto& table = std::get<sdb::catalog::LocalRelation>(relation)
                        .object->As<sdb::catalog::TableDefinition>();
  row.reserve(table.columns.size());
  for (const auto& column : sdb::connector::RowColumns(table)) {
    row.push_back(column.type);
  }
  return row;
}

std::vector<LogicalType> LogicalWrite::TypesOfReturned(
  std::vector<LogicalType> row) const {
  if (returned.empty()) {
    return row;
  }
  std::vector<LogicalType> kept;
  kept.reserve(returned.size());
  for (const auto column : returned) {
    kept.push_back(std::move(row[column]));
  }
  return kept;
}

std::vector<ColumnBinding> LogicalWrite::BindingsOfReturned(
  idx_t row_columns) const {
  return GenerateColumnBindings(
    table_index, returned.empty() ? row_columns : returned.size());
}

}  // namespace duckdb
