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

#include "iresearch/planner/operator/logical_write.hpp"

#include <absl/strings/str_cat.h>

#include <string>
#include <variant>

#include "catalog/definition.hpp"
#include "connector/relation_plan.hpp"
#include "connector/table_columns.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/main/config.hpp"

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

const LogicalType& LogicalWrite::ColumnType(column_t column) const {
  if (const auto* remote =
        std::get_if<sdb::catalog::RemoteRelation>(&relation)) {
    return remote->object->columns[column].type;
  }
  return std::get<sdb::catalog::LocalRelation>(relation)
    .object->As<sdb::catalog::TableDefinition>()
    .columns[column]
    .type;
}

std::vector<ColumnIndex> LogicalWrite::RowColumns() const {
  std::vector<ColumnIndex> row;
  if (const auto* remote =
        std::get_if<sdb::catalog::RemoteRelation>(&relation)) {
    row.reserve(remote->object->columns.size());
    for (idx_t i = 0; i != remote->object->columns.size(); ++i) {
      row.emplace_back(i);
    }
    return row;
  }
  const auto& table = std::get<sdb::catalog::LocalRelation>(relation)
                        .object->As<sdb::catalog::TableDefinition>();
  row.reserve(table.columns.size());
  for (const auto& column : sdb::connector::RowColumns(table)) {
    row.emplace_back(static_cast<idx_t>(&column - table.columns.data()));
  }
  return row;
}

std::vector<LogicalType> LogicalWrite::RowTypes() const {
  std::vector<LogicalType> row;
  for (const auto& column : RowColumns()) {
    row.push_back(ColumnType(column.GetPrimaryIndex()));
  }
  return row;
}

}  // namespace duckdb
