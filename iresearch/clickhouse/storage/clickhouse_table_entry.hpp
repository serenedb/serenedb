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

#pragma once

#include <absl/synchronization/mutex.h>

#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/clickhouse/clickhouse_connection.hpp>
#include <iresearch/clickhouse/clickhouse_scanner.hpp>
#include <iresearch/clickhouse/clickhouse_types.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <string>
#include <string_view>

namespace duckdb {

class ClickHouseTableEntry final : public TableCatalogEntry {
 public:
  ClickHouseTableEntry(Catalog& catalog, SchemaCatalogEntry& schema,
                       CreateTableInfo& info, ClickHouseColumns columns);

  const ColumnList& GetColumns() const final { return _columns; }
  std::unique_ptr<BaseStatistics> GetStatistics(ClientContext& context,
                                                column_t column) final;
  TableFunction GetScanFunction(ClientContext& context,
                                std::unique_ptr<FunctionData>& bind_data) final;
  TableStorageInfo GetStorageInfo(ClientContext& context) final;

  const ClickHouseConnectionParams& Params() const;
  const std::string& Database() const noexcept { return _database; }
  const std::string& Table() const { return name.GetIdentifierName(); }
  const ClickHouseColumns& Columns() const noexcept { return _clickhouse; }
  std::string RowIdColumn() const;
  std::string QualifiedName() const;
  void CheckRows(ClientContext& context, std::string_view key,
                 std::string_view ids, idx_t distinct,
                 std::span<const PhysicalIndex> written,
                 std::string_view op) const;

 private:
  std::string _database;
  ColumnList _columns;
  ClickHouseColumns _clickhouse;
  absl::Mutex _mutex;
  bool _counted ABSL_GUARDED_BY(_mutex) = false;
  ClickHouseTableStats _stats ABSL_GUARDED_BY(_mutex);
};

}  // namespace duckdb
