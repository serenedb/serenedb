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

#include "iresearch/adbc/storage/adbc_table_entry.hpp"

#include "iresearch/adbc/adbc_scan.hpp"
#include "iresearch/adbc/storage/adbc_catalog.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/table_storage_info.hpp"

namespace duckdb {

AdbcTableEntry::AdbcTableEntry(Catalog& catalog, SchemaCatalogEntry& schema,
                               CreateTableInfo& info)
  : TableCatalogEntry{catalog, schema, info},
    _columns{std::move(info.columns)} {}

std::unique_ptr<BaseStatistics> AdbcTableEntry::GetStatistics(ClientContext&,
                                                              column_t) {
  return nullptr;
}

TableFunction AdbcTableEntry::GetScanFunction(
  ClientContext&, std::unique_ptr<FunctionData>& bind_data) {
  auto& adbc = catalog.Cast<AdbcCatalog>();
  auto data = std::make_unique<AdbcTableScanData>();
  data->pool = adbc.Pool();
  data->table = adbc.RemoteName(ParentSchemaName().GetIdentifierName(),
                                name.GetIdentifierName());
  data->delimiter = adbc.Delimiter();
  for (const auto& column : _columns.Logical()) {
    data->names.push_back(column.Name().GetIdentifierName());
    data->types.push_back(column.Type());
  }
  bind_data = std::move(data);
  return AdbcTableScanFunction();
}

TableStorageInfo AdbcTableEntry::GetStorageInfo(ClientContext&) {
  TableStorageInfo result;
  result.cardinality = 0;
  return result;
}

}  // namespace duckdb
