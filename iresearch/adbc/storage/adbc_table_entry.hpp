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

#include <memory>

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"

namespace duckdb {

class AdbcTableEntry final : public TableCatalogEntry {
 public:
  AdbcTableEntry(Catalog& catalog, SchemaCatalogEntry& schema,
                 CreateTableInfo& info);

  const ColumnList& GetColumns() const final { return _columns; }
  std::unique_ptr<BaseStatistics> GetStatistics(ClientContext& context,
                                                column_t column) final;
  TableFunction GetScanFunction(ClientContext& context,
                                std::unique_ptr<FunctionData>& bind_data) final;
  TableStorageInfo GetStorageInfo(ClientContext& context) final;

 private:
  ColumnList _columns;
};

}  // namespace duckdb
