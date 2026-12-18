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

#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/adbc/storage/adbc_table_entry.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

class AdbcSchemaEntry final : public SchemaCatalogEntry {
 public:
  AdbcSchemaEntry(Catalog& catalog, CreateSchemaInfo& info);

  optional_ptr<CatalogEntry> CreateTable(CatalogTransaction transaction,
                                         BoundCreateTableInfo& info) final;
  optional_ptr<CatalogEntry> CreateFunction(CatalogTransaction transaction,
                                            CreateFunctionInfo& info) final;
  optional_ptr<CatalogEntry> CreateIndex(CatalogTransaction transaction,
                                         CreateIndexInfo& info,
                                         TableCatalogEntry& table) final;
  optional_ptr<CatalogEntry> CreateView(CatalogTransaction transaction,
                                        CreateViewInfo& info) final;
  optional_ptr<CatalogEntry> CreateSequence(CatalogTransaction transaction,
                                            CreateSequenceInfo& info) final;
  optional_ptr<CatalogEntry> CreateTableFunction(
    CatalogTransaction transaction, CreateTableFunctionInfo& info) final;
  optional_ptr<CatalogEntry> CreateCopyFunction(
    CatalogTransaction transaction, CreateCopyFunctionInfo& info) final;
  optional_ptr<CatalogEntry> CreatePragmaFunction(
    CatalogTransaction transaction, CreatePragmaFunctionInfo& info) final;
  optional_ptr<CatalogEntry> CreateCollation(CatalogTransaction transaction,
                                             CreateCollationInfo& info) final;
  optional_ptr<CatalogEntry> CreateType(CatalogTransaction transaction,
                                        CreateTypeInfo& info) final;
  void Alter(CatalogTransaction transaction, AlterInfo& info) final;
  void Scan(ClientContext& context, CatalogType type,
            const std::function<void(CatalogEntry&)>& callback) final;
  void Scan(CatalogType type,
            const std::function<void(CatalogEntry&)>& callback) final;
  void DropEntry(ClientContext& context, DropInfo& info) final;
  optional_ptr<CatalogEntry> LookupEntry(
    CatalogTransaction transaction, const EntryLookupInfo& lookup_info) final;

  void ClearCache();
  // Forgets a table whose columns a statement changed.
  void Retire(std::string_view name);
  // Records a table a statement here created, with the columns it was
  // created with: a driver that types a column by its values cannot tell
  // them for a table that is still empty.
  AdbcTableEntry& Remember(std::string_view name,
                           const std::vector<std::string>& names,
                           const std::vector<LogicalType>& types);

 private:
  // The entry of a table the other database has, null when it has none.
  AdbcTableEntry* Table(ClientContext& context, std::string_view name);

  absl::Mutex _mutex;
  irs::containers::NodeHashMap<std::string, std::unique_ptr<AdbcTableEntry>>
    _tables ABSL_GUARDED_BY(_mutex);
  std::vector<std::unique_ptr<AdbcTableEntry>> _retired ABSL_GUARDED_BY(_mutex);
};

}  // namespace duckdb
