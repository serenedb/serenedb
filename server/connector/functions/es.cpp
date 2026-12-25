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

#include "connector/functions/es.h"

#include <iresearch/main/database_manager.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "connector/functions/es_common.h"

namespace sdb::connector {

duckdb::optional_ptr<duckdb::TableCatalogEntry> FindEsTable(
  duckdb::AclMode use, duckdb::CatalogEntryRetriever& retriever,
  std::string_view index) {
  auto entry = retriever.GetEntry(
    use,
    duckdb::EntryLookupInfo{
      duckdb::CatalogType::TABLE_ENTRY,
      duckdb::QualifiedName{
        duckdb::DatabaseManager::GetDefaultDatabase(retriever.GetContext()),
        duckdb::Identifier{kEsSchema}, duckdb::Identifier{index}}},
    duckdb::OnEntryNotFound::RETURN_NULL);
  if (!entry || entry->type != duckdb::CatalogType::TABLE_ENTRY) {
    return nullptr;
  }
  return &entry->Cast<duckdb::TableCatalogEntry>();
}

std::unique_ptr<duckdb::FunctionData> BindEsIndexArgs(
  duckdb::TableFunctionBindInput& input) {
  auto data = std::make_unique<EsIndexBindData>();
  if (input.inputs[0].IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("index name cannot be NULL"));
  }
  data->index = input.inputs[0].GetValue<std::string>();
  if (input.inputs.size() >= 2 && !input.inputs[1].IsNull()) {
    data->body = input.inputs[1].GetValue<std::string>();
  }
  return data;
}

void RegisterEsFunctions(duckdb::DatabaseInstance& db) {
  duckdb::BuiltinFunctions loader{db};
  RegisterEsIndexFunctions(loader);
  RegisterEsAliases(loader);
  RegisterEsKeyword(loader);
  RegisterEsGeo(loader);
  RegisterEsVector(loader);
  RegisterEsIp(loader);
  RegisterEsAsciiFold(loader);
  RegisterEsDoc(loader);
  RegisterEsBulk(loader);
  RegisterEsActions(loader);
  RegisterEsUpdate(loader);
}

}  // namespace sdb::connector
