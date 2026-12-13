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

#include "connector/duckdb_storage_extension.h"

#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/builtins.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/parser/parsed_data/attach_info.hpp>
#include <iresearch/planner/planner_pass.hpp>
#include <iresearch/storage/storage_extension.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <vector>

#include "catalog/boot.h"
#include "catalog/catalog.h"
#include "catalog/foreign_database.h"
#include "connector/optimizer/iresearch_plan.h"
#include "connector/optimizer/wrap_unsupported_types.h"
#include "pg/catalog/functions/functions.h"
#include "search/store.h"

namespace sdb::connector {
namespace {

duckdb::unique_ptr<duckdb::Catalog> AttachSereneDB(
  duckdb::optional_ptr<duckdb::StorageExtensionInfo>,
  duckdb::ClientContext& context, duckdb::AttachedDatabase& db,
  const duckdb::string&, duckdb::AttachInfo& info,
  duckdb::AttachOptions& options) {
  if (options.access_mode != duckdb::AccessMode::READ_ONLY) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("cannot attach \"", info.path,
              "\" as a SereneDB database: a SereneDB database is created "
              "with CREATE DATABASE"),
      ERR_HINT(
        "Attach the server directory of another server with READ_ONLY."));
  }
  return catalog::AttachForeignDatabase(context, db, info, options);
}

}  // namespace

std::vector<std::shared_ptr<search::Store>> InvertedStorages(
  duckdb::AttachedDatabase& db) {
  std::vector<std::shared_ptr<search::Store>> storages;
  catalog::ForEachSearchStorage(
    db.GetCatalog().Cast<catalog::SereneDBCatalog>(),
    [](catalog::SearchTableEntry&) {},
    [&](catalog::InvertedIndexEntry& index) {
      storages.push_back(index.Storage());
    });
  return storages;
}

}  // namespace sdb::connector

duckdb::StorageExtension& duckdb::SereneDBStorage() {
  static auto storage = [] {
    duckdb::StorageExtension result;
    result.attach = sdb::connector::AttachSereneDB;
    result.create_transaction_manager = sdb::catalog::CreateTransactionManager;
    return result;
  }();
  return storage;
}

void duckdb::WrapVariantResults(duckdb::PlannerPassInput& input,
                                duckdb::BoundStatement& statement) {
  sdb::optimizer::WrapVariantOutputs(input, statement);
}

duckdb::GetSQLValueFunctionReturnType duckdb::BindSystemUser(
  duckdb::PlannerPassInput& input, const std::string& column_name,
  duckdb::unique_ptr<duckdb::ParsedExpression>& result) {
  return sdb::pg::SystemUserValueFunction(input, column_name, result);
}
