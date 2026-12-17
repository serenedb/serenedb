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

#include "iresearch/clickhouse/clickhouse_storage.hpp"

#include <absl/strings/ascii.h>

#include <optional>

#include "iresearch/catalog/catalog_transaction.hpp"
#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"
#include "iresearch/clickhouse/storage/clickhouse_transaction.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/parsed_data/attach_info.hpp"

namespace duckdb {
namespace {

std::unique_ptr<SecretEntry> FindSecret(ClientContext& context,
                                        const std::string& name) {
  auto& manager = SecretManager::Get(context);
  auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
  if (auto secret = manager.GetSecretByName(
        transaction, name.empty() ? "__default_clickhouse" : name)) {
    return secret;
  }
  if (auto secret = manager.GetSecretByName(
        transaction, name.empty() ? "__default_clickhouse" : name,
        "local_file")) {
    return secret;
  }
  if (!name.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("Secret with name \"", name, "\" not found"));
  }
  return nullptr;
}

std::unique_ptr<Catalog> Attach(optional_ptr<StorageExtensionInfo>,
                                ClientContext& context, AttachedDatabase& db,
                                const std::string&, AttachInfo& info,
                                AttachOptions& options) {
  if (!Settings::Get<EnableExternalAccessSetting>(context)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG(
        "Attaching ClickHouse databases is disabled through configuration"));
  }
  std::string secret;
  std::optional<std::string> database;
  std::optional<bool> secure;
  for (const auto& [key, value] : options.options) {
    const auto name = absl::AsciiStrToLower(key);
    if (name == "secret") {
      secret = value.ToString();
    } else if (name == "database" || name == "dbname") {
      database = value.ToString();
    } else if (name == "secure") {
      secure = value.GetValue<bool>();
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FDW_INVALID_OPTION_NAME),
        ERR_MSG("Unrecognized option for ClickHouse attach: ", key));
    }
  }
  ClickHouseConnectionParams params;
  if (const auto entry = FindSecret(context, secret)) {
    const auto& values = entry->secret->Cast<KeyValueSecret>();
    if (const auto uri = values.TryGetValue("uri"); !uri.IsNull()) {
      params = ClickHouseConnectionParams::Parse(uri.ToString());
    } else {
      for (const auto& [key, value] : values.secret_map) {
        params.Set(key.GetIdentifierName(), value.ToString());
      }
    }
  }
  params.Apply(info.path);
  if (database) {
    params.database = *database;
  }
  if (secure) {
    params.secure = *secure;
  }
  try {
    ClickHouseExecute(&context, params,
                      {.op = "connecting", .sql = "SELECT version()"});
  } catch (const std::exception& e) {
    const ErrorData error{e};
    if (Exception::IsSystemError(error.Code())) {
      throw;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION),
      ERR_MSG("Failed to connect to ClickHouse at ", params.host, ":",
              params.Port(), ": ", e.what()));
  }
  return std::make_unique<ClickHouseCatalog>(db, std::move(params));
}

std::unique_ptr<TransactionManager> CreateTransactionManager(
  optional_ptr<StorageExtensionInfo>, AttachedDatabase& db, Catalog&) {
  return std::make_unique<ClickHouseTransactionManager>(db);
}

}  // namespace

ClickHouseStorageExtension::ClickHouseStorageExtension() {
  attach = Attach;
  create_transaction_manager = CreateTransactionManager;
}

}  // namespace duckdb
