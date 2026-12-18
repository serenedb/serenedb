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

#include "iresearch/adbc/storage/adbc_storage.hpp"

#include <absl/strings/ascii.h>

#include "iresearch/adbc/storage/adbc_catalog.hpp"
#include "iresearch/adbc/storage/adbc_transaction.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/parsed_data/attach_info.hpp"

namespace duckdb {
namespace {

std::unique_ptr<Catalog> Attach(optional_ptr<StorageExtensionInfo>,
                                ClientContext& context, AttachedDatabase& db,
                                const std::string&, AttachInfo& info,
                                AttachOptions& options) {
  if (!Settings::Get<EnableExternalAccessSetting>(context)) {
    throw PermissionException(
      "Attaching ADBC databases is disabled through configuration");
  }
  AdbcAddress address{.uri = info.path};
  std::string delimiter = "\"\"";
  for (const auto& [key, value] : options.options) {
    const auto name = absl::AsciiStrToLower(key);
    if (name == "driver") {
      address.driver = value.ToString();
    } else if (name == "entrypoint") {
      address.entrypoint = value.ToString();
    } else if (name == "delimiter") {
      delimiter = value.ToString();
      if (delimiter.size() != 2) {
        throw InvalidInputException(
          "DELIMITER takes the two characters the database quotes names "
          "with, such as \"\" or []");
      }
    } else {
      address.options.emplace_back(name, value.ToString());
    }
  }
  Value pool_size;
  context.TryGetCurrentSetting("adbc_connection_pool_size", pool_size);
  return std::make_unique<AdbcCatalog>(
    db, OpenAdbcSource(context, std::move(address)), info.path,
    std::move(delimiter),
    pool_size.IsNull() ? 0 : pool_size.GetValue<uint64_t>());
}

std::unique_ptr<TransactionManager> CreateTransactionManager(
  optional_ptr<StorageExtensionInfo>, AttachedDatabase& db, Catalog&) {
  return std::make_unique<AdbcTransactionManager>(db);
}

}  // namespace

AdbcStorageExtension::AdbcStorageExtension() {
  attach = Attach;
  create_transaction_manager = CreateTransactionManager;
}

}  // namespace duckdb
