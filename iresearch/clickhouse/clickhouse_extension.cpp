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

#include "iresearch/clickhouse/clickhouse_logging.hpp"
#include "iresearch/clickhouse/clickhouse_scanner.hpp"
#include "iresearch/clickhouse/clickhouse_secrets.hpp"
#include "iresearch/clickhouse/clickhouse_storage.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/main/builtins.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/settings.hpp"

namespace duckdb {

void RegisterClickhouseScanner(BuiltinFunctions& loader) {
  loader.AddFunction(ClickHouseScanFunction(false));
  loader.AddFunction(ClickHouseScanFunction(true));
  loader.AddFunction(ClickHouseQueryFunction());
  loader.AddFunction(ClickHouseLookupFunction());
  loader.AddFunction(ClickHouseExecuteFunction());
  loader.AddFunction(ClickHouseClearCacheFunction());
  loader.AddSecretType(ClickHouseSecretType());
  loader.AddFunction(ClickHouseSecretFunction());
  loader.GetDatabaseInstance().GetLogManager().RegisterLogType(
    std::make_unique<ClickHouseQueryLogType>());
}

StorageExtension& ClickHouseStorage() {
  static ClickHouseStorageExtension storage;
  return storage;
}

void ChBinaryAsBlobSetting::OnSet(SettingCallbackInfo& info, Value&) {
  if (info.context) {
    ClearClickHouseCaches(*info.context);
  }
}

}  // namespace duckdb
