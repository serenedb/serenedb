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
#include "iresearch/clickhouse/storage/clickhouse_optimizer.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/main/builtin_extensions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_context_state.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/extension/extension_loader.hpp"
#include "iresearch/planner/extension_callback.hpp"

namespace duckdb {
namespace {

class ClickHouseExtensionState final : public ClientContextState {
 public:
  bool CanRequestRebind() final { return true; }

  RebindQueryInfo OnPlanningError(ClientContext& context, SQLStatement&,
                                  ErrorData& error) final {
    if (error.Type() != ExceptionType::BINDER) {
      return RebindQueryInfo::DO_NOT_REBIND;
    }
    const auto& info = error.ExtraInfo();
    const auto subtype = info.find("error_subtype");
    if (subtype == info.end() || subtype->second != "COLUMN_NOT_FOUND") {
      return RebindQueryInfo::DO_NOT_REBIND;
    }
    ClearClickHouseCaches(context);
    return RebindQueryInfo::ATTEMPT_TO_REBIND;
  }
};

class ClickHouseExtensionCallback final : public ExtensionCallback {
 public:
  void OnConnectionOpened(ClientContext& context) final {
    context.registered_state->Insert(
      "clickhouse_extension", std::make_shared<ClickHouseExtensionState>());
  }
};

}  // namespace

void RegisterClickhouseScannerExtension(ExtensionLoader& loader) {
  loader.RegisterFunction(ClickHouseScanFunction(false));
  loader.RegisterFunction(ClickHouseScanFunction(true));
  loader.RegisterFunction(ClickHouseQueryFunction());
  loader.RegisterFunction(ClickHouseLookupFunction());
  loader.RegisterFunction(ClickHouseExecuteFunction());
  loader.RegisterFunction(ClickHouseClearCacheFunction());
  loader.RegisterSecretType(ClickHouseSecretType());
  loader.RegisterFunction(ClickHouseSecretFunction());

  auto& instance = loader.GetDatabaseInstance();
  auto& config = DBConfig::GetConfig(instance);
  StorageExtension::Register(config, "clickhouse",
                             std::make_shared<ClickHouseStorageExtension>());
  instance.GetLogManager().RegisterLogType(
    std::make_unique<ClickHouseQueryLogType>());

  config.AddExtensionOption(
    "ch_binary_as_blob",
    "Read ClickHouse String/FixedString columns as BLOB instead of VARCHAR",
    LogicalType::BOOLEAN, Value::BOOLEAN(false),
    ClearClickHouseCachesOnSetting);
  config.AddExtensionOption(
    "ch_order_pushdown",
    "Push ORDER BY and LIMIT clauses to ClickHouse (default: true)",
    LogicalType::BOOLEAN, Value::BOOLEAN(true));
  config.AddExtensionOption("ch_experimental_filter_pushdown",
                            "Whether or not to use filter pushdown",
                            LogicalType::BOOLEAN, Value::BOOLEAN(true));
  config.AddExtensionOption(
    "ch_statement_timeout_millis",
    "Maximum milliseconds a ClickHouse scan/execute query may run (0 = "
    "unlimited)",
    LogicalType::UBIGINT, Value());

  OptimizerExtension optimizer;
  optimizer.optimize_function = OptimizeClickHouse;
  OptimizerExtension::Register(config, std::move(optimizer));
  ExtensionCallback::Register(config,
                              std::make_shared<ClickHouseExtensionCallback>());
}

}  // namespace duckdb
