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

#include <absl/strings/ascii.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/enum_util.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/logging/log_storage.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/logging/logging.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

struct LogScan final : GlobalTableFunctionState {
  LogScan(ClientContext& context, LoggingTargetTable table) {
    auto& logs = LogManager::Get(context);
    if (!logs.CanScan(table)) {
      return;
    }
    storage = logs.GetLogStorage();
    scan = storage->CreateScanState(table);
    storage->InitializeScan(*scan);
    total = storage->GetScanRowCount(table);
  }

  std::shared_ptr<LogStorage> storage;
  std::unique_ptr<LogStorageScanState> scan;
  optional_idx total;
  std::atomic<idx_t> scanned{0};
};

template<LoggingTargetTable Table>
std::unique_ptr<GlobalTableFunctionState> InitLogScan(ClientContext& context,
                                                      TableFunctionInitInput&) {
  return std::make_unique<LogScan>(context, Table);
}

void ScanLogs(ClientContext&, TableFunctionInput& input, DataChunk& output) {
  auto& state = input.global_state->Cast<LogScan>();
  if (state.storage) {
    state.storage->Scan(*state.scan, output);
    state.scanned.fetch_add(output.size(), std::memory_order_relaxed);
  }
}

double LogProgress(ClientContext&, const FunctionData*,
                   const GlobalTableFunctionState* global_state) {
  const auto& state = global_state->Cast<LogScan>();
  if (!state.storage || (state.total.IsValid() && state.total == 0)) {
    return 100.0;
  }
  if (!state.total.IsValid()) {
    return -1;
  }
  return std::min(
    100.0, 100.0 *
             static_cast<double>(state.scanned.load(std::memory_order_relaxed)) /
             static_cast<double>(state.total.GetIndex()));
}

std::unique_ptr<FunctionData> BindLogs(ClientContext&, TableFunctionBindInput&,
                                       std::vector<LogicalType>& types,
                                       std::vector<Identifier>& names) {
  names = {"context_id", "timestamp", "type", "log_level", "message"};
  types = {LogicalType::UBIGINT, LogicalType::TIMESTAMP_TZ,
           LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR};
  return nullptr;
}

std::unique_ptr<FunctionData> BindLogContexts(ClientContext&,
                                              TableFunctionBindInput&,
                                              std::vector<LogicalType>& types,
                                              std::vector<Identifier>& names) {
  names = {"context_id",     "scope",    "connection_id",
           "transaction_id", "query_id", "thread_id"};
  types = {LogicalType::UBIGINT, LogicalType::VARCHAR, LogicalType::UBIGINT,
           LogicalType::UBIGINT, LogicalType::UBIGINT, LogicalType::UBIGINT};
  return nullptr;
}

std::unique_ptr<TableRef> ReplaceLogs(ClientContext& context,
                                      TableFunctionBindInput& input) {
  const auto storage = LogManager::Get(context).GetLogStorage();
  const auto option = input.named_parameters.find("denormalized_table");
  const bool denormalized = option != input.named_parameters.end();
  if (denormalized && option->second.IsNull()) {
    throw InvalidInputException("denormalized_table cannot be NULL");
  }
  if (!denormalized || !option->second.GetValue<bool>()) {
    return storage->BindReplace(context, input, LoggingTargetTable::LOG_ENTRIES);
  }
  if (auto all =
        storage->BindReplace(context, input, LoggingTargetTable::ALL_LOGS)) {
    return all;
  }
  static constexpr std::string_view kJoined =
    "SELECT l.context_id, scope, connection_id, transaction_id, query_id, "
    "thread_id, timestamp, type, log_level, message "
    "FROM (SELECT row_number() OVER () AS rowid, * FROM pg_catalog.sdb_logs()) "
    "AS l JOIN pg_catalog.sdb_log_contexts() AS c "
    "ON l.context_id = c.context_id ORDER BY timestamp, l.rowid";
  auto select = std::make_unique<SelectStatement>();
  select->node = Parser::GetBuiltinParser().ParseSelectNode(kJoined);
  return std::make_unique<SubqueryRef>(std::move(select));
}

std::unique_ptr<TableRef> ReplaceLogContexts(ClientContext& context,
                                             TableFunctionBindInput& input) {
  return LogManager::Get(context).GetLogStorage()->BindReplace(
    context, input, LoggingTargetTable::LOG_CONTEXTS);
}

struct LoggingChange final : TableFunctionData {
  case_insensitive_map_t<Value> storage_config;
  LogConfig config;
  std::vector<std::string> log_types;
};

void VerifyFileStorage(ClientContext& context, const LoggingChange& change) {
  if (absl::AsciiStrToLower(change.config.storage) !=
      LogConfig::FILE_STORAGE_NAME) {
    return;
  }
  const auto path = change.storage_config.find("path");
  if (path != change.storage_config.end() && !path->second.IsNull() &&
      !path->second.ToString().empty()) {
    FileLogStorage::VerifyPath(path->second.ToString());
    return;
  }
  if (absl::AsciiStrToLower(LogManager::Get(context).GetConfig().storage) !=
      LogConfig::FILE_STORAGE_NAME) {
    throw InvalidInputException(
      "Cannot enable 'file' log storage without a valid path. Provide one via "
      "storage_path, e.g. CALL enable_logging(storage='file', "
      "storage_path='mylog.csv');");
  }
}

void AddSuccess(std::vector<LogicalType>& types,
                std::vector<Identifier>& names) {
  types.emplace_back(LogicalType::BOOLEAN);
  names.emplace_back("Success");
}

std::unique_ptr<FunctionData> BindEnableLogging(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& types, std::vector<Identifier>& names) {
  if (input.inputs.size() > 1) {
    throw InvalidInputException("EnableLogging: expected 0 or 1 parameter");
  }
  auto change = std::make_unique<LoggingChange>();
  auto& storage_config = change->storage_config;
  bool has_storage = false;
  for (const auto& [name, value] : input.named_parameters) {
    if (name == "level") {
      if (value.IsNull()) {
        throw InvalidInputException("EnableLogging: level cannot be NULL");
      }
      change->config.level = EnumFromString<LogLevel>(value.ToString());
    } else if (name == "storage") {
      has_storage = true;
      change->config.storage = value.ToString();
    } else if (name == "storage_config") {
      if (value.type().id() != LogicalTypeId::STRUCT) {
        throw InvalidInputException(
          "EnableLogging: storage_config must be a struct");
      }
      const auto& options = StructValue::GetChildren(value);
      for (idx_t i = 0; i < options.size(); ++i) {
        storage_config[StructType::GetChildName(value.type(), i)
                         .GetIdentifierName()] = options[i];
      }
    } else if (name == "storage_path") {
      storage_config["path"] = value;
    } else if (name == "storage_normalize") {
      storage_config["normalize"] = value;
    } else if (name == "storage_buffer_size") {
      storage_config["buffer_size"] = value;
    }
  }
  if (!has_storage) {
    change->config.storage = storage_config.contains("path")
                               ? LogConfig::FILE_STORAGE_NAME
                               : LogManager::Get(context).GetConfig().storage;
  }
  VerifyFileStorage(context, *change);
  if (!input.inputs.empty()) {
    const auto& log_types = input.inputs.front();
    if (log_types.type() == LogicalType::VARCHAR) {
      change->log_types.push_back(log_types.GetValue<std::string>());
    } else if (log_types.type() == LogicalType::LIST(LogicalType::VARCHAR)) {
      for (const auto& type : ListValue::GetChildren(log_types)) {
        change->log_types.push_back(type.GetValue<std::string>());
      }
    } else {
      throw BinderException(
        "Unexpected type positional parameter to enable_logging");
    }
  }
  AddSuccess(types, names);
  return change;
}

std::unique_ptr<FunctionData> BindWithoutInput(ClientContext&,
                                               TableFunctionBindInput&,
                                               std::vector<LogicalType>& types,
                                               std::vector<Identifier>& names) {
  AddSuccess(types, names);
  return nullptr;
}

void EnableLogging(ClientContext& context, TableFunctionInput& data,
                   DataChunk&) {
  auto change = data.bind_data->Cast<LoggingChange>();
  DUCKDB_LOG_DEBUG(context,
                   "The logging settings have been changed so you may lose "
                   "warnings printed in the CLI.\nTo continue printing "
                   "warnings to the console, set storage='shell_log_storage'.")
  auto& logs = LogManager::Get(context);
  logs.SetConfig(change.config);
  if (change.log_types.empty()) {
    logs.SetEnableLogging(true);
    logs.SetLogMode(LogMode::LEVEL_ONLY);
  } else {
    logs.SetEnableStructuredLoggers(change.log_types);
  }
  if (!change.storage_config.empty()) {
    logs.UpdateLogStorageConfig(change.storage_config);
  }
}

void DisableLogging(ClientContext& context, TableFunctionInput&, DataChunk&) {
  LogManager::Get(context).SetEnableLogging(false);
}

void TruncateLogs(ClientContext& context, TableFunctionInput&, DataChunk&) {
  LogManager::Get(context).TruncateLogStorage();
}

}  // namespace

TableFunction SdbLogs() {
  TableFunction function{"sdb_logs",
                         {},
                         ScanLogs,
                         BindLogs,
                         InitLogScan<LoggingTargetTable::LOG_ENTRIES>};
  function.bind_replace = ReplaceLogs;
  function.table_scan_progress = LogProgress;
  function.GetSignature().WithTypedKwargs("options", [](TypedKwargs& options) {
    options.Add("denormalized_table", LogicalType::BOOLEAN);
  });
  function.required_capability = RoleCapability::Superuser;
  return function;
}

TableFunction SdbLogContexts() {
  TableFunction function{"sdb_log_contexts",
                         {},
                         ScanLogs,
                         BindLogContexts,
                         InitLogScan<LoggingTargetTable::LOG_CONTEXTS>};
  function.bind_replace = ReplaceLogContexts;
  function.required_capability = RoleCapability::Superuser;
  return function;
}

void RegisterLogging(BuiltinFunctions& builtins) {
  TableFunction enable{"enable_logging", {}, EnableLogging, BindEnableLogging};
  enable.GetSignature()
    .AddArgs("args", LogicalType::ANY)
    .AddKeywordOnly("level", LogicalType::VARCHAR, Value("INFO"))
    .WithTypedKwargs("options", [](TypedKwargs& options) {
      options.Add("storage", LogicalType::VARCHAR)
        .Add("storage_config", LogicalType::ANY)
        .Add("storage_path", LogicalType::VARCHAR)
        .Add("storage_normalize", LogicalType::BOOLEAN)
        .Add("storage_buffer_size", LogicalType::UBIGINT);
    });
  enable.required_capability = RoleCapability::Superuser;
  builtins.AddFunction(std::move(enable));

  TableFunction disable{
    "disable_logging", {}, DisableLogging, BindWithoutInput};
  disable.required_capability = RoleCapability::Superuser;
  builtins.AddFunction(std::move(disable));

  TableFunction truncate{
    "truncate_sdb_logs", {}, TruncateLogs, BindWithoutInput};
  truncate.required_capability = RoleCapability::Superuser;
  builtins.AddFunction(std::move(truncate));
}

}  // namespace duckdb
