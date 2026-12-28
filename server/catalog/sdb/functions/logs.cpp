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

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/runtime/log/storage.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/log/logging.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/enum_util.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/result_modifier.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

struct LogScanState final : GlobalTableFunctionState {
  explicit LogScanState(LogTable table)
    : scan{irs::Runtime::Get().Logs().BeginScan(table)} {}

  LogScan scan;
  std::atomic<idx_t> scanned{0};
};

template<LogTable Table>
std::unique_ptr<GlobalTableFunctionState> InitLogScan(ClientContext&,
                                                      TableFunctionInitInput&) {
  return std::make_unique<LogScanState>(Table);
}

void ScanLogs(ClientContext&, TableFunctionInput& input, DataChunk& output) {
  auto& state = downCast<LogScanState>(*input.global_state);
  if (state.scan.log) {
    irs::Runtime::Get().Logs().Scan(state.scan, output);
    state.scanned.fetch_add(output.size(), std::memory_order_relaxed);
  }
}

double LogProgress(ClientContext&, const FunctionData*,
                   const GlobalTableFunctionState* global_state) {
  const auto& state = downCast<LogScanState>(*global_state);
  if (state.scan.rows == 0) {
    return 100;
  }
  return std::min(
    100.0,
    100.0 * static_cast<double>(state.scanned.load(std::memory_order_relaxed)) /
      static_cast<double>(state.scan.rows));
}

template<LogTable Table>
std::unique_ptr<FunctionData> BindLogs(ClientContext&, TableFunctionBindInput&,
                                       std::vector<LogicalType>& types,
                                       std::vector<Identifier>& names) {
  for (const auto& column : LogColumns(Table)) {
    names.emplace_back(column.name);
    types.emplace_back(column.type);
  }
  return nullptr;
}

std::unique_ptr<TableRef> ReadLogFile(LogTable table) {
  const auto log = irs::Runtime::Get().Logs().FlushToFile(table);
  if (!log) {
    return nullptr;
  }
  child_list_t<Value> columns;
  for (const auto& column : LogColumns(log->table)) {
    columns.emplace_back(Identifier{column.name},
                         Value{LogicalType{column.type}.ToString()});
  }
  std::vector<FunctionArgument> arguments;
  arguments.emplace_back(ConstantExpression::String(log->path));
  arguments.emplace_back("columns", ConstantExpression::FromValue(
                                      Value::STRUCT(std::move(columns))));
  arguments.emplace_back("auto_detect", ConstantExpression::Boolean(false));
  arguments.emplace_back("header", ConstantExpression::Boolean(true));
  arguments.emplace_back(
    "delim", ConstantExpression::String(std::string(1, log->delimiter)));
  arguments.emplace_back("quote", ConstantExpression::String("\""));
  arguments.emplace_back("escape", ConstantExpression::String("\""));
  arguments.emplace_back("allow_quoted_nulls",
                         ConstantExpression::Boolean(false));
  auto file = std::make_unique<TableFunctionRef>();
  file->function = FunctionExpression::Builtin(
    "read_csv", std::move(arguments), sdb::catalog::Kind::TableFunction);

  auto node = std::make_unique<SelectNode>();
  for (const auto& column : LogColumns(table)) {
    node->select_list.push_back(
      std::make_unique<ColumnRefExpression>(Identifier{column.name}));
  }
  node->from_table = std::move(file);
  if (log->table != table && table == LogTable::Contexts) {
    node->modifiers.push_back(std::make_unique<DistinctModifier>());
  }
  return std::make_unique<SubqueryRef>(
    std::make_unique<SelectStatement>(std::move(node)));
}

std::unique_ptr<TableRef> ReplaceLogs(ClientContext&,
                                      TableFunctionBindInput& input) {
  const auto option = input.named_parameters.find("denormalized_table");
  if (option == input.named_parameters.end()) {
    return ReadLogFile(LogTable::Entries);
  }
  if (option->second.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("denormalized_table cannot be NULL"));
  }
  if (!option->second.GetValue<bool>()) {
    return ReadLogFile(LogTable::Entries);
  }
  if (auto all = ReadLogFile(LogTable::All)) {
    return all;
  }
  static const auto kJoined = Parser::GetBuiltinParser().ParseSelectNode(
    "SELECT l.context_id, scope, connection_id, transaction_id, query_id, "
    "thread_id, timestamp, type, log_level, message "
    "FROM (SELECT row_number() OVER () AS rowid, * FROM pg_catalog.sdb_logs()) "
    "AS l JOIN pg_catalog.sdb_log_contexts() AS c "
    "ON l.context_id = c.context_id ORDER BY timestamp, l.rowid");
  return std::make_unique<SubqueryRef>(
    std::make_unique<SelectStatement>(kJoined->Copy()));
}

std::unique_ptr<TableRef> ReplaceLogContexts(ClientContext&,
                                             TableFunctionBindInput&) {
  return ReadLogFile(LogTable::Contexts);
}

struct LoggingChange final : TableFunctionData {
  LogConfig config;
  LogStorageOptions options;
};

void AddLogType(LogConfig& config, const Value& name) {
  if (name.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("the log type cannot be NULL"));
  }
  const auto text = name.GetValue<std::string>();
  const auto* type = irs::Runtime::Get().Logs().LookupLogType(text);
  if (!type) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Unknown log type: '", text, "'"));
  }
  auto& enabled = config.enabled_log_types;
  config.mode = LogMode::ENABLE_SELECTED;
  config.level =
    enabled.empty() ? type->level : std::min(config.level, type->level);
  if (!absl::c_linear_search(enabled, type->name)) {
    enabled.emplace_back(type->name);
  }
}

void AddLogTypes(LogConfig& config, const Value& types) {
  if (types.IsNull() || types.type() == LogicalType::VARCHAR) {
    return AddLogType(config, types);
  }
  if (types.type() != LogicalType::LIST(LogicalType::VARCHAR)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("Unexpected type positional parameter to enable_logging"));
  }
  for (const auto& type : ListValue::GetChildren(types)) {
    AddLogType(config, type);
  }
}

std::unique_ptr<FunctionData> BindEnableLogging(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& types, std::vector<Identifier>& names) {
  if (input.inputs.size() > 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("EnableLogging: expected 0 or 1 parameter"));
  }
  const auto& current = irs::Runtime::Get().Logs().GetConfig();
  auto change = std::make_unique<LoggingChange>();
  auto& config = change->config;
  config.enabled = true;
  config.storage = current.storage;

  struct Option {
    std::string_view name;
    const Value& value;
  };
  std::vector<Option> options;
  bool has_storage = false;
  for (const auto& [name, value] : input.named_parameters) {
    if (name == "level") {
      if (value.IsNull()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        ERR_MSG("EnableLogging: level cannot be NULL"));
      }
      config.level = EnumFromString<LogLevel>(value.ToString());
    } else if (name == "storage") {
      has_storage = true;
      config.storage = value.ToString();
    } else if (name == "storage_config") {
      if (value.type().id() != LogicalTypeId::STRUCT || value.IsNull()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG("EnableLogging: storage_config must be a struct"));
      }
      const auto& values = StructValue::GetChildren(value);
      for (idx_t i = 0; i < values.size(); ++i) {
        options.emplace_back(
          StructType::GetChildName(value.type(), i).GetIdentifierName(),
          values[i]);
      }
    } else {
      std::string_view option = name.GetIdentifierName();
      option.remove_prefix(std::string_view{"storage_"}.size());
      options.emplace_back(option, value);
    }
  }
  if (!has_storage && absl::c_any_of(options, [](const Option& option) {
        return option.name == "path";
      })) {
    config.storage = LogConfig::FILE_STORAGE_NAME;
  }
  for (const auto& [name, value] : options) {
    SetLogStorageOption(change->options, config.storage, name, value);
  }
  if (absl::EqualsIgnoreCase(config.storage, LogConfig::FILE_STORAGE_NAME) &&
      current.storage != LogConfig::FILE_STORAGE_NAME &&
      (!change->options.path || change->options.path->empty())) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Cannot enable 'file' log storage without a valid path. Provide "
              "one via storage_path, e.g. CALL enable_logging(storage='file', "
              "storage_path='mylog.csv');"));
  }
  if (!input.inputs.empty()) {
    AddLogTypes(config, input.inputs.front());
  }
  BindSuccess(context, input, types, names);
  return change;
}

void ChangeLogging(ClientContext& context, TableFunctionInput& data,
                   DataChunk&) {
  for (const auto name :
       {EnableLogging::Name, EnabledLogTypes::Name, DisabledLogTypes::Name,
        LoggingLevel::Name, LoggingMode::Name, LoggingStorage::Name}) {
    sdb::SessionSettings::CheckLock(context, name);
  }
  const auto& change = downCast<LoggingChange>(*data.bind_data);
  DUCKDB_LOG_DEBUG(context,
                   "The logging settings have been changed so you may lose "
                   "warnings printed in the CLI.\nTo continue printing "
                   "warnings to the console, set storage='shell_log_storage'.");
  irs::Runtime::Get().Logs().SetConfig(change.config, change.options);
}

void DisableLogging(ClientContext& context, TableFunctionInput&, DataChunk&) {
  sdb::SessionSettings::CheckLock(context, EnableLogging::Name);
  irs::Runtime::Get().Logs().SetEnableLogging(false);
}

void TruncateLogs(ClientContext&, TableFunctionInput&, DataChunk&) {
  irs::Runtime::Get().Logs().TruncateLogStorage();
}

}  // namespace

TableFunction SdbLogs() {
  TableFunction function{"sdb_logs",
                         {},
                         ScanLogs,
                         BindLogs<LogTable::Entries>,
                         InitLogScan<LogTable::Entries>};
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
                         BindLogs<LogTable::Contexts>,
                         InitLogScan<LogTable::Contexts>};
  function.bind_replace = ReplaceLogContexts;
  function.required_capability = RoleCapability::Superuser;
  return function;
}

void RegisterLogging(BuiltinFunctions& builtins) {
  TableFunction enable{"enable_logging", {}, ChangeLogging, BindEnableLogging};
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

  TableFunction disable{"disable_logging", {}, DisableLogging, BindSuccess};
  disable.required_capability = RoleCapability::Superuser;
  builtins.AddFunction(std::move(disable));

  TableFunction truncate{"truncate_sdb_logs", {}, TruncateLogs, BindSuccess};
  truncate.required_capability = RoleCapability::Superuser;
  builtins.AddFunction(std::move(truncate));
}

}  // namespace duckdb
