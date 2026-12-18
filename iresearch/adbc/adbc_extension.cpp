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

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/adbc/adbc_driver.hpp"
#include "iresearch/adbc/adbc_scan.hpp"
#include "iresearch/adbc/storage/adbc_catalog.hpp"
#include "iresearch/adbc/storage/adbc_storage.hpp"
#include "iresearch/common/enums/role_capability.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/builtins.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

std::string StringArgument(const Value& value, std::string_view name) {
  if (value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG(name, " cannot be NULL"));
  }
  return StringValue::Get(value);
}

void CheckExternalAccess(ClientContext& context) {
  if (!Settings::Get<EnableExternalAccessSetting>(context)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    ERR_MSG("ADBC is disabled through enable_external_access"));
  }
}

// The driver, entrypoint and options arguments every ADBC function takes.
void DriverArguments(TableFunctionBindInput& input, AdbcAddress& address) {
  if (const auto it = input.named_parameters.find("driver");
      it != input.named_parameters.end()) {
    address.driver = StringArgument(it->second, "the driver");
  }
  if (const auto it = input.named_parameters.find("entrypoint");
      it != input.named_parameters.end()) {
    address.entrypoint = StringArgument(it->second, "the entry point");
  }
  if (const auto it = input.named_parameters.find("options");
      it != input.named_parameters.end() && !it->second.IsNull()) {
    for (const auto& entry : MapValue::GetChildren(it->second)) {
      const auto& pair = StructValue::GetChildren(entry);
      address.options.emplace_back(StringArgument(pair[0], "an option name"),
                                   StringArgument(pair[1], "an option value"));
    }
  }
}

void DriverParameters(TypedKwargs& options) {
  options.Add("driver", LogicalType::VARCHAR);
  options.Add("entrypoint", LogicalType::VARCHAR);
  options.Add("options",
              LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));
}

FunctionSignature QuerySignature() {
  FunctionSignature signature;
  signature.AddParameter("uri", LogicalType::VARCHAR)
    .AddParameter("query", LogicalType::VARCHAR)
    .WithTypedKwargs("options", DriverParameters);
  return signature;
}

std::shared_ptr<AdbcPool> QueryPool(ClientContext& context,
                                    TableFunctionBindInput& input) {
  CheckExternalAccess(context);
  AdbcAddress address{.uri = StringArgument(input.inputs[0], "the uri")};
  DriverArguments(input, address);
  return std::make_shared<AdbcPool>(OpenAdbcSource(context, std::move(address)),
                                    0);
}

std::unique_ptr<FunctionData> ReadBind(ClientContext& context,
                                       TableFunctionBindInput& input,
                                       std::vector<LogicalType>& return_types,
                                       std::vector<Identifier>& names) {
  auto data = BindAdbcScan(
    context,
    std::make_shared<AdbcScanFactory>(
      QueryPool(context, input), StringArgument(input.inputs[1], "the query")));
  names = StringsToIdentifiers(data->arrow_table.GetNames());
  return_types = data->all_types;
  data->projection_pushdown_enabled = false;
  return data;
}

struct OnceState final : GlobalTableFunctionState {
  bool done = false;
};

std::unique_ptr<GlobalTableFunctionState> InitOnce(ClientContext&,
                                                   TableFunctionInitInput&) {
  return std::make_unique<OnceState>();
}

// True the first time a function that returns one row is called.
bool FirstCall(TableFunctionInput& input) {
  auto& state = input.global_state->Cast<OnceState>();
  return !std::exchange(state.done, true);
}

void Succeed(DataChunk& output) {
  output.SetChildCardinality(1);
  output.data[0].SetValue(0, Value::BOOLEAN(true));
}

struct ExecuteData final : TableFunctionData {
  std::shared_ptr<AdbcPool> pool;
  std::string query;
};

std::unique_ptr<FunctionData> ExecuteBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto data = std::make_unique<ExecuteData>();
  data->pool = QueryPool(context, input);
  data->query = StringArgument(input.inputs[1], "the query");
  return_types.emplace_back(LogicalType::BOOLEAN);
  names.emplace_back("Success");
  return data;
}

void Execute(ClientContext&, TableFunctionInput& input, DataChunk& output) {
  if (!FirstCall(input)) {
    return;
  }
  const auto& data = input.bind_data->Cast<ExecuteData>();
  auto session = data.pool->Acquire();
  AdbcQuery query{*session};
  query.SetSql(data.query);
  query.Execute(nullptr);
  Succeed(output);
}

std::unique_ptr<FunctionData> ClearCacheBind(
  ClientContext&, TableFunctionBindInput&,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  return_types.emplace_back(LogicalType::BOOLEAN);
  names.emplace_back("Success");
  return std::make_unique<TableFunctionData>();
}

void ClearCache(ClientContext& context, TableFunctionInput& input,
                DataChunk& output) {
  if (!FirstCall(input)) {
    return;
  }
  for (auto& db : DatabaseManager::Get(context).GetDatabases(context)) {
    if (auto& catalog = db->GetCatalog(); catalog.GetCatalogType() == "adbc") {
      catalog.Cast<AdbcCatalog>().ClearCache();
    }
  }
  Succeed(output);
}

struct LoadData final : TableFunctionData {
  std::string path;
  std::string version;
};

std::unique_ptr<FunctionData> LoadBind(ClientContext& context,
                                       TableFunctionBindInput& input,
                                       std::vector<LogicalType>& return_types,
                                       std::vector<Identifier>& names) {
  CheckExternalAccess(context);
  AdbcAddress address{.driver = StringArgument(input.inputs[0], "the driver")};
  if (const auto it = input.named_parameters.find("entrypoint");
      it != input.named_parameters.end()) {
    address.entrypoint = StringArgument(it->second, "the entry point");
  }
  const auto source = OpenAdbcSource(context, std::move(address));
  auto data = std::make_unique<LoadData>();
  data->path = source.library->Path();
  data->version = AdbcDriverVersion(source);
  return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR};
  names = {Identifier{"path"}, Identifier{"version"}};
  return data;
}

void Load(ClientContext&, TableFunctionInput& input, DataChunk& output) {
  if (!FirstCall(input)) {
    return;
  }
  const auto& data = input.bind_data->Cast<LoadData>();
  output.SetChildCardinality(1);
  output.data[0].SetValue(0, Value{data.path});
  output.data[1].SetValue(0, Value{data.version});
}

}  // namespace

void RegisterAdbcScanner(BuiltinFunctions& loader) {
  TableFunction read{Identifier{"read_adbc"},
                     QuerySignature(),
                     ArrowTableFunction::ArrowScanFunction,
                     ReadBind,
                     ArrowTableFunction::ArrowScanInitGlobal,
                     ArrowTableFunction::ArrowScanInitLocal};
  read.required_capability = RoleCapability::Superuser;
  read.projection_pushdown = false;
  read.filter_pushdown = false;
  read.filter_prune = false;
  read.parallelism = TableFunctionParallelism::SEQUENTIAL;
  loader.AddFunction(read);

  TableFunction execute{Identifier{"adbc_execute"}, QuerySignature(), Execute,
                        ExecuteBind, InitOnce};
  execute.required_capability = RoleCapability::Superuser;
  loader.AddFunction(execute);

  TableFunction clear{
    Identifier{"adbc_clear_cache"}, {}, ClearCache, ClearCacheBind, InitOnce};
  clear.required_capability = RoleCapability::Superuser;
  loader.AddFunction(clear);

  FunctionSignature load_signature;
  load_signature.AddParameter("driver", LogicalType::VARCHAR)
    .WithTypedKwargs("options", [](TypedKwargs& options) {
      options.Add("entrypoint", LogicalType::VARCHAR);
    });
  TableFunction load{Identifier{"adbc_load_driver"}, std::move(load_signature),
                     Load, LoadBind, InitOnce};
  load.required_capability = RoleCapability::Superuser;
  loader.AddFunction(load);
}

StorageExtension& AdbcStorage() {
  static AdbcStorageExtension storage;
  return storage;
}

}  // namespace duckdb
