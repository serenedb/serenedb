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

#include <memory>
#include <utility>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/enum_util.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"
#include "server/planner/binder.hpp"
#include "server/session/profiler/gathered_metrics.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

struct ProfilingOptions final : TableFunctionData {
  Value format;
  Value coverage;
  Value save_location;
  Value metrics;
};

struct ProfilingState final : GlobalTableFunctionState {
  explicit ProfilingState(const sdb::catalog::RoleAccess& role) : role{role} {}

  const sdb::catalog::RoleAccess& role;
};

std::unique_ptr<FunctionData> BindProfiling(ClientContext& context,
                                            TableFunctionBindInput& input,
                                            std::vector<LogicalType>& types,
                                            std::vector<Identifier>& names) {
  input.binder->GetStatementProperties().parallel_unsafe = true;
  return BindSuccess(context, input, types, names);
}

std::unique_ptr<FunctionData> BindEnableProfiling(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& types, std::vector<Identifier>& names) {
  auto options = std::make_unique<ProfilingOptions>();
  for (const auto& [name, value] : input.named_parameters) {
    switch (EnumFromString<ProfilingParameterNames>(name.GetIdentifierName())) {
      case ProfilingParameterNames::FORMAT:
        options->format = absl::AsciiStrToLower(value.ToString());
        break;
      case ProfilingParameterNames::COVERAGE:
        options->coverage = absl::AsciiStrToLower(value.ToString());
        break;
      case ProfilingParameterNames::SAVE_LOCATION:
        options->save_location = value.ToString();
        break;
      case ProfilingParameterNames::METRICS:
        SDB_UNREACHABLE();
    }
  }
  options->metrics = input.inputs[0];
  BindProfiling(context, input, types, names);
  return options;
}

std::unique_ptr<GlobalTableFunctionState> InitEnableProfiling(
  ClientContext& context, TableFunctionInitInput& input) {
  return std::make_unique<ProfilingState>(
    sdb::catalog::RunRole(context, input.scope));
}

void EnableProfiling(ClientContext& context, TableFunctionInput& data,
                     DataChunk&) {
  const auto& options = downCast<ProfilingOptions>(*data.bind_data);
  const auto& role = downCast<ProfilingState>(*data.global_state).role;

  if (!options.format.IsNull() && !options.save_location.IsNull()) {
    const auto type = FileSystem::GetFileSystem(context).ExtractExtension(
      options.save_location.ToString());
    if (type != "txt" && type != options.format.ToString()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("EnableProfiling: the save_location must be a .txt file or "
                "match the specified format."));
    }
    sdb::SessionSettings::Reset(context, EnableProfilingSetting::Name,
                                SetScope::SESSION);
    sdb::SessionSettings::Reset(context, ProfilingOutputSetting::Name,
                                SetScope::SESSION);
  }

  const auto set = [&](std::string_view name, const Value& value) {
    if (!value.IsNull()) {
      sdb::SessionSettings::Change(context, name, SetScope::SESSION, value,
                                   &role);
    }
  };
  if (options.format.IsNull()) {
    sdb::SessionSettings::SetAgain(context, EnableProfilingSetting::Name,
                                   Value{context.config.profiler_print_format});
  }
  set(EnableProfilingSetting::Name, options.format);
  set(ProfilingCoverageSetting::Name, options.coverage);
  set(ProfilingOutputSetting::Name, options.save_location);
  const bool is_pattern =
    options.metrics.type().id() == LogicalTypeId::VARCHAR &&
    !options.metrics.IsNull();
  set(TrackedMetricsSetting::Name,
      is_pattern ? Value::LIST(LogicalType::VARCHAR, {options.metrics})
                 : options.metrics);
}

void DisableProfiling(ClientContext& context, TableFunctionInput&, DataChunk&) {
  sdb::SessionSettings::Change(context, EnableProfilingSetting::Name,
                               SetScope::SESSION, Value{});
}

}  // namespace

void RegisterProfiling(BuiltinFunctions& builtins) {
  const auto enable = [](const LogicalType& metrics) {
    FunctionSignature signature;
    if (metrics.id() == LogicalTypeId::VARCHAR) {
      signature.AddParameter("metrics", metrics, Value{metrics});
    } else {
      signature.AddParameter("metrics", metrics);
    }
    signature.AddTypedKwargs("options",
                             TypedKwargs{}
                               .Add("format", LogicalType::VARCHAR)
                               .Add("coverage", LogicalType::VARCHAR)
                               .Add("save_location", LogicalType::VARCHAR));
    return TableFunction{std::move(signature), EnableProfiling,
                         BindEnableProfiling, InitEnableProfiling};
  };
  TableFunctionSet functions{"enable_profiling"};
  functions.AddFunction(enable(LogicalType::VARCHAR));
  functions.AddFunction(enable(LogicalType::LIST(LogicalType::VARCHAR)));
  builtins.AddFunction(std::move(functions));
  builtins.AddFunction(
    TableFunction{"disable_profiling", {}, DisableProfiling, BindProfiling});
}

}  // namespace duckdb
