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

#include "catalog/oid.h"
#include "iresearch/common/enum_util.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/execution/operator/helper/physical_set.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/main/client_config.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/profiler/gathered_metrics.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/utils/system_compiler.hpp"

namespace duckdb {
namespace {

struct ProfilingOptions final : TableFunctionData {
  Value format;
  Value coverage;
  Value save_location;
  Value metrics;
};

struct ProfilingState final : GlobalTableFunctionState {
  explicit ProfilingState(sdb::catalog::Oid role) : role{role} {}

  sdb::catalog::Oid role;
};

std::unique_ptr<FunctionData> BindEnableProfiling(
  ClientContext&, TableFunctionBindInput& input,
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
  types.emplace_back(LogicalType::BOOLEAN);
  names.emplace_back("Success");
  return options;
}

std::unique_ptr<GlobalTableFunctionState> InitEnableProfiling(
  ClientContext&, TableFunctionInitInput& input) {
  return std::make_unique<ProfilingState>(input.bound_role);
}

void EnableProfiling(ClientContext& context, TableFunctionInput& data,
                     DataChunk&) {
  const auto& options = data.bind_data->Cast<ProfilingOptions>();
  const auto& role =
    context.Role(data.global_state->Cast<ProfilingState>().role);
  ClientConfig::GetConfig(context).enable_profiler = true;

  if (!options.format.IsNull() && !options.save_location.IsNull()) {
    const auto type = FileSystem::GetFileSystem(context).ExtractExtension(
      options.save_location.ToString());
    if (type != "txt" && type != options.format.ToString()) {
      throw InvalidInputException(
        "EnableProfiling: the save_location must be a .txt file or match the "
        "specified format.");
    }
    EnableProfilingSetting::ResetLocal(context);
    ProfilingOutputSetting::ResetLocal(context);
  }

  const auto set = [&](std::string_view name, const Value& value) {
    if (!value.IsNull()) {
      PhysicalSet::SetVariable(context, name, SetScope::SESSION, value, true,
                               &role);
    }
  };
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

std::unique_ptr<FunctionData> BindDisableProfiling(
  ClientContext&, TableFunctionBindInput&, std::vector<LogicalType>& types,
  std::vector<Identifier>& names) {
  types.emplace_back(LogicalType::BOOLEAN);
  names.emplace_back("Success");
  return nullptr;
}

void DisableProfiling(ClientContext& context, TableFunctionInput&, DataChunk&) {
  ClientConfig::GetConfig(context).enable_profiler = false;
}

}  // namespace

void RegisterProfiling(BuiltinFunctions& builtins) {
  const auto enable = [](LogicalType metrics) {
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
  builtins.AddFunction(TableFunction{
    "disable_profiling", {}, DisableProfiling, BindDisableProfiling});
}

}  // namespace duckdb
