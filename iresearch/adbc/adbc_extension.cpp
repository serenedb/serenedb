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
#include "iresearch/common/enums/role_capability.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/table/arrow.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/main/builtins.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

// The query runs once, when the function is bound: the stream that gives the
// result's schema is the one the scan then reads. A plan that is run again
// runs the query again.
class AdbcStreamFactory final : public ArrowScanFactory {
 public:
  explicit AdbcStreamFactory(AdbcRequest request)
    : _request{std::move(request)},
      _bound{std::make_unique<AdbcStream>(_request)} {}

  void GetSchema(ArrowSchema& schema) final {
    SDB_ASSERT(_bound);
    auto& stream = _bound->arrow_array_stream;
    if (stream.get_schema(&stream, &schema) != 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                      ERR_MSG("the ADBC driver could not describe the result: ",
                              _bound->GetError()));
    }
  }

  std::unique_ptr<ArrowArrayStreamWrapper> ProduceStream(
    ArrowStreamParameters&) final {
    if (_bound) {
      return std::move(_bound);
    }
    return std::make_unique<AdbcStream>(_request);
  }

 private:
  AdbcRequest _request;
  std::unique_ptr<AdbcStream> _bound;
};

std::string StringArgument(const Value& value, std::string_view name) {
  if (value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("adbc_query: ", name, " cannot be NULL"));
  }
  return StringValue::Get(value);
}

std::unique_ptr<FunctionData> AdbcQueryBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  if (!Settings::Get<EnableExternalAccessSetting>(context)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("adbc_query is disabled through enable_external_access"));
  }
  AdbcRequest request{
    .library =
      &LoadAdbcDriver(context, StringArgument(input.inputs[0], "the driver")),
    .query = StringArgument(input.inputs[1], "the query"),
  };
  if (const auto it = input.named_parameters.find("uri");
      it != input.named_parameters.end()) {
    request.options.emplace_back(ADBC_OPTION_URI,
                                 StringArgument(it->second, "uri"));
  }
  if (const auto it = input.named_parameters.find("options");
      it != input.named_parameters.end() && !it->second.IsNull()) {
    for (const auto& entry : MapValue::GetChildren(it->second)) {
      const auto& pair = StructValue::GetChildren(entry);
      request.options.emplace_back(StringArgument(pair[0], "an option name"),
                                   StringArgument(pair[1], "an option value"));
    }
  }
  auto data = std::make_unique<ArrowScanFunctionData>(
    std::make_shared<AdbcStreamFactory>(std::move(request)));
  data->factory->GetSchema(data->schema_root.arrow_schema);
  ArrowTableFunction::PopulateArrowTableSchema(context, data->arrow_table,
                                               data->schema_root.arrow_schema);
  names = StringsToIdentifiers(data->arrow_table.GetNames());
  return_types = data->arrow_table.GetTypes();
  if (return_types.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                    ERR_MSG("adbc_query: the query returns no columns"));
  }
  data->all_types = return_types;
  data->projection_pushdown_enabled = false;
  return data;
}

}  // namespace

void RegisterAdbcScanner(BuiltinFunctions& loader) {
  FunctionSignature signature;
  signature.AddParameter("driver", LogicalType::VARCHAR)
    .AddParameter("query", LogicalType::VARCHAR)
    .WithTypedKwargs("options", [](TypedKwargs& options) {
      options.Add("uri", LogicalType::VARCHAR);
      options.Add("options",
                  LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));
    });
  TableFunction query{"adbc_query",
                      std::move(signature),
                      ArrowTableFunction::ArrowScanFunction,
                      AdbcQueryBind,
                      ArrowTableFunction::ArrowScanInitGlobal,
                      ArrowTableFunction::ArrowScanInitLocal};
  query.required_capability = RoleCapability::Superuser;
  query.projection_pushdown = false;
  query.filter_pushdown = false;
  query.filter_prune = false;
  query.parallelism = TableFunctionParallelism::SEQUENTIAL;
  loader.AddFunction(query);
}

}  // namespace duckdb
