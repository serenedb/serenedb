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
#include <string_view>
#include <utility>

#include "catalog/scope.h"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/common/vector/vector_writer.hpp"
#include "iresearch/core_functions/scalar/generic_functions.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

struct SettingValue final : FunctionData {
  explicit SettingValue(Value value) : value{std::move(value)} {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<SettingValue>(value);
  }
  bool Equals(const FunctionData& other) const final {
    return Value::NotDistinctFrom(value, other.Cast<SettingValue>().value);
  }

  Value value;
};

Value ReadSetting(ClientContext& context, const sdb::catalog::RunScope* scope,
                  std::string_view name) {
  Value value;
  if (!context.TryGetCurrentSetting(scope, name, value)) {
    Settings::ThrowUnrecognized(context, name);
  }
  return Settings::FormatDisplayValue(context, value);
}

void BoundSetting(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& call = state.expr.Cast<BoundFunctionExpression>();
  result.Reference(call.BindInfo()->Cast<SettingValue>().value,
                   count_t(args.size()));
}

void SettingOfRow(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& context = state.GetContext();
  const auto* scope = state.expr.Cast<BoundFunctionExpression>().Scope().get();
  auto writer = FlatVector::Writer<string_t>(result, args.size());
  for (const auto name : args.data[0].Values<string_t>()) {
    if (!name.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto value = ReadSetting(context, scope, name.GetValue().AsView());
    if (value.IsNull()) {
      writer.WriteNull();
      continue;
    }
    const auto text = value.ToString();
    writer.WriteValue(string_t{text});
  }
}

std::unique_ptr<FunctionData> BindSetting(BindScalarFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  const auto& argument = *input.GetArguments()[0];
  if (!argument.HasParameter() && !argument.IsFoldable()) {
    function.SetFunctionCallback(SettingOfRow);
    function.SetReturnType(LogicalType::VARCHAR);
    return nullptr;
  }
  const auto name = input.GetConstant(0);
  if (name.IsNull()) {
    function.SetReturnType(LogicalType::VARCHAR);
    return std::make_unique<SettingValue>(Value{LogicalType::VARCHAR});
  }
  const auto& text = StringValue::Get(name);
  if (text.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Key name for current_setting must not be empty"));
  }
  auto value = ReadSetting(
    input.GetClientContext(),
    input.HasBinder() ? input.GetBinder().GetRunScope().get() : nullptr, text);
  function.SetReturnType(value.type());
  return std::make_unique<SettingValue>(std::move(value));
}

}  // namespace

ScalarFunction CurrentSettingFun::GetFunction() {
  ScalarFunction function{{}, LogicalType::ANY, BoundSetting, BindSetting};
  function.GetSignature().AddParameter("setting_name", LogicalType::VARCHAR);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  function.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
  return function;
}

}  // namespace duckdb
