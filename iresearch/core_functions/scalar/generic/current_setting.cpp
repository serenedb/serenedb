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

#include "catalog/scope.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/common/vector/vector_writer.hpp"
#include "iresearch/core_functions/scalar/generic_functions.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"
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
    return Value::NotDistinctFrom(value, downCast<SettingValue>(other).value);
  }

  Value value;
};

void BoundSetting(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& call = downCast<BoundFunctionExpression>(state.expr);
  result.Reference(downCast<SettingValue>(*call.BindInfo()).value,
                   count_t(args.size()));
}

void SettingOfRow(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& context = state.GetContext();
  const auto* scope =
    downCast<BoundFunctionExpression>(state.expr).Scope().get();
  auto writer = FlatVector::Writer<string_t>(result, args.size());
  for (const auto name : args.data[0].Values<string_t>()) {
    if (!name.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto text =
      Settings::CurrentText(context, scope, name.GetValue().AsView());
    writer.WriteValue(string_t{text});
  }
}

std::unique_ptr<FunctionData> BindSetting(BindScalarFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  const auto& argument = *input.GetArguments()[0];
  if (!argument.HasParameter() && !argument.IsFoldable()) {
    function.SetFunctionCallback(SettingOfRow);
    function.SetFallible();
    return nullptr;
  }
  const auto name = input.GetConstant(0);
  if (name.IsNull()) {
    return std::make_unique<SettingValue>(Value{LogicalType::VARCHAR});
  }
  return std::make_unique<SettingValue>(Value{Settings::CurrentText(
    input.GetClientContext(),
    input.HasBinder() ? input.GetBinder().GetRunScope().get() : nullptr,
    StringValue::Get(name))});
}

}  // namespace

ScalarFunction CurrentSettingFun::GetFunction() {
  ScalarFunction function{{}, LogicalType::VARCHAR, BoundSetting, BindSetting};
  function.GetSignature().AddParameter("setting_name", LogicalType::VARCHAR);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  function.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
  function.SetFallible();
  return function;
}

}  // namespace duckdb
