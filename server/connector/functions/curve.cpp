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

#include "connector/functions/curve.hpp"

#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/execution/expression_executor_state.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/utils/down_cast.hpp>

#include "connector/curve_index.hpp"

namespace sdb::connector {
namespace {

std::unique_ptr<duckdb::FunctionData> CurveBind(
  duckdb::BindScalarFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& args = input.GetArguments();
  auto spec = BindCurveSpec(input.GetClientContext(),
                            function.GetDefinition()->GetSignature(), args);
  auto& types = function.GetArguments();
  for (size_t i = 0; i < args.size(); ++i) {
    types[i] = args[i]->GetReturnType();
  }
  return spec;
}

void CurveFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                   duckdb::Vector& result) {
  const auto& spec = irs::utils::downCast<CurveSpec>(
    *irs::utils::downCast<duckdb::BoundFunctionExpression>(state.expr)
       .BindInfo());
  EncodeCurveCodes(spec, args, result);
}

}  // namespace

const CurveSpec* TryGetCurveSpec(const duckdb::Expression& expression) {
  if (expression.GetExpressionClass() !=
      duckdb::ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  const auto& function =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(expression);
  const auto& definition = function.Function().GetDefinition();
  if (!definition || definition->GetBindCallback() != CurveBind ||
      !function.BindInfo()) {
    return nullptr;
  }
  return &irs::utils::downCast<CurveSpec>(*function.BindInfo());
}

void RegisterCurveFunctions(duckdb::BuiltinFunctions& loader) {
  duckdb::ScalarFunction function{
    duckdb::Identifier{kCurveFunction}, std::vector<duckdb::LogicalType>{},
    duckdb::LogicalType::BLOB, CurveFunction, CurveBind};
  function.GetSignature()
    .AddPositionalOnly("point", duckdb::LogicalTypeId::STRUCT)
    .AddKeywordOnly("kind", duckdb::LogicalType::VARCHAR,
                    duckdb::Value{"morton"})
    .AddKeywordOnly("max_level", duckdb::LogicalType::INTEGER,
                    duckdb::Value{duckdb::LogicalType::INTEGER})
    .AddKeywordOnly("lower", duckdb::LogicalTypeId::STRUCT, duckdb::Value{})
    .AddKeywordOnly("upper", duckdb::LogicalTypeId::STRUCT, duckdb::Value{});
  function.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  loader.AddFunction(std::move(function));
}

}  // namespace sdb::connector
