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
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/execution/expression_executor_state.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/utils/down_cast.hpp>

#include "connector/curve_index.hpp"
#include "connector/geo_validate.hpp"

namespace sdb::connector {
namespace {

template<auto Bind>
std::unique_ptr<duckdb::FunctionData> CurveBind(
  duckdb::BindScalarFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& args = input.GetArguments();
  auto spec = Bind(input.GetClientContext(),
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

void CartesianFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                       duckdb::Vector& result) {
  auto options =
    irs::utils::downCast<CartesianSpec>(
      *irs::utils::downCast<duckdb::BoundFunctionExpression>(state.expr)
         .BindInfo())
      .options;
  options.max_cells = options.shape_cells;
  auto shapes = args.data[0].Values<duckdb::string_t>();
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  duckdb::ListVector::SetListSize(result, 0);
  auto out =
    duckdb::FlatVector::Writer<duckdb::list_entry_t>(result, args.size());
  auto& child = duckdb::ListVector::GetChildMutable(result);
  duckdb::idx_t offset = 0;
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    const auto shape = shapes[row];
    if (!shape.IsValid()) {
      out.WriteNull({offset, 0});
      continue;
    }
    const auto cells = CoverCartesian(shape.GetValue().AsView(), options);
    const auto terms = CartesianTerms(cells, options.hilbert, false);
    duckdb::ListVector::SetListSize(result, offset);
    duckdb::ListVector::Reserve(result, offset + terms.size());
    auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(child);
    out.WriteValue({offset, terms.size()});
    for (const auto& term : terms) {
      data[offset++] =
        duckdb::StringVector::AddStringOrBlob(child, term.data(), term.size());
    }
  }
  duckdb::ListVector::SetListSize(result, offset);
}

template<typename Spec, auto Bind>
const Spec* TryGetSpec(const duckdb::Expression& expression) {
  if (expression.GetExpressionClass() !=
      duckdb::ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  const auto& function =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(expression);
  const auto& definition = function.Function().GetDefinition();
  if (!definition || definition->GetBindCallback() != CurveBind<Bind> ||
      !function.BindInfo()) {
    return nullptr;
  }
  return &irs::utils::downCast<Spec>(*function.BindInfo());
}

}  // namespace

const CurveSpec* TryGetCurveSpec(const duckdb::Expression& expression) {
  return TryGetSpec<CurveSpec, BindCurveSpec>(expression);
}

const CartesianSpec* TryGetCartesianSpec(const duckdb::Expression& expression) {
  return TryGetSpec<CartesianSpec, BindCartesianSpec>(expression);
}

void RegisterCurveFunctions(duckdb::BuiltinFunctions& loader) {
  duckdb::ScalarFunction function{
    duckdb::Identifier{kCurveFunction}, std::vector<duckdb::LogicalType>{},
    duckdb::LogicalType::BLOB, CurveFunction, CurveBind<BindCurveSpec>};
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

  auto crs = std::make_shared<catalog::CoordinateSystemDefinition>();
  crs->authority = "SDB";
  crs->code = "CARTESIAN";
  loader.Add(catalog::Kind::CoordinateSystem, kCartesianCRS, std::move(crs));

  duckdb::ScalarFunction cartesian{
    duckdb::Identifier{kCartesianFunction}, std::vector<duckdb::LogicalType>{},
    duckdb::LogicalType::LIST(duckdb::LogicalType::BLOB), CartesianFunction,
    CurveBind<BindCartesianSpec>};
  constexpr CartesianOptions defaults;
  cartesian.GetSignature()
    .AddPositionalOnly("shape", duckdb::LogicalType::GEOMETRY())
    .AddKeywordOnly("kind", duckdb::LogicalType::VARCHAR,
                    duckdb::Value{"morton"})
    .AddKeywordOnly("max_level", duckdb::LogicalType::INTEGER,
                    duckdb::Value::INTEGER(defaults.max_level))
    .AddKeywordOnly("max_cells", duckdb::LogicalType::INTEGER,
                    duckdb::Value::INTEGER(defaults.max_cells))
    .AddKeywordOnly("shape_cells", duckdb::LogicalType::INTEGER,
                    duckdb::Value::INTEGER(defaults.shape_cells));
  cartesian.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  loader.AddFunction(std::move(cartesian));
}

}  // namespace sdb::connector
