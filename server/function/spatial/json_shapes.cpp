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

#include "server/function/spatial/json_shapes.hpp"

#include <array>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::ShapeTextOptions;
using irs::geo::ShapeTextReader;

constexpr std::string_view kShapeOfText = "sdb_shape_of_text";

struct ShapeTextData final : FunctionData {
  explicit ShapeTextData(ShapeTextOptions options)
    : options{std::move(options)} {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<ShapeTextData>(options);
  }

  bool Equals(const FunctionData& other) const final {
    return downCast<ShapeTextData>(other).options == options;
  }

  ShapeTextOptions options;
};

struct ShapeTextState final : FunctionLocalState {
  explicit ShapeTextState(ShapeTextOptions options)
    : reader{std::move(options)} {}

  ShapeTextReader reader;
};

std::unique_ptr<FunctionLocalState> InitShapeText(
  ExpressionState&, const BoundFunctionExpression&, FunctionData* data) {
  return std::make_unique<ShapeTextState>(
    data ? downCast<ShapeTextData>(*data).options : ShapeTextOptions{});
}

void ShapesOfTexts(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& reader =
    downCast<ShapeTextState>(*ExecuteFunctionState::GetFunctionState(state))
      .reader;
  auto& heap = StringVector::GetStringHeap(result);
  Evaluate<string_t, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const string_t& text) { return reader.Read(text.AsView(), heap); });
}

std::unique_ptr<Expression> BindOnGlobe(FunctionBindExpressionInput& input) {
  for (auto& shape : std::span{input.children}.first(2)) {
    const auto& type = shape->GetReturnType();
    if (type.IsJSONType()) {
      shape = ReadShapeOf(std::move(shape), {});
    } else if (!GeoType::IsGeo(type)) {
      shape = BoundCastExpression::AddCastToType(
        input.context, std::move(shape), LogicalType::GEOGRAPHY());
    }
  }
  const auto& name = input.bound_function.GetName().GetIdentifierName();
  return BindBuiltinScalarExpression(input.context,
                                     name == "st_contains" ? "st_covers" : name,
                                     std::move(input.children));
}

}  // namespace

ScalarFunction SdbShapeOfTextFun::GetFunction() {
  auto function =
    MakeGeoFunction(std::array{GeoParameter{"text", LogicalType::VARCHAR}},
                    LogicalType::GEOGRAPHY(), ShapesOfTexts);
  function.SetInitStateCallback(InitShapeText);
  return function;
}

std::unique_ptr<Expression> ReadShapeOf(std::unique_ptr<Expression> text,
                                        ShapeTextOptions options) {
  auto function = SdbShapeOfTextFun::GetFunction();
  function.SetName(Identifier{kShapeOfText});
  BoundScalarFunction bound{function};
  bound.GetArguments()[0] = text->GetReturnType();
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::move(text));
  return std::make_unique<BoundFunctionExpression>(
    std::move(bound), std::move(children),
    std::make_unique<ShapeTextData>(std::move(options)));
}

std::unique_ptr<Expression> ShapeOfBytes(std::unique_ptr<Expression> bytes) {
  auto function =
    MakeGeoFunction(std::array{GeoParameter{"bytes", LogicalType::BLOB}},
                    LogicalType::GEOGRAPHY(),
                    [](DataChunk& args, ExpressionState&, Vector& result) {
                      result.Reinterpret(args.data[0]);
                    });
  function.SetName(Identifier{"sdb_stored_shape"});
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::move(bytes));
  return std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction{function}, std::move(children), nullptr);
}

const Expression* TextOfShape(const Expression& shape) {
  if (shape.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  const auto& call = downCast<BoundFunctionExpression>(shape);
  return call.Function().GetName() == kShapeOfText ? call.GetChildren()[0].get()
                                                   : nullptr;
}

void AddOverJson(ScalarFunctionSet& set, const LogicalType& result,
                 std::span<const GeoParameter> more) {
  const auto json = LogicalType::JSON();
  const auto shape = LogicalType::GEOGRAPHY();
  const LogicalType text{LogicalType::VARCHAR};
  for (const auto& [left, right] :
       {std::pair{json, json}, std::pair{json, shape}, std::pair{shape, json},
        std::pair{json, text}, std::pair{text, json}}) {
    std::vector<GeoParameter> parameters{{"shape1", left}, {"shape2", right}};
    parameters.insert(parameters.end(), more.begin(), more.end());
    auto function = MakeGeoFunction(parameters, result, nullptr);
    function.GetSignature().SetTypeScoped();
    function.SetBindExpressionCallback(BindOnGlobe);
    set.AddFunction(std::move(function));
  }
}

}  // namespace duckdb
