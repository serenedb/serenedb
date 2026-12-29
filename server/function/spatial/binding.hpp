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

#pragma once

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/set.hpp"

namespace duckdb {

struct GeoParameter {
  const char* name;
  LogicalType type;
  std::optional<Value> value = std::nullopt;
};

inline GeoParameter UseSpheroid() {
  return {"use_spheroid", LogicalType::BOOLEAN, Value::BOOLEAN(true)};
}

GeoParameter OriginParameter();

ScalarFunction MakeGeoFunction(std::span<const GeoParameter> parameters,
                               LogicalType result, scalar_function_t execute,
                               bind_scalar_function_t bind = nullptr);

ScalarFunctionSet AsOperator(ScalarFunctionSet functions);

template<typename MakeFunction>
ScalarFunctionSet ForEachGeoType(MakeFunction&& make_function) {
  ScalarFunctionSet set;
  for (const auto id : {LogicalTypeId::GEOMETRY, LogicalTypeId::GEOGRAPHY}) {
    set.AddFunction(make_function(LogicalType{id}));
  }
  return set;
}

inline std::span<const Vector> ArgumentsOf(const DataChunk& args) {
  return args.data;
}

irs::geo::Spheroid SpheroidOf(const LogicalType& type);

std::optional<int32_t> ConstantInteger(BindScalarFunctionInput& input,
                                       idx_t argument);

LogicalType GeometryOfSrid(int32_t srid);

std::unique_ptr<FunctionData> BindSrid(BindScalarFunctionInput& input);

std::unique_ptr<FunctionData> BindSridOfInput(
  BindScalarFunctionInput& input,
  absl::FunctionRef<std::optional<uint32_t>(std::string_view)> srid_of);

std::unique_ptr<FunctionData> BindSridOfInput(BindScalarFunctionInput& input);

void RequireLonLat(const string_t& input);

struct GlobeData final : FunctionData {
  explicit GlobeData(const irs::geo::Globe& globe) : globe{globe} {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<GlobeData>(globe);
  }

  bool Equals(const FunctionData& other) const final {
    return downCast<GlobeData>(other).globe.OfSpheroid() == globe.OfSpheroid();
  }

  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input);

  static const irs::geo::Globe& Get(const ExpressionState& state);

  irs::geo::Globe globe;
};

enum class BoxRule : uint8_t {
  Meet,
  FirstCovers,
  SecondCovers,
  Same,
};

FilterPropagateResult PruneByBoxes(const FunctionStatisticsPruneInput& input,
                                   BoxRule rule);

template<BoxRule Rule>
FilterPropagateResult PruneByBoxes(const FunctionStatisticsPruneInput& input) {
  return PruneByBoxes(input, Rule);
}

FilterPropagateResult PruneByBoxOperator(
  const FunctionStatisticsPruneInput& input, BoxRule rule);

template<BoxRule Rule>
FilterPropagateResult PruneByBoxOperator(
  const FunctionStatisticsPruneInput& input) {
  return PruneByBoxOperator(input, Rule);
}

std::optional<double> ConstantDistance(const BoundFunctionExpression& function);

FilterPropagateResult PruneByDistance(
  const FunctionStatisticsPruneInput& input);

template<typename Shape>
class ShapeArgument {
 public:
  void Begin(const Vector& rows) {
    _constant = rows.GetVectorType() == VectorType::CONSTANT_VECTOR;
    if (!_constant || ConstantVector::IsNull(rows)) {
      return;
    }
    const auto blob = ConstantVector::GetData<string_t>(rows)->AsView();
    if (blob != _blob) {
      _blob = blob;
      _read = false;
    }
  }

  Shape& Of(const irs::geo::GeometryRow& row) {
    if (!_read || !_constant) {
      _shape.Read(row);
      _read = _constant;
    }
    return _shape;
  }

 private:
  Shape _shape;
  std::string _blob;
  bool _constant = false;
  bool _read = false;
};

template<typename State>
std::unique_ptr<FunctionLocalState> InitGeoState(ExpressionState&,
                                                 const BoundFunctionExpression&,
                                                 FunctionData*) {
  return std::make_unique<State>();
}

template<typename State>
State& BeginChunk(const DataChunk& args, ExpressionState& state) {
  auto& own = downCast<State>(*ExecuteFunctionState::GetFunctionState(state));
  own.left.Begin(args.data[0]);
  own.right.Begin(args.data[1]);
  return own;
}

struct GlobeState final : FunctionLocalState {
  ShapeArgument<irs::geo::GlobeShape> left;
  ShapeArgument<irs::geo::GlobeShape> right;
  irs::geo::GlobeDistance distance;
};

}  // namespace duckdb
