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

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/geo/pair_rule.hpp"
#include "iresearch/utils/geo/point_column.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/set.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {

struct GeoParameter {
  std::string_view name;
  LogicalType type;
  std::optional<Value> value = std::nullopt;
};

inline GeoParameter Geom(std::string_view name = "geom") {
  return {name, LogicalType::GEOMETRY()};
}

inline GeoParameter Geog(std::string_view name = "geog") {
  return {name, LogicalType::GEOGRAPHY()};
}

inline GeoParameter Geoms(std::string_view name = "geoms") {
  return {name, LogicalType::LIST(LogicalType::GEOMETRY())};
}

inline GeoParameter Number(std::string_view name,
                           std::optional<double> value = std::nullopt) {
  return {name, LogicalType::DOUBLE, value.transform(Value::DOUBLE)};
}

inline GeoParameter Integer(std::string_view name,
                            std::optional<int32_t> value = std::nullopt) {
  return {name, LogicalType::INTEGER, value.transform(Value::INTEGER)};
}

inline GeoParameter Flag(std::string_view name,
                         std::optional<bool> value = std::nullopt) {
  return {name, LogicalType::BOOLEAN, value.transform(Value::BOOLEAN)};
}

GeoParameter Text(std::string_view name,
                  std::optional<std::string_view> value = std::nullopt);

inline GeoParameter UseSpheroid() { return Flag("use_spheroid", true); }

inline GeoParameter DecimalDigits(int32_t digits) {
  return Integer("maxdecimaldigits", digits);
}

GeoParameter OriginParameter();

struct GeoTraits {
  bind_scalar_function_t bind = GeoTypes::PropagateCRS;
  init_local_state_t state = nullptr;
  const irs::geo::PairRule* pairs = nullptr;
  function_statistics_t statistics = nullptr;
  bool never_fails = false;
  bool takes_null = false;
};

void AddParameters(FunctionSignature& signature,
                   std::vector<GeoParameter> parameters);

ScalarFunction MakeGeoFunction(GeometryAxes reads,
                               std::vector<GeoParameter> parameters,
                               LogicalType result, scalar_function_t execute,
                               const GeoTraits& traits = {});

inline constexpr auto kNoAxes = GeometryAxes::None();
inline constexpr auto kPlaneAxes = GeometryAxes::Of(VertexType::XY);
inline constexpr auto kSpaceAxes = GeometryAxes::Of(VertexType::XYZ);
inline constexpr GeometryAxes kAllAxes;

ScalarFunctionSet AsOperator(ScalarFunctionSet functions);

ScalarFunctionSet Overloads(std::vector<ScalarFunction> functions);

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

void RequireType(const irs::geo::GeometryRow& row, GeometryType type,
                 std::string_view function);

void RequireLines(const irs::geo::GeometryRow& row, std::string_view function);

irs::geo::Vertex RequirePoint(const irs::geo::GeometryRow& row,
                              std::string_view function);

double RequireFraction(double fraction, std::string_view function);

irs::geo::Spheroid SpheroidOf(const LogicalType& type);

Value ConstantArgument(BindScalarFunctionInput& input, idx_t argument);

std::optional<int32_t> ConstantInteger(BindScalarFunctionInput& input,
                                       idx_t argument);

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

template<typename Shape>
class ShapeArgument {
 public:
  void Begin(const Vector& rows) {
    _constant = rows.GetVectorType() == VectorType::CONSTANT_VECTOR;
    _row.reset();
    _seen.reset();
    if (!_constant || ConstantVector::IsNull(rows)) {
      return;
    }
    const auto blob = ConstantVector::GetData<string_t>(rows)->AsView();
    if (blob != _blob) {
      _blob = blob;
      _point.reset();
      _read = false;
      ++_changes;
    }
  }

  bool IsConstant() const noexcept { return _constant; }
  irs::geo::Vertex PointOf(const irs::geo::GeometryRow& row) {
    if (!_constant) {
      return irs::geo::PointOf(row);
    }
    if (!_point) {
      _point = irs::geo::PointOf(row);
    }
    return *_point;
  }
  bool IsRepeated(const irs::geo::GeometryRow& row) {
    const bool is_repeated = _constant || (_seen && row.IsSame(*_seen));
    _seen = row;
    return is_repeated;
  }
  uint64_t Changes() const noexcept { return _changes; }

  Shape& Of(const irs::geo::GeometryRow& row) {
    if (_constant ? _read : _row && row.IsSame(*_row)) {
      if constexpr (requires { _shape.PrepareToReuse(); }) {
        _shape.PrepareToReuse();
      }
      return _shape;
    }
    _shape.Read(row);
    _read = _constant;
    _row = row;
    return _shape;
  }

 private:
  Shape _shape;
  std::string _blob;
  std::optional<irs::geo::GeometryRow> _row;
  std::optional<irs::geo::GeometryRow> _seen;
  std::optional<irs::geo::Vertex> _point;
  uint64_t _changes = 0;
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

template<typename Value, typename Make>
auto OncePerValue(Make make) {
  using Made = std::invoke_result_t<Make&, const Value&>;
  return [make = std::move(make), last = std::optional<Value>{},
          made = std::optional<Made>{}](const Value& value) mutable -> Made& {
    if (value != last) {
      made.emplace(make(value));
      last = value;
    }
    return *made;
  };
}

struct GlobeState final : FunctionLocalState {
  bool MayMeet(const irs::geo::Globe& globe,
               const irs::geo::GeometryRow& left_row,
               const irs::geo::GeometryRow& right_row, double distance,
               bool use_spheroid);

  bool AreWithin(const irs::geo::Globe& globe,
                 const irs::geo::GeometryRow& left_row,
                 const irs::geo::GeometryRow& right_row, double limit,
                 bool use_spheroid) {
    return MayMeet(globe, left_row, right_row, limit, use_spheroid) &&
           distance.Within(globe, left.Of(left_row), right.Of(right_row),
                           {globe, limit, use_spheroid});
  }

  enum class Undecided : uint8_t {
    Ask,
    Measure,
  };

  template<typename IsNear>
  bool EvaluatePoints(const DataChunk& args, Vector& result,
                      const irs::geo::Globe& globe, double farthest,
                      bool use_spheroid, std::optional<double> decided_within,
                      Undecided undecided, IsNear&& is_near) {
    const bool on_left = left.IsConstant();
    if (on_left == right.IsConstant() || !(farthest >= 0) ||
        ConstantVector::IsNull(args.data[on_left ? 0 : 1])) {
      return false;
    }
    const auto count = args.size();
    const irs::geo::PointColumn points{args.data[on_left ? 1 : 0], count};
    if (!points.IsReadable()) {
      return false;
    }
    const irs::geo::GeometryRows left_rows{args.data[0]};
    const irs::geo::GeometryRows right_rows{args.data[1]};
    const irs::geo::GeometryRow constant{on_left ? left_rows : right_rows, 0};
    const auto& around = Around(constant, globe, farthest, use_spheroid);
    const auto& shape = (on_left ? left : right).Of(constant);
    const auto reach =
      decided_within
        ? std::optional<irs::geo::GlobeReach>{std::in_place, globe,
                                              *decided_within, use_spheroid,
                                              around.Latitudes()}
        : std::nullopt;
    result.SetVectorType(VectorType::FLAT_VECTOR);
    auto* out = FlatVector::GetDataMutableUnsafe<bool>(result);
    auto& valid = result.BufferMutable().GetValidityMask();
    const bool measures = undecided == Undecided::Measure && shape.IsPoint();
    constexpr idx_t kAtOnce = 64;
    std::array<irs::geo::Point, kAtOnce> degrees;
    std::array<S2Point, kAtOnce> places;
    std::array<idx_t, kAtOnce> rows;
    std::array<double, kAtOnce> meters;
    for (idx_t begin = 0; begin < count; begin += kAtOnce) {
      size_t near = 0;
      for (auto row = begin; row != std::min(count, begin + kAtOnce); ++row) {
        if (!points.IsValid(row)) {
          valid.SetInvalid(row);
          continue;
        }
        out[row] = false;
        degrees[near] = points.At(row);
        rows[near] = row;
        near += around.MayHold(degrees[near]);
      }
      if (reach) {
        irs::geo::PointsAt({degrees.data(), near}, places.data());
      }
      size_t open = 0;
      for (size_t at = 0; at != near; ++at) {
        const auto row = rows[at];
        const auto decided =
          reach ? distance.IsNear(shape, places[at], *reach) : std::nullopt;
        if (decided) {
          out[row] = *decided;
        } else if (measures) {
          degrees[open] = degrees[at];
          rows[open++] = row;
        } else {
          out[row] = is_near({left_rows, row}, {right_rows, row});
        }
      }
      if (open != 0) {
        const auto center = shape.DegreesAt(0);
        globe.Distances({&center, 1}, {degrees.data(), open}, use_spheroid,
                        meters.data());
        for (size_t at = 0; at != open; ++at) {
          out[rows[at]] = irs::geo::Globe::Rounded(meters[at]) <= farthest;
        }
      }
    }
    FlatVector::SetSize(result, count);
    return true;
  }

  ShapeArgument<irs::geo::GlobeShape> left;
  ShapeArgument<irs::geo::GlobeShape> right;
  irs::geo::GlobeDistance distance;

 private:
  const irs::geo::GlobeSurroundings& Around(const irs::geo::GeometryRow& row,
                                            const irs::geo::Globe& globe,
                                            double farthest, bool use_spheroid);

  struct Asked {
    bool operator==(const Asked&) const = default;

    const void* shape = nullptr;
    uint64_t changes = 0;
    double distance = 0;
    bool use_spheroid = false;
  };

  Asked _asked;
  irs::geo::GlobeSurroundings _surroundings;
};

}  // namespace duckdb
