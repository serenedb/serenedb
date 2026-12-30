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

#include <algorithm>
#include <array>
#include <cmath>
#include <functional>
#include <numbers>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/centroid.hpp"
#include "iresearch/utils/geo/measures.hpp"
#include "iresearch/utils/geo/nearest_edge.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"
#include "iresearch/utils/geo/point_column.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/json_shapes.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/types/geometry_casts.hpp"
#include "server/planner/expression/constant.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::Globe;
using irs::geo::GlobeShape;
using irs::geo::Nearest;
using irs::geo::PlaneShape;
using irs::geo::PointColumn;
using irs::geo::ShapeWriter;
using irs::geo::ThrowNegativeDistance;

struct PlaneState final : FunctionLocalState {
  double Between(const GeometryRow& left_row, const GeometryRow& right_row,
                 double enough, double farthest) {
    const bool from_left = left_row.IsPoint();
    if (from_left || right_row.IsPoint()) {
      const auto point =
        from_left ? left.PointOf(left_row) : right.PointOf(right_row);
      if (point.empty) {
        return std::numeric_limits<double>::infinity();
      }
      const irs::geo::Point at{point.at[0], point.at[1]};
      const auto& other = from_left ? right_row : left_row;
      auto& argument = from_left ? right : left;
      if (at.IsFinite()) {
        irs::geo::DistanceToPoint found{at, enough, farthest};
        if (argument.IsRepeated(other)) {
          found.ReadPrepared(argument.Of(other), edges);
        } else {
          other.Read(found);
        }
        if (const auto distance = found.Found()) {
          return *distance;
        }
      }
    }
    return distance
      .Between(left.Of(left_row), right.Of(right_row), enough, farthest)
      .distance;
  }

  ShapeArgument<PlaneShape> left;
  ShapeArgument<PlaneShape> right;
  irs::geo::PlaneDistance distance;
  irs::geo::NearestEdge edges;
};

template<typename Result, typename OnColumns>
bool WithPoints(const DataChunk& args, Vector& result, OnColumns&& on_columns) {
  if (irs::geo::AreConstant(ArgumentsOf(args).first(2))) {
    return false;
  }
  const auto count = args.size();
  const PointColumn left{args.data[0], count};
  if (!left.IsReadable()) {
    return false;
  }
  const PointColumn right{args.data[1], count};
  if (!right.IsReadable()) {
    return false;
  }
  result.SetVectorType(VectorType::FLAT_VECTOR);
  on_columns(left, right, FlatVector::GetDataMutableUnsafe<Result>(result),
             result.BufferMutable().GetValidityMask());
  FlatVector::SetSize(result, count);
  return true;
}

template<typename Result, typename OnSquared, typename OnNothing>
bool EvaluatePoints(const DataChunk& args, Vector& result,
                    OnSquared&& on_squared, OnNothing&& on_nothing) {
  return WithPoints<Result>(
    args, result,
    [&](const PointColumn& left, const PointColumn& right, Result* out,
        ValidityMask& valid) {
      for (idx_t row = 0; row != args.size(); ++row) {
        if (!left.IsValid(row) || !right.IsValid(row)) {
          valid.SetInvalid(row);
          continue;
        }
        const auto squared = irs::geo::SquaredGap(left.At(row), right.At(row));
        if (!(squared < std::numeric_limits<double>::infinity())) [[unlikely]] {
          on_nothing(out, valid, row);
        } else {
          out[row] = on_squared(squared);
        }
      }
    });
}

template<typename Finish>
bool EvaluatePointsOnGlobe(const DataChunk& args, Vector& result,
                           const Globe& globe, bool use_spheroid,
                           Finish&& finish) {
  const auto is_constant = [&](size_t side) {
    return args.data[side].GetVectorType() == VectorType::CONSTANT_VECTOR;
  };
  return WithPoints<double>(
    args, result,
    [&](const PointColumn& left, const PointColumn& right, double* out,
        ValidityMask& valid) {
      constexpr idx_t kAtOnce = 256;
      std::array<irs::geo::Point, kAtOnce> from;
      std::array<irs::geo::Point, kAtOnce> to;
      std::array<double, kAtOnce> meters;
      std::array<idx_t, kAtOnce> rows;
      const auto count = args.size();
      for (idx_t begin = 0; begin < count; begin += kAtOnce) {
        size_t found = 0;
        for (auto row = begin; row != std::min(count, begin + kAtOnce); ++row) {
          if (!left.IsValid(row) || !right.IsValid(row) ||
              PointColumn::IsEmpty(left.At(row)) ||
              PointColumn::IsEmpty(right.At(row))) {
            valid.SetInvalid(row);
            continue;
          }
          from[found] = left.At(row);
          to[found] = right.At(row);
          rows[found++] = row;
        }
        if (found == 0) {
          continue;
        }
        if (is_constant(1)) {
          globe.Distances({to.data(), 1}, {from.data(), found}, use_spheroid,
                          meters.data());
        } else {
          globe.Distances({from.data(), is_constant(0) ? 1 : found},
                          {to.data(), found}, use_spheroid, meters.data());
        }
        for (size_t at = 0; at != found; ++at) {
          out[rows[at]] = finish(meters[at]);
        }
      }
    });
}

std::optional<double> DistanceOf(const Nearest& nearest) {
  return nearest.IsNothing() ? std::nullopt : std::optional{nearest.distance};
}

void PlaneDistances(DataChunk& args, ExpressionState& state, Vector& result) {
  if (EvaluatePoints<double>(
        args, result, [](double squared) { return std::sqrt(squared); },
        [](double*, ValidityMask& valid, idx_t row) {
          valid.SetInvalid(row);
        })) {
    return;
  }
  auto& own = BeginChunk<PlaneState>(args, state);
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      const auto distance =
        own.Between(left, right, /*enough=*/0,
                    /*farthest=*/std::numeric_limits<double>::infinity());
      return std::isinf(distance) ? std::nullopt : std::optional{distance};
    },
    irs::geo::kByShape);
}

void PlaneWithin(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& limits = args.data[2];
  if (limits.GetVectorType() == VectorType::CONSTANT_VECTOR &&
      !ConstantVector::IsNull(limits)) {
    const auto limit = *ConstantVector::GetData<double>(limits);
    if (limit < 0) {
      ThrowNegativeDistance();
    }
    if (EvaluatePoints<bool>(
          args, result,
          [&](double squared) { return std::sqrt(squared) <= limit; },
          [](bool* out, ValidityMask&, idx_t row) { out[row] = false; })) {
      return;
    }
  }
  auto& own = BeginChunk<PlaneState>(args, state);
  Evaluate<bool, GeometryRow, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right, double limit) {
      if (limit < 0) {
        ThrowNegativeDistance();
      }
      const auto distance = own.Between(left, right, limit, limit);
      return distance <= limit && !std::isinf(distance);
    },
    irs::geo::kByShape);
}

void PlaneFarthest(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<PlaneState>(args, state);
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left_row, const GeometryRow& right_row) {
      const auto& left = own.left.Of(left_row);
      const auto& right = own.right.Of(right_row);
      return DistanceOf(irs::geo::PlaneDistance::Farthest(left, right));
    });
}

enum class Ends : uint8_t {
  Point,
  Line,
};

string_t Write(ShapeWriter& writer, Ends ends, const irs::geo::Point& left,
               const irs::geo::Point& right) {
  return ends == Ends::Point
           ? writer.Point(left)
           : writer.Line(std::array<irs::geo::Point, 2>{left, right});
}

template<Ends E, bool Farthest>
void PlaneEnds(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<PlaneState>(args, state);
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left_row,
        const GeometryRow& right_row) -> std::optional<string_t> {
      const auto& left = own.left.Of(left_row);
      const auto& right = own.right.Of(right_row);
      const auto nearest = Farthest
                             ? irs::geo::PlaneDistance::Farthest(left, right)
                             : own.distance.Between(left, right);
      if (nearest.IsNothing()) {
        return std::nullopt;
      }
      return Write(writer, E, nearest.left, nearest.right);
    },
    irs::geo::kByShape);
}

template<typename Measure>
std::optional<double> GlobeDistanceOf(GlobeState& own,
                                      const GeometryRow& left_row,
                                      const GeometryRow& right_row,
                                      Measure&& measure) {
  if (left_row.IsPoint() && right_row.IsPoint()) {
    const auto left = PointOf(left_row);
    const auto right = PointOf(right_row);
    if (left.empty || right.empty) {
      return std::nullopt;
    }
    return measure(irs::geo::Point{left.at[0], left.at[1]},
                   irs::geo::Point{right.at[0], right.at[1]});
  }
  const auto nearest = own.distance.Between(
    own.left.Of(left_row), own.right.Of(right_row), S1ChordAngle::Infinity());
  return nearest ? std::optional<double>{measure(nearest->left, nearest->right)}
                 : std::nullopt;
}

void GlobeDistances(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& globe = GlobeData::Get(state);
  if (const auto option = ArgumentsOf(args).subspan(2, 1);
      irs::geo::AreConstant(option) && !ConstantVector::IsNull(option[0]) &&
      EvaluatePointsOnGlobe(args, result, globe,
                            *ConstantVector::GetData<bool>(option[0]),
                            Globe::Rounded)) {
    return;
  }
  irs::geo::GlobeMeter meter{globe};
  auto& own = BeginChunk<GlobeState>(args, state);
  Evaluate<double, GeometryRow, GeometryRow, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right, bool use_spheroid) {
      return GlobeDistanceOf(
        own, left, right,
        [&](const irs::geo::Point& from, const irs::geo::Point& to) {
          return Globe::Rounded(meter.Distance(from, to, use_spheroid));
        });
    });
}

void SphereDistances(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& globe = GlobeData::Get(state);
  if (EvaluatePointsOnGlobe(args, result, globe, /*use_spheroid=*/false,
                            std::identity{})) {
    return;
  }
  irs::geo::GlobeMeter meter{globe};
  auto& own = BeginChunk<GlobeState>(args, state);
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      return GlobeDistanceOf(
        own, left, right,
        [&](const irs::geo::Point& from, const irs::geo::Point& to) {
          return meter.Distance(from, to, /*use_spheroid=*/false);
        });
    });
}

std::optional<irs::geo::Point> CentroidOf(
  ShapeArgument<irs::geo::GlobeShape>& argument, const GeometryRow& row) {
  if (!row.IsPoint()) {
    return irs::geo::CentroidOnGlobe(argument.Of(row));
  }
  const auto point = PointOf(row);
  return point.empty ? std::nullopt
                     : std::optional{irs::geo::Point{point.at[0], point.at[1]}};
}

std::optional<double> DistanceOfCentroids(irs::geo::GlobeMeter& meter,
                                          GlobeState& own,
                                          const GeometryRow& left_row,
                                          const GeometryRow& right_row) {
  const auto left = CentroidOf(own.left, left_row);
  const auto right = CentroidOf(own.right, right_row);
  return left && right ? std::optional{meter.Distance(*left, *right,
                                                      /*use_spheroid=*/false)}
                       : std::nullopt;
}

void DistancesOfCentroids(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  irs::geo::GlobeMeter meter{GlobeData::Get(state)};
  auto& own = BeginChunk<GlobeState>(args, state);
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      return DistanceOfCentroids(meter, own, left, right);
    });
}

void AreCentroidsBetween(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  irs::geo::GlobeMeter meter{GlobeData::Get(state)};
  auto& own = BeginChunk<GlobeState>(args, state);
  Evaluate<bool, GeometryRow, GeometryRow, double, double, bool, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right, double min,
        double max, bool with_min, bool with_max) -> std::optional<bool> {
      const auto distance = DistanceOfCentroids(meter, own, left, right);
      if (!distance) {
        return std::nullopt;
      }
      return (with_min ? *distance >= min : *distance > min) &&
             (with_max ? *distance <= max : *distance < max);
    });
}

void GlobeWithin(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& globe = GlobeData::Get(state);
  auto& own = BeginChunk<GlobeState>(args, state);
  const auto options = ArgumentsOf(args).last(2);
  if (irs::geo::AreConstant(options) && !ConstantVector::IsNull(options[0]) &&
      !ConstantVector::IsNull(options[1])) {
    const auto limit = *ConstantVector::GetData<double>(options[0]);
    const auto use_spheroid = *ConstantVector::GetData<bool>(options[1]);
    if (own.EvaluatePoints(
          args, result, globe, limit, use_spheroid,
          irs::geo::GlobeReach{globe, limit, use_spheroid},
          [&](const GeometryRow& left, const GeometryRow& right) {
            return own.distance.Within(globe, own.left.Of(left),
                                       own.right.Of(right), limit,
                                       use_spheroid);
          })) {
      return;
    }
  }
  Evaluate<bool, GeometryRow, GeometryRow, double, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right, double limit,
        bool use_spheroid) {
      return own.AreWithin(globe, left, right, limit, use_spheroid);
    },
    irs::geo::kByShape);
}

template<Ends E>
void GlobeEnds(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<GlobeState>(args, state);
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, GeometryRow, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right,
        bool) -> std::optional<string_t> {
      const auto nearest = own.distance.Between(
        own.left.Of(left), own.right.Of(right), S1ChordAngle::Infinity());
      return nearest
               ? std::optional{Write(writer, E, nearest->left, nearest->right)}
               : std::nullopt;
    });
}

irs::geo::Spheroid ParseSpheroid(std::string_view text) {
  if (const auto spheroid = irs::geo::Spheroid::Read(text)) {
    return *spheroid;
  }
  THROW_SQL_ERROR_FROM_DATA(irs::pg::InvalidSpheroid(text));
}

void DistanceSphere(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<GlobeState>(args, state);
  Evaluate<double, GeometryRow, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right, double radius) {
      const Globe globe{irs::geo::Spheroid{radius, 0}};
      return GlobeDistanceOf(
        own, left, right,
        [&](const irs::geo::Point& from, const irs::geo::Point& to) {
          return globe.Distance(from, to, /*use_spheroid=*/false);
        });
    });
}

void RoundedDistanceSphere(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  const auto& globe = GlobeData::Get(state);
  if (EvaluatePointsOnGlobe(args, result, globe, /*use_spheroid=*/false,
                            Globe::Rounded)) {
    return;
  }
  irs::geo::GlobeMeter meter{globe};
  auto& own = BeginChunk<GlobeState>(args, state);
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      return GlobeDistanceOf(
        own, left, right,
        [&](const irs::geo::Point& from, const irs::geo::Point& to) {
          return Globe::Rounded(
            meter.Distance(from, to, /*use_spheroid=*/false));
        });
    });
}

void DistanceSpheroid(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<GlobeState>(args, state);
  const auto distance = [&](const Globe& globe, const GeometryRow& left,
                            const GeometryRow& right) {
    return GlobeDistanceOf(
      own, left, right,
      [&](const irs::geo::Point& from, const irs::geo::Point& to) {
        return globe.Distance(from, to, /*use_spheroid=*/true);
      });
  };
  if (args.ColumnCount() == 2) {
    const auto& globe = GlobeData::Get(state);
    if (EvaluatePointsOnGlobe(args, result, globe, /*use_spheroid=*/true,
                              std::identity{})) {
      return;
    }
    Evaluate<double, GeometryRow, GeometryRow>(
      ArgumentsOf(args), args.size(), result,
      [&](const GeometryRow& left, const GeometryRow& right) {
        return distance(globe, left, right);
      });
    return;
  }
  Evaluate<double, GeometryRow, GeometryRow, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right,
        const string_t& spheroid) {
      return distance(Globe{ParseSpheroid(spheroid.AsView())}, left, right);
    });
}

template<bool WithHeights>
void LengthSpheroid(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<double, GeometryRow, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const string_t& text) {
      const auto spheroid = ParseSpheroid(text.AsView());
      return irs::geo::LengthOnSpheroid(row, spheroid, WithHeights);
    });
}

using MoreParameters = std::vector<GeoParameter>;

template<bool WithHeights>
ScalarFunction OfSpheroidLength() {
  return MakeGeoFunction(MoreParameters{{"geog", LogicalType::GEOGRAPHY()},
                                        {"spheroid", LogicalType::VARCHAR}},
                         LogicalType::DOUBLE, LengthSpheroid<WithHeights>);
}

GeometryAxes AxesFor(const LogicalType& result) {
  return GeoType::IsGeo(result) ? GeometryAxes{} : kPlaneAxes;
}

ScalarFunction OfPlane(LogicalType result, scalar_function_t execute,
                       const MoreParameters& more = {}) {
  MoreParameters parameters{{"geom1", LogicalType::GEOMETRY()},
                            {"geom2", LogicalType::GEOMETRY()}};
  parameters.append_range(more);
  const auto axes = AxesFor(result);
  auto function = MakeGeoFunction(parameters, std::move(result), execute,
                                  GeoTypes::PropagateCRS);
  function.SetInitStateCallback(InitGeoState<PlaneState>);
  return ReadsOnly(axes, std::move(function));
}

ScalarFunction OfGlobe(LogicalType result, scalar_function_t execute,
                       const MoreParameters& more = {}) {
  MoreParameters parameters{{"geog1", LogicalType::GEOGRAPHY()},
                            {"geog2", LogicalType::GEOGRAPHY()}};
  parameters.append_range(more);
  const auto axes = AxesFor(result);
  auto function =
    MakeGeoFunction(parameters, std::move(result), execute, GlobeData::Bind);
  function.SetInitStateCallback(InitGeoState<GlobeState>);
  return ReadsOnly(axes, std::move(function));
}

std::unique_ptr<FunctionData> BindPlaneWithin(BindScalarFunctionInput& input) {
  const auto& distance = *input.GetArguments()[2];
  if (distance.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    const auto& value = downCast<BoundConstantExpression>(distance).GetValue();
    if (value.IsNull() || value.GetValue<double>() >= 0) {
      input.GetBoundFunction().SetErrorMode(FunctionErrors::CANNOT_ERROR);
    }
  }
  return GeoTypes::PropagateCRS(input);
}

template<Ends E>
ScalarFunctionSet NearestEnds() {
  ScalarFunctionSet set;
  set.AddFunction(OfPlane(LogicalType::GEOMETRY(), PlaneEnds<E, false>));
  set.AddFunction(
    OfGlobe(LogicalType::GEOGRAPHY(), GlobeEnds<E>, {UseSpheroid()}));
  return set;
}

ScalarFunction DistanceOnPlane() {
  auto function = NeverFailing(OfPlane(LogicalType::DOUBLE, PlaneDistances));
  function.SetDefinedByCallbacks();
  return function;
}

}  // namespace

ScalarFunctionSet StDistanceFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(DistanceOnPlane());
  set.AddFunction(NeverFailing(
    OfGlobe(LogicalType::DOUBLE, GlobeDistances, {UseSpheroid()})));
  AddOverJson(set, LogicalType::DOUBLE, std::array{UseSpheroid()});
  return set;
}

ScalarFunctionSet GeoDistanceFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(DistanceOnPlane());
  set.AddFunction(NeverFailing(OfGlobe(LogicalType::DOUBLE, SphereDistances)));
  return AsOperator(std::move(set));
}

ScalarFunctionSet StDwithinFun::GetFunctions() {
  const GeoParameter tolerance{"tolerance", LogicalType::DOUBLE};
  ScalarFunctionSet set;
  const auto add = [&](ScalarFunction function) {
    function.SetFilterPruneCallback(PruneByDistance);
    set.AddFunction(std::move(function));
  };
  auto on_plane = OfPlane(LogicalType::BOOLEAN, PlaneWithin, {tolerance});
  on_plane.SetBindCallback(BindPlaneWithin);
  add(std::move(on_plane));
  add(NeverFailing(
    OfGlobe(LogicalType::BOOLEAN, GlobeWithin, {tolerance, UseSpheroid()})));
  AddOverJson(set, LogicalType::BOOLEAN, std::array{tolerance, UseSpheroid()});
  return set;
}

ScalarFunctionSet StDistanceCentroidFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(OfGlobe(LogicalType::DOUBLE, DistancesOfCentroids));
  AddOverJson(set, LogicalType::DOUBLE);
  return set;
}

ScalarFunctionSet StDistanceBetweenFun::GetFunctions() {
  const MoreParameters range{
    {"min", LogicalType::DOUBLE},
    {"max", LogicalType::DOUBLE},
    {"incl_min", LogicalType::BOOLEAN, Value::BOOLEAN(true)},
    {"incl_max", LogicalType::BOOLEAN, Value::BOOLEAN(true)}};
  ScalarFunctionSet set;
  set.AddFunction(OfGlobe(LogicalType::BOOLEAN, AreCentroidsBetween, range));
  AddOverJson(set, LogicalType::BOOLEAN, range);
  return set;
}

ScalarFunction StMaxdistanceFun::GetFunction() {
  return NeverFailing(OfPlane(LogicalType::DOUBLE, PlaneFarthest));
}

ScalarFunctionSet StClosestpointFun::GetFunctions() {
  return NearestEnds<Ends::Point>();
}

ScalarFunctionSet StShortestlineFun::GetFunctions() {
  return NearestEnds<Ends::Line>();
}

ScalarFunction StLongestlineFun::GetFunction() {
  return OfPlane(LogicalType::GEOMETRY(), PlaneEnds<Ends::Line, true>);
}

ScalarFunctionSet StDistancesphereFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(
    NeverFailing(OfGlobe(LogicalType::DOUBLE, RoundedDistanceSphere)));
  set.AddFunction(OfGlobe(LogicalType::DOUBLE, DistanceSphere,
                          {{"radius", LogicalType::DOUBLE}}));
  return set;
}

ScalarFunctionSet StDistancespheroidFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(OfGlobe(LogicalType::DOUBLE, DistanceSpheroid));
  set.AddFunction(OfGlobe(LogicalType::DOUBLE, DistanceSpheroid,
                          {{"spheroid", LogicalType::VARCHAR}}));
  return set;
}

ScalarFunction StLengthspheroidFun::GetFunction() {
  return OfSpheroidLength<true>();
}

ScalarFunction StLength2DspheroidFun::GetFunction() {
  return OfSpheroidLength<false>();
}

}  // namespace duckdb
