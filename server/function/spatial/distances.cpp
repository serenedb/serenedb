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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <numbers>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/centroid.hpp"
#include "iresearch/utils/geo/measures.hpp"
#include "iresearch/utils/geo/nearest_edge.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"
#include "iresearch/utils/geo/point_column.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/types/geometry_casts.hpp"
#include "server/planner/expression/constant.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::Extent;
using irs::geo::GeometryRow;
using irs::geo::Globe;
using irs::geo::GlobeShape;
using irs::geo::Nearest;
using irs::geo::PairRule;
using irs::geo::PlaneShape;
using irs::geo::PointColumn;
using irs::geo::ShapeWriter;
using irs::geo::ThrowNegativeDistance;
using irs::geo::Vertex;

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
      const auto at = point.Place();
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
  const irs::geo::GeometryRows left_rows{args.data[0]};
  const PointColumn left{left_rows, count};
  if (!left.IsReadable()) {
    return false;
  }
  const irs::geo::GeometryRows right_rows{args.data[1]};
  const PointColumn right{right_rows, count};
  if (!right.IsReadable()) {
    return false;
  }
  result.SetVectorType(VectorType::FLAT_VECTOR);
  on_columns(left, right, FlatVector::GetDataMutableUnsafe<Result>(result),
             result.BufferMutable().GetValidityMask());
  FlatVector::SetSize(result, count);
  return true;
}

template<typename Result, typename OnSquared, typename OnGap>
bool EvaluatePoints(const DataChunk& args, Vector& result,
                    OnSquared&& on_squared, OnGap&& on_gap) {
  return WithPoints<Result>(
    args, result,
    [&](const PointColumn& left, const PointColumn& right, Result* out,
        ValidityMask& valid) {
      for (idx_t row = 0; row != args.size(); ++row) {
        if (!left.IsValid(row) || !right.IsValid(row)) {
          valid.SetInvalid(row);
          continue;
        }
        const auto from = left.At(row);
        const auto to = right.At(row);
        const auto squared = irs::geo::SquaredGap(from, to);
        if (squared > irs::geo::kLeastSquared &&
            squared < irs::geo::kMostSquared) [[likely]] {
          out[row] = on_squared(squared);
        } else {
          on_gap(out, valid, row, irs::geo::GapBetween(from, to));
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
        [](double* out, ValidityMask& valid, idx_t row, double gap) {
          out[row] = gap;
          if (!std::isfinite(gap)) {
            valid.SetInvalid(row);
          }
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
    const auto within = irs::geo::SquareWithin(limit);
    if (EvaluatePoints<bool>(
          args, result, [&](double squared) { return squared <= within; },
          [&](bool* out, ValidityMask&, idx_t row, double gap) {
            out[row] = std::isfinite(gap) && gap <= limit;
          })) {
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
      return DistanceOf(own.distance.Farthest(left, right));
    });
}

enum class Ends : uint8_t {
  Point,
  Line,
};

template<Ends E>
using EndsOf = std::conditional_t<E == Ends::Point, Vertex, string_t>;

template<Ends E>
EndsOf<E> Write(ShapeWriter& writer, const irs::geo::Point& left,
                const irs::geo::Point& right) {
  if constexpr (E == Ends::Point) {
    return Vertex::Of(left);
  } else {
    return writer.Line(std::array{left, right});
  }
}

template<Ends E, bool Farthest>
void PlaneEnds(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<PlaneState>(args, state);
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<EndsOf<E>, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left_row,
        const GeometryRow& right_row) -> std::optional<EndsOf<E>> {
      const auto& left = own.left.Of(left_row);
      const auto& right = own.right.Of(right_row);
      const auto nearest = Farthest ? own.distance.Farthest(left, right)
                                    : own.distance.Between(left, right);
      if (nearest.IsNothing()) {
        return std::nullopt;
      }
      return Write<E>(writer, nearest.left, nearest.right);
    },
    irs::geo::kByShape);
}

double Unrounded(double meters) noexcept { return meters; }

std::optional<double> MetersBetween(GlobeState& own,
                                    irs::geo::GlobeMeter& meter,
                                    const GeometryRow& left_row,
                                    const GeometryRow& right_row,
                                    bool use_spheroid) {
  if (left_row.IsPoint() && right_row.IsPoint()) {
    const auto left = PointOf(left_row);
    const auto right = PointOf(right_row);
    if (left.empty || right.empty) {
      return std::nullopt;
    }
    return meter.Distance(left.Place(), right.Place(), use_spheroid);
  }
  const auto nearest =
    own.distance.Between(meter.OfGlobe(), own.left.Of(left_row),
                         own.right.Of(right_row), use_spheroid);
  return nearest ? std::optional{nearest->meters} : std::nullopt;
}

class NearestPlaces {
 public:
  bool Add(GlobeState& own, const Globe& globe, const GeometryRow& left_row,
           const GeometryRow& right_row, bool use_spheroid) {
    if (left_row.IsPoint() && right_row.IsPoint()) {
      const auto left = PointOf(left_row);
      const auto right = PointOf(right_row);
      if (left.empty || right.empty) {
        return false;
      }
      _places.Add(left.Place(), right.Place());
    } else if (!own.distance.AddNearest(globe, own.left.Of(left_row),
                                        own.right.Of(right_row), use_spheroid,
                                        _places)) {
      return false;
    }
    _ends[_rows++] = _places.Count();
    return true;
  }

  template<auto Finish>
  void Measure(const Globe& globe, bool use_spheroid, Vector& result) {
    if (_rows == 0) {
      return;
    }
    _meters.resize(_places.Count());
    std::span<const irs::geo::Point> from{_places.left};
    std::span<const irs::geo::Point> to{_places.right};
    const auto is_one = [](std::span<const irs::geo::Point> places) {
      return absl::c_all_of(places, [&](const irs::geo::Point& place) {
        return place == places.front();
      });
    };
    if (is_one(to)) {
      std::swap(from, to);
    }
    if (is_one(from)) {
      from = from.first(1);
    }
    globe.Distances(from, to, use_spheroid, _meters.data());
    const auto& valid = result.BufferMutable().GetValidityMask();
    auto* const out = FlatVector::GetDataMutableUnsafe<double>(result);
    size_t place = 0;
    for (idx_t row = 0, measured = 0; measured != _rows; ++row) {
      if (!valid.RowIsValid(row)) {
        continue;
      }
      auto least = std::numeric_limits<double>::infinity();
      for (const auto end = _ends[measured++]; place != end; ++place) {
        least = std::min(least, _meters[place]);
      }
      out[row] = Finish(least);
    }
  }

 private:
  irs::geo::GlobePlaces _places;
  irs::ScratchVector<double> _meters;
  std::array<size_t, STANDARD_VECTOR_SIZE> _ends;
  size_t _rows = 0;
};

template<auto Finish>
void MeasureOnGlobe(DataChunk& args, ExpressionState& state, Vector& result,
                    const Globe& globe, bool use_spheroid) {
  if (EvaluatePointsOnGlobe(args, result, globe, use_spheroid, Finish)) {
    return;
  }
  auto& own = BeginChunk<GlobeState>(args, state);
  NearestPlaces nearest;
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      return nearest.Add(own, globe, left, right, use_spheroid)
               ? std::optional{0.0}
               : std::nullopt;
    });
  nearest.Measure<Finish>(globe, use_spheroid, result);
}

void GlobeDistances(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& globe = GlobeData::Get(state);
  if (const auto option = ArgumentsOf(args).subspan(2, 1);
      irs::geo::AreConstant(option) && !ConstantVector::IsNull(option[0])) {
    MeasureOnGlobe<Globe::Rounded>(args, state, result, globe,
                                   *ConstantVector::GetData<bool>(option[0]));
    return;
  }
  irs::geo::GlobeMeter meter{globe};
  auto& own = BeginChunk<GlobeState>(args, state);
  Evaluate<double, GeometryRow, GeometryRow, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right, bool use_spheroid) {
      return MetersBetween(own, meter, left, right, use_spheroid)
        .transform(Globe::Rounded);
    });
}

template<bool UseSpheroid, auto Finish>
void DistancesOnOwnGlobe(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  MeasureOnGlobe<Finish>(args, state, result, GlobeData::Get(state),
                         UseSpheroid);
}

template<typename Body, typename GlobeOf>
void MeasureOnBodies(DataChunk& args, ExpressionState& state, Vector& result,
                     bool use_spheroid, const GlobeOf& globe_of) {
  if (const auto body = ArgumentsOf(args).subspan(2, 1);
      irs::geo::AreConstant(body) && !ConstantVector::IsNull(body[0])) {
    MeasureOnGlobe<Unrounded>(args, state, result,
                              globe_of(*ConstantVector::GetData<Body>(body[0])),
                              use_spheroid);
    return;
  }
  auto& own = BeginChunk<GlobeState>(args, state);
  auto meter_of = OncePerValue<Body>(
    [&](const Body& body) { return irs::geo::GlobeMeter{globe_of(body)}; });
  Evaluate<double, GeometryRow, GeometryRow, Body>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right, const Body& body) {
      return MetersBetween(own, meter_of(body), left, right, use_spheroid);
    });
}

std::optional<irs::geo::Point> CentroidOf(
  ShapeArgument<irs::geo::GlobeShape>& argument, const GeometryRow& row) {
  if (!row.IsPoint()) {
    return irs::geo::CentroidOnGlobe(argument.Of(row));
  }
  const auto point = PointOf(row);
  return point.empty ? std::nullopt : std::optional{point.Place()};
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
          /*decided_within=*/limit, GlobeState::Undecided::Measure,
          [&, reach = irs::geo::GlobeReach{globe, limit, use_spheroid}](
            const GeometryRow& left, const GeometryRow& right) {
            return own.distance.Within(globe, own.left.Of(left),
                                       own.right.Of(right), reach);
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
  const auto& globe = GlobeData::Get(state);
  auto& own = BeginChunk<GlobeState>(args, state);
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<EndsOf<E>, GeometryRow, GeometryRow, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right,
        bool use_spheroid) -> std::optional<EndsOf<E>> {
      const auto nearest = own.distance.Between(
        globe, own.left.Of(left), own.right.Of(right), use_spheroid);
      return nearest
               ? std::optional{Write<E>(writer, nearest->left, nearest->right)}
               : std::nullopt;
    });
}

irs::geo::Spheroid ParseSpheroid(const string_t& text) {
  if (const auto spheroid = irs::geo::Spheroid::Read(text.AsView())) {
    return *spheroid;
  }
  irs::ThrowSqlError(irs::pg::InvalidSpheroid(text.AsView()));
}

void DistancesOnSphereOf(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  MeasureOnBodies<double>(
    args, state, result, /*use_spheroid=*/false,
    [](double radius) { return Globe{irs::geo::Spheroid{radius, 0}}; });
}

void DistancesOnSpheroidOf(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  MeasureOnBodies<string_t>(
    args, state, result, /*use_spheroid=*/true,
    [](const string_t& text) { return Globe{ParseSpheroid(text)}; });
}

template<bool WithHeights>
void LengthSpheroid(DataChunk& args, ExpressionState&, Vector& result) {
  auto spheroid_of = OncePerValue<string_t>(ParseSpheroid);
  Evaluate<double, GeometryRow, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const string_t& text) {
      return irs::geo::LengthOnSpheroid(row, spheroid_of(text), WithHeights);
    });
}

template<bool WithHeights>
ScalarFunction OfSpheroidLength() {
  return MakeGeoFunction(WithHeights ? kSpaceAxes : kPlaneAxes,
                         {Geog(), Text("spheroid")}, LogicalType::DOUBLE,
                         LengthSpheroid<WithHeights>);
}

ScalarFunction OfPlane(LogicalType result, scalar_function_t execute,
                       const PairRule* pairs, bool never_fails = false) {
  return MakeGeoFunction(kPlaneAxes, {Geom("geom1"), Geom("geom2")},
                         std::move(result), execute,
                         {.bind = PairData::Bind,
                          .state = InitPairState<PlaneState>,
                          .pairs = pairs,
                          .never_fails = never_fails});
}

ScalarFunction OfGlobe(LogicalType result, scalar_function_t execute,
                       std::vector<GeoParameter> more, const PairRule* pairs,
                       bool never_fails = false) {
  std::vector<GeoParameter> parameters{Geog("geog1"), Geog("geog2")};
  parameters.append_range(std::move(more));
  return MakeGeoFunction(kPlaneAxes, std::move(parameters), std::move(result),
                         execute,
                         {.bind = GlobeData::Bind,
                          .state = InitPairState<GlobeState>,
                          .pairs = pairs,
                          .never_fails = never_fails});
}

std::unique_ptr<FunctionData> BindPlaneWithin(BindScalarFunctionInput& input) {
  const auto& distance = *input.GetArguments()[2];
  if (distance.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    const auto& value = downCast<BoundConstantExpression>(distance).GetValue();
    if (value.IsNull() || value.GetValue<double>() >= 0) {
      input.GetBoundFunction().SetErrorMode(FunctionErrors::CANNOT_ERROR);
    }
  }
  return PairData::Bind(input);
}

template<Ends E>
ScalarFunctionSet NearestEnds() {
  return Overloads({
    OfPlane(LogicalType::GEOMETRY(), PlaneEnds<E, false>, nullptr),
    OfGlobe(LogicalType::GEOGRAPHY(), GlobeEnds<E>, {UseSpheroid()}, nullptr),
  });
}

constexpr std::string_view kWithinName = "st_dwithin";

constexpr PairRule kDistance{
  .within = kWithinName,
  .answer = PairRule::Answer::Distance,
  .holds_inside = true,
};
constexpr PairRule kDistanceOnGlobe{
  .within = kWithinName,
  .answer = PairRule::Answer::Distance,
  .use_spheroid = 2,
  .holds_inside = true,
  .is_rounded = true,
};
constexpr PairRule kDistanceOnSphere{
  .within = kWithinName,
  .answer = PairRule::Answer::Distance,
  .holds_inside = true,
  .is_rounded = true,
};
constexpr PairRule kDistanceOnSphereOf{
  .answer = PairRule::Answer::Distance,
  .radius = 2,
  .holds_inside = true,
};
constexpr PairRule kDistanceOnSpheroid{
  .within = kWithinName,
  .answer = PairRule::Answer::Distance,
  .holds_inside = true,
  .is_on_spheroid = true,
};
constexpr PairRule kFarthest{
  .answer = PairRule::Answer::Distance,
  .extent = Extent::Farthest,
  .holds_inside = true,
};
constexpr PairRule kDistanceOfCentroids{
  .answer = PairRule::Answer::Distance,
  .extent = Extent::Centroid,
  .holds_inside = true,
};
constexpr PairRule kWithin{.farthest = 2, .holds_inside = true};
constexpr PairRule kWithinOnGlobe{
  .farthest = 2,
  .use_spheroid = 3,
  .holds_inside = true,
};
constexpr PairRule kCentroidsBetween{
  .extent = Extent::Centroid,
  .farthest = 3,
};

ScalarFunction DistanceOnPlane() {
  auto function = OfPlane(LogicalType::DOUBLE, PlaneDistances, &kDistance,
                          /*never_fails=*/true);
  function.SetDefinedByCallbacks();
  return function;
}

}  // namespace

ScalarFunctionSet StDistanceFun::GetFunctions() {
  return Overloads({
    DistanceOnPlane(),
    OfGlobe(LogicalType::DOUBLE, GlobeDistances, {UseSpheroid()},
            &kDistanceOnGlobe, /*never_fails=*/true),
  });
}

ScalarFunctionSet GeoDistanceFun::GetFunctions() {
  return AsOperator(Overloads({
    DistanceOnPlane(),
    OfGlobe(LogicalType::DOUBLE,
            DistancesOnOwnGlobe</*UseSpheroid=*/false, Unrounded>, {},
            &kDistance, /*never_fails=*/true),
  }));
}

ScalarFunctionSet StDwithinFun::GetFunctions() {
  return Overloads({
    MakeGeoFunction(kPlaneAxes,
                    {Geom("geom1"), Geom("geom2"), Number("tolerance")},
                    LogicalType::BOOLEAN, PlaneWithin,
                    {.bind = BindPlaneWithin,
                     .state = InitPairState<PlaneState>,
                     .pairs = &kWithin}),
    OfGlobe(LogicalType::BOOLEAN, GlobeWithin,
            {Number("tolerance"), UseSpheroid()}, &kWithinOnGlobe,
            /*never_fails=*/true),
  });
}

ScalarFunction StDistanceCentroidFun::GetFunction() {
  return OfGlobe(LogicalType::DOUBLE, DistancesOfCentroids, {},
                 &kDistanceOfCentroids);
}

ScalarFunction StDistanceBetweenFun::GetFunction() {
  return OfGlobe(LogicalType::BOOLEAN, AreCentroidsBetween,
                 {Number("min"), Number("max"), Flag("incl_min", true),
                  Flag("incl_max", true)},
                 &kCentroidsBetween);
}

ScalarFunction StMaxdistanceFun::GetFunction() {
  return OfPlane(LogicalType::DOUBLE, PlaneFarthest, &kFarthest,
                 /*never_fails=*/true);
}

ScalarFunctionSet StClosestpointFun::GetFunctions() {
  return NearestEnds<Ends::Point>();
}

ScalarFunctionSet StShortestlineFun::GetFunctions() {
  return NearestEnds<Ends::Line>();
}

ScalarFunction StLongestlineFun::GetFunction() {
  return OfPlane(LogicalType::GEOMETRY(), PlaneEnds<Ends::Line, true>, nullptr);
}

ScalarFunctionSet StDistancesphereFun::GetFunctions() {
  return Overloads({
    OfGlobe(LogicalType::DOUBLE,
            DistancesOnOwnGlobe</*UseSpheroid=*/false, Globe::Rounded>, {},
            &kDistanceOnSphere, /*never_fails=*/true),
    OfGlobe(LogicalType::DOUBLE, DistancesOnSphereOf, {Number("radius")},
            &kDistanceOnSphereOf),
  });
}

ScalarFunctionSet StDistancespheroidFun::GetFunctions() {
  return Overloads({
    OfGlobe(LogicalType::DOUBLE,
            DistancesOnOwnGlobe</*UseSpheroid=*/true, Unrounded>, {},
            &kDistanceOnSpheroid),
    OfGlobe(LogicalType::DOUBLE, DistancesOnSpheroidOf, {Text("spheroid")},
            nullptr),
  });
}

ScalarFunction StLengthspheroidFun::GetFunction() {
  return OfSpheroidLength<true>();
}

ScalarFunction StLength2DspheroidFun::GetFunction() {
  return OfSpheroidLength<false>();
}

}  // namespace duckdb
