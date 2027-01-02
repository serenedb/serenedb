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

#include "iresearch/utils/geo/circles.hpp"

#include <array>
#include <cmath>
#include <limits>
#include <numbers>
#include <optional>
#include <string_view>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/buffer.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/median.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/reach.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

using irs::geo::Circle;
using irs::geo::Circles;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::PlaneShape;
using irs::geo::Point;
using irs::geo::ShapeWriter;

class CircleColumns {
 public:
  CircleColumns(Vector& result, bool has_nearest)
    : _result{result},
      _fields{StructVector::GetEntries(result)},
      _has_nearest{has_nearest} {}

  void SetNull(idx_t row) { FlatVector::SetNull(_result, row, true); }

  void Set(idx_t row, const std::optional<Circle>& circle) {
    SetPoint(0, row, circle ? std::optional{circle->center} : std::nullopt);
    if (_has_nearest) {
      SetPoint(1, row, circle ? std::optional{circle->nearest} : std::nullopt);
    }
    FlatVector::GetDataMutable<double>(_fields[_has_nearest ? 2 : 1])[row] =
      circle ? circle->radius : 0;
  }

 private:
  void SetPoint(size_t field, idx_t row, const std::optional<Point>& point) {
    ShapeWriter writer{StringVector::GetStringHeap(_fields[field])};
    auto& out = FlatVector::GetDataMutable<string_t>(_fields[field])[row];
    if (point) {
      out = writer.Point(*point);
    } else {
      writer.Empty({GeometryType::POINT, VertexType::XY});
      out = writer.Finish();
    }
  }

  Vector& _result;
  std::vector<Vector>& _fields;
  bool _has_nearest;
};

void AddHull(const PlaneShape& shape, PlaneShape& region) {
  irs::geo::ConvexHull convex_hull;
  const auto hull = convex_hull.Compute(shape);
  constexpr size_t kSmallestRing = 4;
  if (hull.size() < kSmallestRing) {
    return;
  }
  std::vector<Point> ring;
  ring.reserve(hull.size());
  for (const auto& vertex : hull) {
    ring.push_back(vertex.at);
  }
  region.Begin({GeometryType::POLYGON, VertexType::XY}, 1);
  region.Part(irs::geo::VerticesOf(ring));
  region.End();
}

std::optional<Circle> EmptyCircle(Circles& circles, const PlaneShape& shape,
                                  const PlaneShape& region, double tolerance) {
  if (shape.IsEmpty()) {
    return std::nullopt;
  }
  PlaneShape hull;
  if (!region.HasAreas()) {
    AddHull(shape, hull);
  }
  const auto& allowed = region.HasAreas() ? region : hull;
  const auto circle = allowed.IsEmpty()
                        ? std::nullopt
                        : circles.Between(shape, allowed, tolerance);
  const auto first = shape.At(0);
  return circle ? circle : Circle{first, first, 0};
}

template<typename... Arguments, typename CircleOf>
void EvaluateCircles(DataChunk& args, Vector& result, bool has_nearest,
                     CircleOf&& circle_of) {
  CircleColumns out{result, has_nearest};
  const auto count = args.size();
  [&]<size_t... I>(std::index_sequence<I...>) {
    const std::tuple<irs::geo::Argument<Arguments>...> arguments{
      args.data[I]...};
    for (idx_t row = 0; row != count; ++row) {
      if ((std::get<I>(arguments).IsValid(row) && ...)) {
        out.Set(row, circle_of(std::get<I>(arguments)[row]...));
      } else {
        out.SetNull(row);
      }
    }
  }(std::index_sequence_for<Arguments...>{});
  FlatVector::SetSize(result, count);
}

void InscribedCircles(DataChunk& args, ExpressionState&, Vector& result) {
  Circles circles;
  PlaneShape shape;
  const PlaneShape nothing;
  EvaluateCircles<GeometryRow>(
    args, result, /*has_nearest=*/true,
    [&](const GeometryRow& row) -> std::optional<Circle> {
      shape.Read(row);
      shape.CheckCoordinates("ST_MaximumInscribedCircle");
      const auto type = row.Shape().type;
      const bool is_area =
        type == GeometryType::POLYGON || type == GeometryType::MULTIPOLYGON;
      if (!is_area || shape.IsEmpty()) {
        return EmptyCircle(circles, shape, nothing, 0);
      }
      const auto circle = circles.Inside(shape);
      const auto first = shape.At(0);
      return circle ? circle : Circle{first, first, 0};
    });
}

void EmptyCircles(DataChunk& args, ExpressionState&, Vector& result) {
  Circles circles;
  PlaneShape shape;
  PlaneShape region;
  EvaluateCircles<GeometryRow, double, GeometryRow>(
    args, result, /*has_nearest=*/true,
    [&](const GeometryRow& row, double tolerance, const GeometryRow& boundary) {
      shape.Read(row);
      shape.CheckCoordinates("ST_LargestEmptyCircle");
      region.Read(boundary);
      region.CheckCoordinates("ST_LargestEmptyCircle");
      return EmptyCircle(circles, shape, region, tolerance);
    });
}

void BoundingRadius(DataChunk& args, ExpressionState&, Vector& result) {
  Circles circles;
  PlaneShape shape;
  EvaluateCircles<GeometryRow>(
    args, result, /*has_nearest=*/false, [&](const GeometryRow& row) {
      shape.Read(row);
      shape.CheckCoordinates("ST_MinimumBoundingRadius");
      return circles.Around(shape);
    });
}

void BoundingCircles(DataChunk& args, ExpressionState&, Vector& result) {
  constexpr int32_t kMostSegments = 15000;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Circles circles;
  PlaneShape shape;
  std::vector<Point> ring;
  Evaluate<string_t, GeometryRow, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t segments) {
      if (segments < 1 || segments > kMostSegments) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("ST_MinimumBoundingCircle takes from 1 to ", kMostSegments,
                  " segments for a quarter of a circle"));
      }
      shape.Read(row);
      shape.CheckCoordinates("ST_MinimumBoundingCircle");
      const auto circle = circles.Around(shape);
      if (!circle) {
        writer.Empty({GeometryType::POINT, VertexType::XY});
        return writer.Finish();
      }
      if (circle->radius == 0) {
        return writer.Point(circle->center);
      }
      const auto step = std::numbers::pi / 2 / segments;
      const auto radius = circle->radius / std::cos(step / 2);
      const auto vertices = 4 * segments;
      ring.clear();
      for (int32_t at = 0; at != vertices; ++at) {
        ring.push_back({circle->center.x + radius * std::sin(at * step),
                        circle->center.y + radius * std::cos(at * step)});
      }
      ring.push_back(ring.front());
      writer.Begin({GeometryType::POLYGON, VertexType::XY}, 1);
      writer.Part(irs::geo::VerticesOf(ring));
      writer.End();
      return writer.Finish();
    });
}

void OrientedEnvelopes(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  PlaneShape shape;
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      shape.Read(row);
      if (shape.IsEmpty()) {
        writer.Empty({GeometryType::POLYGON, VertexType::XY});
        return writer.Finish();
      }
      shape.CheckCoordinates("ST_OrientedEnvelope");
      const auto corners = irs::geo::OrientedEnvelope(shape);
      if (corners.size() == 1) {
        return writer.Point(corners[0]);
      }
      const bool is_line = corners.size() == 2;
      writer.Begin({is_line ? GeometryType::LINESTRING : GeometryType::POLYGON,
                    VertexType::XY},
                   1);
      writer.Part(irs::geo::VerticesOf(corners));
      writer.End();
      return writer.Finish();
    });
}

void Clearances(DataChunk& args, ExpressionState&, Vector& result) {
  PlaneShape shape;
  Evaluate<double, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      shape.Read(row);
      const auto clearance = irs::geo::ClearanceOf(shape);
      return clearance ? clearance->distance
                       : std::numeric_limits<double>::infinity();
    });
}

void ClearanceLines(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  PlaneShape shape;
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      shape.Read(row);
      if (const auto clearance = irs::geo::ClearanceOf(shape)) {
        return writer.Line(std::array{clearance->from, clearance->to});
      }
      writer.Empty({GeometryType::LINESTRING, VertexType::XY});
      return writer.Finish();
    });
}

void CheckFraction(std::string_view function, double fraction, double least) {
  if (!(fraction > 0 && fraction <= 1)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(function, " takes a fraction above 0 and up to 1"));
  }
  if (fraction < least) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(function, " takes no fraction below ", least,
                            ", not even ", fraction));
  }
}

void HausdorffDistances(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  PlaneShape left;
  PlaneShape right;
  const auto measure = [&](const GeometryRow& left_row,
                           const GeometryRow& right_row, double fraction) {
    left.Read(left_row);
    right.Read(right_row);
    return irs::geo::HausdorffDistance(left, right, fraction,
                                       state.GetContext());
  };
  if (args.ColumnCount() == 2) {
    Evaluate<double, GeometryRow, GeometryRow>(
      ArgumentsOf(args), args.size(), result,
      [&](const GeometryRow& left_row, const GeometryRow& right_row) {
        return measure(left_row, right_row, 0);
      });
    return;
  }
  Evaluate<double, GeometryRow, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left_row, const GeometryRow& right_row,
        double fraction) {
      constexpr double kFinest = 1e-6;
      CheckFraction("ST_HausdorffDistance", fraction, kFinest);
      return measure(left_row, right_row, fraction);
    });
}

void FrechetDistances(DataChunk& args, ExpressionState&, Vector& result) {
  PlaneShape left;
  PlaneShape right;
  Evaluate<double, GeometryRow, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left_row, const GeometryRow& right_row,
        double fraction) {
      constexpr double kFinest = 1e-3;
      if (fraction > 0) {
        CheckFraction("ST_FrechetDistance", fraction, kFinest);
      }
      left.Read(left_row);
      right.Read(right_row);
      return irs::geo::FrechetDistance(left, right, fraction);
    });
}

void FullyWithin(DataChunk& args, ExpressionState&, Vector& result) {
  PlaneShape left;
  PlaneShape right;
  irs::geo::Reach reach;
  Evaluate<bool, GeometryRow, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left_row, const GeometryRow& right_row,
        double distance) {
      if (distance < 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Tolerance cannot be less than zero"));
      }
      left.Read(left_row);
      right.Read(right_row);
      return reach.Covers(left, right, distance);
    });
}

void Medians(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::Median median;
  const irs::geo::Argument<GeometryRow> rows{args.data[0]};
  const auto tolerances = args.data[1].Values<double>();
  const auto iterations = args.data[2].Values<int32_t>();
  const auto strict = args.data[3].Values<bool>();
  const bool is_constant = irs::geo::AreConstant(ArgumentsOf(args));
  result.SetVectorType(is_constant ? VectorType::CONSTANT_VECTOR
                                   : VectorType::FLAT_VECTOR);
  irs::geo::ResultColumn<string_t> out{result};
  for (idx_t row = 0; row != (is_constant ? 1 : args.size()); ++row) {
    if (!rows.IsValid(row) || !iterations[row].IsValid() ||
        !strict[row].IsValid()) {
      out.SetNull(row);
      continue;
    }
    const auto tolerance = tolerances[row];
    if (rows[row].IsPoint()) {
      rows[row].Read(writer);
      out.Set(row, writer.Finish());
      continue;
    }
    median.Read(rows[row]);
    out.Set(row, median.Compute(
                   tolerance.IsValid() ? std::optional{tolerance.GetValue()}
                                       : std::nullopt,
                   iterations[row].GetValue(), strict[row].GetValue(), writer));
  }
  FlatVector::SetSize(result, args.size());
}

using ParameterList = std::vector<GeoParameter>;

GeoParameter Shape(std::string_view name = "geom") {
  return {name, LogicalType::GEOMETRY()};
}

LogicalType CircleType(bool has_nearest) {
  child_list_t<LogicalType> fields{{"center", LogicalType::GEOMETRY()}};
  if (has_nearest) {
    fields.emplace_back("nearest", LogicalType::GEOMETRY());
  }
  fields.emplace_back("radius", LogicalType::DOUBLE);
  return LogicalType::STRUCT(std::move(fields));
}

ScalarFunction OfShapes(const ParameterList& parameters,
                        const LogicalType& result, scalar_function_t execute) {
  return MakeGeoFunction(parameters, result, execute, GeoTypes::PropagateCRS);
}

Value EmptyPoint() {
  StringHeap heap;
  ShapeWriter writer{heap};
  writer.Empty({GeometryType::POINT, VertexType::XY});
  return Value::GEO(writer.Finish().AsView(), LogicalType::GEOMETRY());
}

}  // namespace

ScalarFunction StMinimumboundingradiusFun::GetFunction() {
  return OfShapes({Shape()}, CircleType(/*has_nearest=*/false), BoundingRadius);
}

ScalarFunction StMinimumboundingcircleFun::GetFunction() {
  return OfShapes(
    {Shape("inputgeom"),
     {"segs_per_quarter", LogicalType::INTEGER, Value::INTEGER(48)}},
    LogicalType::GEOMETRY(), BoundingCircles);
}

ScalarFunction StMaximuminscribedcircleFun::GetFunction() {
  return OfShapes({Shape()}, CircleType(/*has_nearest=*/true),
                  InscribedCircles);
}

ScalarFunction StLargestemptycircleFun::GetFunction() {
  return OfShapes({Shape(),
                   {"tolerance", LogicalType::DOUBLE, Value::DOUBLE(0)},
                   {"boundary", LogicalType::GEOMETRY(), EmptyPoint()}},
                  CircleType(/*has_nearest=*/true), EmptyCircles);
}

ScalarFunction StOrientedenvelopeFun::GetFunction() {
  return OfShapes({Shape()}, LogicalType::GEOMETRY(), OrientedEnvelopes);
}

ScalarFunction StMinimumclearanceFun::GetFunction() {
  return OfShapes({Shape()}, LogicalType::DOUBLE, Clearances);
}

ScalarFunction StMinimumclearancelineFun::GetFunction() {
  return OfShapes({Shape()}, LogicalType::GEOMETRY(), ClearanceLines);
}

ScalarFunctionSet StHausdorffdistanceFun::GetFunctions() {
  ScalarFunctionSet set;
  ParameterList parameters{Shape("geom1"), Shape("geom2")};
  set.AddFunction(
    OfShapes(parameters, LogicalType::DOUBLE, HausdorffDistances));
  parameters.push_back({"densifyfrac", LogicalType::DOUBLE});
  set.AddFunction(
    OfShapes(parameters, LogicalType::DOUBLE, HausdorffDistances));
  return set;
}

ScalarFunction StFrechetdistanceFun::GetFunction() {
  return OfShapes({Shape("geom1"),
                   Shape("geom2"),
                   {"densifyfrac", LogicalType::DOUBLE, Value::DOUBLE(-1)}},
                  LogicalType::DOUBLE, FrechetDistances);
}

ScalarFunction StDfullywithinFun::GetFunction() {
  return OfShapes(
    {Shape("geom1"), Shape("geom2"), {"distance", LogicalType::DOUBLE}},
    LogicalType::BOOLEAN, FullyWithin);
}

ScalarFunction StGeometricmedianFun::GetFunction() {
  auto function = OfShapes(
    {Shape(),
     {"tolerance", LogicalType::DOUBLE, Value{LogicalType::DOUBLE}},
     {"max_iter", LogicalType::INTEGER, Value::INTEGER(10000)},
     {"fail_if_not_converged", LogicalType::BOOLEAN, Value::BOOLEAN(false)}},
    LogicalType::GEOMETRY(), Medians);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

}  // namespace duckdb
