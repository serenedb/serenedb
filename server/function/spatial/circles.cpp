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
using irs::geo::Extent;
using irs::geo::Fields;
using irs::geo::GeometryRow;
using irs::geo::PairRule;
using irs::geo::PlaneShape;
using irs::geo::Point;
using irs::geo::ShapeWriter;
using irs::geo::Vertex;

ShapeWriter WriterOf(Vector& result, size_t field) {
  return ShapeWriter{
    StringVector::GetStringHeap(StructVector::GetEntries(result)[field])};
}

class CircleWriter {
 public:
  using Row = Fields<string_t, string_t, double>;

  explicit CircleWriter(Vector& result)
    : _center{WriterOf(result, 0)}, _nearest{WriterOf(result, 1)} {}

  Row Write(const std::optional<Circle>& circle) {
    if (!circle) {
      return {{_center.Point(Vertex{}), _nearest.Point(Vertex{}), 0}};
    }
    return {{_center.Point(circle->center), _nearest.Point(circle->nearest),
             circle->radius}};
  }

 private:
  ShapeWriter _center;
  ShapeWriter _nearest;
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

void InscribedCircles(DataChunk& args, ExpressionState&, Vector& result) {
  Circles circles;
  PlaneShape shape;
  const PlaneShape nothing;
  CircleWriter writer{result};
  Evaluate<CircleWriter::Row, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      shape.Read(row);
      shape.CheckCoordinates("ST_MaximumInscribedCircle");
      const auto type = row.Shape().type;
      const bool is_area =
        type == GeometryType::POLYGON || type == GeometryType::MULTIPOLYGON;
      if (!is_area || shape.IsEmpty()) {
        return writer.Write(EmptyCircle(circles, shape, nothing, 0));
      }
      const auto circle = circles.Inside(shape);
      const auto first = shape.At(0);
      return writer.Write(circle ? circle : Circle{first, first, 0});
    });
}

void EmptyCircles(DataChunk& args, ExpressionState&, Vector& result) {
  Circles circles;
  PlaneShape shape;
  PlaneShape region;
  CircleWriter writer{result};
  Evaluate<CircleWriter::Row, GeometryRow, double, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double tolerance, const GeometryRow& boundary) {
      shape.Read(row);
      shape.CheckCoordinates("ST_LargestEmptyCircle");
      region.Read(boundary);
      region.CheckCoordinates("ST_LargestEmptyCircle");
      return writer.Write(EmptyCircle(circles, shape, region, tolerance));
    });
}

void BoundingRadius(DataChunk& args, ExpressionState&, Vector& result) {
  Circles circles;
  PlaneShape shape;
  auto center = WriterOf(result, 0);
  using Found = Fields<string_t, double>;
  Evaluate<Found, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row) -> Found {
      shape.Read(row);
      shape.CheckCoordinates("ST_MinimumBoundingRadius");
      const auto circle = circles.Around(shape);
      return circle ? Found{{center.Point(circle->center), circle->radius}}
                    : Found{{center.Point(Vertex{}), 0}};
    });
}

std::vector<Point> UnitCircle(int32_t segments) {
  constexpr int32_t kMostSegments = 15000;
  if (segments < 1 || segments > kMostSegments) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ST_MinimumBoundingCircle takes from 1 to ", kMostSegments,
              " segments for a quarter of a circle"));
  }
  const auto step = std::numbers::pi / 2 / segments;
  const auto vertices = 4 * segments;
  std::vector<Point> ring;
  ring.reserve(vertices + 1);
  for (int32_t at = 0; at != vertices; ++at) {
    ring.push_back({std::sin(at * step), std::cos(at * step)});
  }
  ring.push_back(ring.front());
  return ring;
}

void BoundingCircles(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Circles circles;
  PlaneShape shape;
  auto unit_of = OncePerValue<int32_t>(UnitCircle);
  std::vector<Point> ring;
  Evaluate<string_t, GeometryRow, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t segments) {
      const auto& unit = unit_of(segments);
      shape.Read(row);
      shape.CheckCoordinates("ST_MinimumBoundingCircle");
      const auto circle = circles.Around(shape);
      if (!circle) {
        return writer.Point(Vertex{});
      }
      const auto& [center, _, least] = *circle;
      if (least == 0) {
        return writer.Point(center);
      }
      const auto radius = least / std::cos(std::numbers::pi / 4 / segments);
      ring.clear();
      for (const auto& [x, y] : unit) {
        ring.push_back({center.x + radius * x, center.y + radius * y});
      }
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
      if (!(fraction <= 0)) {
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
        irs::geo::ThrowNegativeDistance();
      }
      left.Read(left_row);
      right.Read(right_row);
      return reach.Covers(left, right, distance);
    });
}

void Medians(DataChunk& args, ExpressionState&, Vector& result) {
  irs::geo::Median median;
  Evaluate<Vertex, GeometryRow, std::optional<double>, int32_t, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const std::optional<double>& tolerance,
        int32_t iterations, bool strict) {
      if (row.IsPoint()) {
        return PointOf(row);
      }
      median.Read(row);
      return median.Compute(tolerance, iterations, strict);
    });
}

LogicalType CircleType(bool has_nearest) {
  child_list_t<LogicalType> fields{{"center", LogicalType::GEOMETRY()}};
  if (has_nearest) {
    fields.emplace_back("nearest", LogicalType::GEOMETRY());
  }
  fields.emplace_back("radius", LogicalType::DOUBLE);
  return LogicalType::STRUCT(std::move(fields));
}

GeoParameter Nowhere(std::string_view name) {
  StringHeap heap;
  ShapeWriter writer{heap};
  return {name, LogicalType::GEOMETRY(),
          Value::GEO(writer.Point(Vertex{}).AsView(), LogicalType::GEOMETRY())};
}

constexpr PairRule kOfVertices{
  .answer = PairRule::Answer::Distance,
  .extent = Extent::Vertex,
};
constexpr PairRule kFullyWithin{.farthest = 2};

}  // namespace

ScalarFunction StMinimumboundingradiusFun::GetFunction() {
  return MakeGeoFunction(kPlaneAxes, {Geom()},
                         CircleType(/*has_nearest=*/false), BoundingRadius);
}

ScalarFunction StMinimumboundingcircleFun::GetFunction() {
  return MakeGeoFunction(kPlaneAxes,
                         {Geom("inputgeom"), Integer("segs_per_quarter", 48)},
                         LogicalType::GEOMETRY(), BoundingCircles);
}

ScalarFunction StMaximuminscribedcircleFun::GetFunction() {
  return MakeGeoFunction(kPlaneAxes, {Geom()}, CircleType(/*has_nearest=*/true),
                         InscribedCircles);
}

ScalarFunction StLargestemptycircleFun::GetFunction() {
  return MakeGeoFunction(kPlaneAxes,
                         {Geom(), Number("tolerance", 0), Nowhere("boundary")},
                         CircleType(/*has_nearest=*/true), EmptyCircles);
}

ScalarFunction StOrientedenvelopeFun::GetFunction() {
  return MakeGeoFunction(kPlaneAxes, {Geom()}, LogicalType::GEOMETRY(),
                         OrientedEnvelopes);
}

ScalarFunction StMinimumclearanceFun::GetFunction() {
  return MakeGeoFunction(kPlaneAxes, {Geom()}, LogicalType::DOUBLE, Clearances);
}

ScalarFunction StMinimumclearancelineFun::GetFunction() {
  return MakeGeoFunction(kPlaneAxes, {Geom()}, LogicalType::GEOMETRY(),
                         ClearanceLines);
}

ScalarFunctionSet StHausdorffdistanceFun::GetFunctions() {
  return Overloads({
    MakeGeoFunction(kPlaneAxes, {Geom("geom1"), Geom("geom2")},
                    LogicalType::DOUBLE, HausdorffDistances,
                    {.pairs = &kOfVertices}),
    MakeGeoFunction(
      kPlaneAxes, {Geom("geom1"), Geom("geom2"), Number("densifyfrac")},
      LogicalType::DOUBLE, HausdorffDistances, {.pairs = &kOfVertices}),
  });
}

ScalarFunction StFrechetdistanceFun::GetFunction() {
  return MakeGeoFunction(
    kPlaneAxes, {Geom("geom1"), Geom("geom2"), Number("densifyfrac", -1)},
    LogicalType::DOUBLE, FrechetDistances, {.pairs = &kOfVertices});
}

ScalarFunction StDfullywithinFun::GetFunction() {
  return MakeGeoFunction(
    kPlaneAxes, {Geom("geom1"), Geom("geom2"), Number("distance")},
    LogicalType::BOOLEAN, FullyWithin, {.pairs = &kFullyWithin});
}

ScalarFunction StGeometricmedianFun::GetFunction() {
  return MakeGeoFunction(
    kAllAxes,
    {Geom(),
     {"tolerance", LogicalType::DOUBLE, Value{LogicalType::DOUBLE}},
     Integer("max_iter", 10000),
     Flag("fail_if_not_converged", false)},
    LogicalType::GEOMETRY(), Medians, {.takes_null = true});
}

}  // namespace duckdb
