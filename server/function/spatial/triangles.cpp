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
#include <cstdint>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/concave_hull.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/hull.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/polygon_hull.hpp"
#include "iresearch/utils/geo/polygon_triangles.hpp"
#include "iresearch/utils/geo/row_writer.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/sites.hpp"
#include "iresearch/utils/geo/triangulation.hpp"
#include "iresearch/utils/geo/voronoi.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/scalar/random/random_state.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::Grouping;
using irs::geo::Heights;
using irs::geo::PlaneResult;
using irs::geo::PlaneShape;
using irs::geo::RowWriter;
using irs::geo::ShapeWriter;
using irs::geo::Sites;
using irs::geo::Triangulation;
using enum GeometryType;

void RequirePolygons(const GeometryRow& row, std::string_view function) {
  const auto type = row.Shape().type;
  if (type != POLYGON && type != MULTIPOLYGON) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(function, " takes only polygons"));
  }
}

string_t WritePolygonCollection(const PlaneResult& polygons,
                                ShapeWriter& writer) {
  writer.Begin({GEOMETRYCOLLECTION, polygons.Axes()}, polygons.Count());
  polygons.WritePolygons(writer, Grouping::None);
  writer.End();
  return writer.Finish();
}

string_t WriteEdges(const PlaneResult& edges, ShapeWriter& writer) {
  if (edges.IsEmpty()) {
    writer.Empty({MULTILINESTRING, edges.Axes()});
  } else {
    edges.WriteLines(writer, Grouping::Always);
  }
  return writer.Finish();
}

void AddEdgesOf(const Triangulation& mesh, const Sites& sites,
                irs::geo::LineSet& lines) {
  const auto add = [&](uint32_t from, uint32_t to) {
    lines.Add(sites.At(from), sites.ZAt(from));
    lines.Add(sites.At(to), sites.ZAt(to));
    lines.Close({});
  };
  if (mesh.IsFlat()) {
    const auto chain = mesh.Chain();
    for (size_t at = 1; at < chain.size(); ++at) {
      add(chain[at - 1], chain[at]);
    }
    return;
  }
  for (uint32_t half = 0; half != mesh.Halves(); ++half) {
    const auto from = mesh.From(half);
    const auto to = mesh.To(half);
    if (from < to && !Triangulation::IsGhostCorner(from) &&
        !Triangulation::IsGhostCorner(to)) {
      add(from, to);
    }
  }
}

void DelaunayTriangles(DataChunk& args, ExpressionState&, Vector& result) {
  static constexpr std::string_view kName = "ST_DelaunayTriangles";
  constexpr int32_t kEdges = 1;
  constexpr int32_t kTin = 2;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  PlaneShape shape{Heights::Keep};
  Sites sites;
  Triangulation mesh;
  PlaneResult parts;
  Evaluate<string_t, GeometryRow, double, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double tolerance, int32_t flags) {
      if (flags == kTin) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG(kName, " cannot return a TIN"),
                        ERR_HINT("flags 0 returns the triangles as polygons."));
      }
      if (flags < 0 || flags > kTin) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("flags of ", kName, " is 0 or 1, not ", flags));
      }
      shape.Read(row);
      shape.CheckCoordinates(kName);
      sites.Read(shape, shape.Runs());
      if (tolerance > 0) {
        sites.DropNear(tolerance);
      }
      mesh.Build(sites.Points());
      parts.Clear(shape.HasZ());
      if (flags == kEdges) {
        AddEdgesOf(mesh, sites, parts.Lines());
        return WriteEdges(parts, writer);
      }
      for (uint32_t triangle = 0; triangle != mesh.Triangles(); ++triangle) {
        if (mesh.IsGhost(triangle)) {
          continue;
        }
        const auto half = 3 * triangle;
        for (const auto corner : {half, half + 1, half + 2, half}) {
          const auto site = mesh.From(corner);
          parts.Rings().Add(sites.At(site), sites.ZAt(site));
        }
        parts.Rings().Close({.is_ring = true});
        parts.ClosePolygon(1);
      }
      return WritePolygonCollection(parts, writer);
    });
}

template<typename Add, typename Write>
void EvaluateVoronoi(DataChunk& args, Vector& result, std::string_view function,
                     Add&& add, Write&& write) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  PlaneShape shape;
  PlaneShape frame;
  Sites sites;
  irs::geo::Voronoi voronoi;
  PlaneResult parts;
  Evaluate<string_t, GeometryRow, double, std::optional<GeometryRow>>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double tolerance,
        const std::optional<GeometryRow>& extend_to) {
      if (!(tolerance >= 0)) {
        irs::geo::ThrowNegativeDistance();
      }
      shape.Read(row);
      shape.CheckCoordinates(function);
      sites.Read(shape, shape.Runs());
      if (tolerance > 0) {
        sites.DropNear(tolerance);
      }
      auto box = shape.Bounds();
      box = box.Grown(std::max(box.high.x - box.low.x, box.high.y - box.low.y));
      if (extend_to) {
        frame.Read(*extend_to);
        frame.CheckCoordinates(function);
        box.Add(frame.Bounds());
      }
      parts.Clear(/*has_z=*/false);
      if (voronoi.Read(sites.Points(), box)) {
        add(voronoi, parts);
      }
      return write(shape, parts, writer);
    });
}

void VoronoiPolygons(DataChunk& args, ExpressionState&, Vector& result) {
  EvaluateVoronoi(
    args, result, "ST_VoronoiPolygons",
    [](irs::geo::Voronoi& voronoi, PlaneResult& parts) {
      voronoi.AddCells(parts);
    },
    [](const PlaneShape&, const PlaneResult& parts, ShapeWriter& writer) {
      return WritePolygonCollection(parts, writer);
    });
}

void VoronoiLines(DataChunk& args, ExpressionState&, Vector& result) {
  EvaluateVoronoi(
    args, result, "ST_VoronoiLines",
    [](irs::geo::Voronoi& voronoi, PlaneResult& parts) {
      voronoi.AddEdges(parts.Lines());
    },
    [](const PlaneShape& shape, const PlaneResult& parts, ShapeWriter& writer) {
      return shape.VertexCount() > 1 ? WriteEdges(parts, writer)
                                     : WritePolygonCollection(parts, writer);
    });
}

void TrianglesOfPolygons(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::PolygonTriangles triangles{"ST_TriangulatePolygon"};
  PlaneShape shape{Heights::Keep};
  PlaneResult parts;
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      shape.Read(row);
      parts.Clear(shape.HasZ());
      triangles.ForEach(shape, [&](uint32_t half) {
        const auto& mesh = triangles.Mesh();
        for (const auto corner : {half, half + 2, half + 1, half}) {
          const auto site = mesh.From(corner);
          parts.Rings().Add(mesh.At(site), triangles.ZAt(site));
        }
        parts.Rings().Close({.is_ring = true});
        parts.ClosePolygon(1);
      });
      return WritePolygonCollection(parts, writer);
    });
}

void ConcaveHulls(DataChunk& args, ExpressionState&, Vector& result) {
  static constexpr std::string_view kName = "ST_ConcaveHull";
  RowWriter writer{ArgumentsOf(args), result};
  irs::geo::ConcaveHull hull{kName};
  irs::geo::ConvexHull convex_hull;
  PlaneShape shape{Heights::Keep};
  PlaneResult area;
  Evaluate<string_t, GeometryRow, double, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double ratio, bool allows_holes) {
      RequireFraction(ratio, kName);
      shape.Read(row);
      area.Clear(shape.HasZ());
      if (shape.IsEmpty()) {
        writer.Empty({POLYGON, area.Axes()});
        return writer.Finish();
      }
      const auto type = row.Shape().type;
      if (type == POLYGON || type == MULTIPOLYGON) {
        if (!hull.AroundAreas(shape, ratio, allows_holes, area)) {
          return writer.Same(row);
        }
      } else if (!hull.AroundPoints(shape, ratio, allows_holes, area)) {
        return irs::geo::WriteHull(convex_hull.Compute(shape), shape.HasZ(),
                                   writer);
      }
      area.WritePolygons(writer, Grouping::Many);
      return writer.Finish();
    });
}

void PolygonHulls(DataChunk& args, ExpressionState&, Vector& result) {
  static constexpr std::string_view kName = "ST_SimplifyPolygonHull";
  RowWriter writer{ArgumentsOf(args), result};
  irs::geo::PolygonHull hull;
  PlaneShape shape{Heights::Keep};
  PlaneResult area;
  Evaluate<string_t, GeometryRow, double, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double fraction, bool is_outer) {
      RequirePolygons(row, kName);
      shape.Clear();
      row.Read(irs::geo::RingsWithInside{shape});
      shape.CheckCoordinates(kName);
      fraction = std::min(std::abs(fraction), 1.0);
      if (shape.IsEmpty() || !(fraction < 1)) {
        return writer.Same(row);
      }
      area.Clear(shape.HasZ());
      hull.Compute(shape, fraction, is_outer, area);
      area.WritePolygons(writer, row.Shape().type == MULTIPOLYGON
                                   ? Grouping::Always
                                   : Grouping::None);
      return writer.Finish();
    });
}

class PointGenerator {
 public:
  explicit PointGenerator(Vector& result)
    : _writer{StringVector::GetStringHeap(result)} {}

  std::optional<string_t> Compute(const GeometryRow& row, int32_t count,
                                  RandomEngine& random) {
    constexpr int32_t kMost = 100'000'000;
    RequirePolygons(row, kName);
    if (count > kMost) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                      ERR_MSG(kName, " makes at most ", kMost, " points"));
    }
    _shape.Read(row);
    if (count <= 0 || !_scatter.Read(_shape)) {
      return std::nullopt;
    }
    _points.clear();
    _points.reserve(count);
    for (int32_t at = 0; at != count; ++at) {
      _points.push_back(_scatter.Next(random));
    }
    _writer.Begin({MULTIPOINT, VertexType::XY}, count);
    _writer.Part(irs::geo::VerticesOf(_points));
    _writer.End();
    return _writer.Finish();
  }

  static constexpr std::string_view kName = "ST_GeneratePoints";

 private:
  ShapeWriter _writer;
  PlaneShape _shape;
  irs::geo::Scatter _scatter{kName};
  std::vector<irs::geo::Point> _points;
};

void RandomPoints(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& random = downCast<sdb::connector::RandomState>(
                   *ExecuteFunctionState::GetFunctionState(state))
                   .random;
  PointGenerator generator{result};
  Evaluate<string_t, GeometryRow, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t count) {
      return generator.Compute(row, count, random);
    },
    irs::geo::kAnewEachRow);
}

void SeededPoints(DataChunk& args, ExpressionState&, Vector& result) {
  PointGenerator generator{result};
  RandomEngine random{0};
  Evaluate<string_t, GeometryRow, int32_t, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t count, int32_t seed) {
      if (seed < 1) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(PointGenerator::kName, " takes a seed above 0, not ", seed));
      }
      random.SetSeed(static_cast<uint64_t>(seed));
      return generator.Compute(row, count, random);
    });
}

ScalarFunction OfVoronoi(scalar_function_t execute) {
  return MakeGeoFunction(kPlaneAxes,
                         {Geom("g1"), Number("tolerance", 0),
                          GeoParameter{"extend_to", LogicalType::GEOMETRY(),
                                       Value{LogicalType::GEOMETRY()}}},
                         LogicalType::GEOMETRY(), execute,
                         {.takes_null = true});
}

}  // namespace

ScalarFunction StDelaunaytrianglesFun::GetFunction() {
  return MakeGeoFunction(
    kSpaceAxes, {Geom("g1"), Number("tolerance", 0), Integer("flags", 0)},
    LogicalType::GEOMETRY(), DelaunayTriangles);
}

ScalarFunction StVoronoipolygonsFun::GetFunction() {
  return OfVoronoi(VoronoiPolygons);
}

ScalarFunction StVoronoilinesFun::GetFunction() {
  return OfVoronoi(VoronoiLines);
}

ScalarFunction StTriangulatepolygonFun::GetFunction() {
  return MakeGeoFunction(kSpaceAxes, {Geom("g1")}, LogicalType::GEOMETRY(),
                         TrianglesOfPolygons);
}

ScalarFunction StConcavehullFun::GetFunction() {
  return MakeGeoFunction(kAllAxes,
                         {Geom("param_geom"), Number("param_pctconvex"),
                          Flag("param_allow_holes", false)},
                         LogicalType::GEOMETRY(), ConcaveHulls);
}

ScalarFunction StSimplifypolygonhullFun::GetFunction() {
  return MakeGeoFunction(
    kAllAxes, {Geom(), Number("vertex_fraction"), Flag("is_outer", true)},
    LogicalType::GEOMETRY(), PolygonHulls);
}

ScalarFunctionSet StGeneratepointsFun::GetFunctions() {
  const auto geometry = LogicalType::GEOMETRY();
  auto random =
    MakeGeoFunction(kPlaneAxes, {Geom("area"), Integer("npoints")}, geometry,
                    RandomPoints, {.state = sdb::connector::InitRandomState});
  random.SetVolatile();
  return Overloads({
    std::move(random),
    MakeGeoFunction(kPlaneAxes,
                    {Geom("area"), Integer("npoints"), Integer("seed")},
                    geometry, SeededPoints),
  });
}

}  // namespace duckdb
