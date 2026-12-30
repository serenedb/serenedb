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

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/concave_hull.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/hull.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/polygon_hull.hpp"
#include "iresearch/utils/geo/polygon_triangles.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/sites.hpp"
#include "iresearch/utils/geo/triangulation.hpp"
#include "iresearch/utils/geo/voronoi.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/scalar/random/random_state.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::Grouping;
using irs::geo::PlaneResult;
using irs::geo::PlaneShape;
using irs::geo::PlaneShapeZ;
using irs::geo::ShapeWriter;
using irs::geo::Sites;
using irs::geo::Triangulation;
using enum GeometryType;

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
  static constexpr const char* kName = "ST_DelaunayTriangles";
  constexpr int32_t kEdges = 1;
  constexpr int32_t kTin = 2;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  PlaneShapeZ shape;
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
void EvaluateVoronoi(DataChunk& args, Vector& result, const char* function,
                     Add&& add, Write&& write) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  const irs::geo::Argument<GeometryRow> rows{args.data[0]};
  const irs::geo::Argument<GeometryRow> frames{args.data[2]};
  const auto tolerances = args.data[1].Values<double>();
  const bool is_constant = irs::geo::AreConstant(ArgumentsOf(args));
  result.SetVectorType(is_constant ? VectorType::CONSTANT_VECTOR
                                   : VectorType::FLAT_VECTOR);
  irs::geo::ResultColumn<string_t> out{result};
  PlaneShape shape;
  PlaneShape frame;
  Sites sites;
  irs::geo::Voronoi voronoi;
  PlaneResult parts;
  for (idx_t row = 0; row != (is_constant ? 1 : args.size()); ++row) {
    if (!rows.IsValid(row) || !tolerances[row].IsValid()) {
      out.SetNull(row);
      continue;
    }
    const auto tolerance = tolerances[row].GetValue();
    if (!(tolerance >= 0)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(function, " takes no negative tolerance"));
    }
    shape.Read(rows[row]);
    shape.CheckCoordinates(function);
    sites.Read(shape, shape.Runs());
    if (tolerance > 0) {
      sites.DropNear(tolerance);
    }
    auto box = shape.Bounds();
    const auto margin =
      std::max(box.high.x - box.low.x, box.high.y - box.low.y);
    box = {{box.low.x - margin, box.low.y - margin},
           {box.high.x + margin, box.high.y + margin}};
    if (frames.IsValid(row)) {
      frame.Read(frames[row]);
      frame.CheckCoordinates(function);
      box.Add(frame.Bounds());
    }
    parts.Clear(/*has_z=*/false);
    if (voronoi.Read(sites.Points(), box)) {
      add(voronoi, parts);
    }
    out.Set(row, write(shape, parts, writer));
  }
  FlatVector::SetSize(result, args.size());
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
  PlaneShapeZ shape;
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

string_t WriteConvexHull(const PlaneShape& shape, ShapeWriter& writer) {
  irs::geo::ConvexHull convex_hull;
  const auto hull = convex_hull.Compute(shape);
  const auto type = hull.size() == 1   ? POINT
                    : hull.size() == 2 ? LINESTRING
                                       : POLYGON;
  const auto* first = const_data_ptr_cast(hull.data());
  writer.Begin({type, shape.HasZ() ? VertexType::XYZ : VertexType::XY}, 1);
  writer.Part(
    {{first, first + sizeof(double), first + 2 * sizeof(double), nullptr},
     sizeof(irs::geo::HullVertex),
     hull.size()});
  writer.End();
  return writer.Finish();
}

void ConcaveHulls(DataChunk& args, ExpressionState&, Vector& result) {
  static constexpr const char* kName = "ST_ConcaveHull";
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::ConcaveHull hull{kName};
  PlaneShapeZ shape;
  PlaneResult area;
  Evaluate<string_t, GeometryRow, double, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double ratio, bool allows_holes) {
      if (!(ratio >= 0 && ratio <= 1)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(kName, " takes a fraction from 0 to 1, not ", ratio));
      }
      shape.Read(row);
      area.Clear(shape.HasZ());
      if (shape.IsEmpty()) {
        writer.Empty({POLYGON, area.Axes()});
        return writer.Finish();
      }
      const auto type = row.Shape().type;
      if (type == POLYGON || type == MULTIPOLYGON) {
        if (!hull.AroundAreas(shape, ratio, allows_holes, area)) {
          row.Read(writer);
          return writer.Finish();
        }
      } else if (!hull.AroundPoints(shape, ratio, allows_holes, area)) {
        return WriteConvexHull(shape, writer);
      }
      area.WritePolygons(writer, Grouping::Many);
      return writer.Finish();
    });
}

void PolygonHulls(DataChunk& args, ExpressionState&, Vector& result) {
  static constexpr const char* kName = "ST_SimplifyPolygonHull";
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::PolygonHull hull;
  PlaneShapeZ shape;
  PlaneResult area;
  Evaluate<string_t, GeometryRow, double, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double fraction, bool is_outer) {
      const auto type = row.Shape().type;
      if (type != POLYGON && type != MULTIPOLYGON) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG(kName, " takes only polygons"));
      }
      shape.Clear();
      row.Read(irs::geo::RingsWithInside{shape});
      shape.CheckCoordinates(kName);
      fraction = std::min(std::abs(fraction), 1.0);
      if (shape.IsEmpty() || !(fraction < 1)) {
        row.Read(writer);
        return writer.Finish();
      }
      area.Clear(shape.HasZ());
      hull.Compute(shape, fraction, is_outer, area);
      area.WritePolygons(
        writer, type == MULTIPOLYGON ? Grouping::Always : Grouping::None);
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
    const auto type = row.Shape().type;
    if (type != POLYGON && type != MULTIPOLYGON) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(kName, " takes only polygons"));
    }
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

  static constexpr const char* kName = "ST_GeneratePoints";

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
  const irs::geo::Argument<GeometryRow> rows{args.data[0]};
  const auto counts = args.data[1].Values<int32_t>();
  result.SetVectorType(VectorType::FLAT_VECTOR);
  irs::geo::ResultColumn<string_t> out{result};
  for (idx_t row = 0; row != args.size(); ++row) {
    const auto points =
      rows.IsValid(row) && counts[row].IsValid()
        ? generator.Compute(rows[row], counts[row].GetValue(), random)
        : std::nullopt;
    if (points) {
      out.Set(row, *points);
    } else {
      out.SetNull(row);
    }
  }
  FlatVector::SetSize(result, args.size());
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

using TriangleParameters = std::vector<GeoParameter>;

ScalarFunction ToGeometry(const TriangleParameters& parameters,
                          scalar_function_t execute) {
  return MakeGeoFunction(parameters, LogicalType::GEOMETRY(), execute,
                         GeoTypes::PropagateCRS);
}

ScalarFunction OfVoronoi(scalar_function_t execute) {
  auto function = ToGeometry(
    {{"g1", LogicalType::GEOMETRY()},
     {"tolerance", LogicalType::DOUBLE, Value::DOUBLE(0)},
     {"extend_to", LogicalType::GEOMETRY(), Value{LogicalType::GEOMETRY()}}},
    execute);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

}  // namespace

ScalarFunction StDelaunaytrianglesFun::GetFunction() {
  return ToGeometry({{"g1", LogicalType::GEOMETRY()},
                     {"tolerance", LogicalType::DOUBLE, Value::DOUBLE(0)},
                     {"flags", LogicalType::INTEGER, Value::INTEGER(0)}},
                    DelaunayTriangles);
}

ScalarFunction StVoronoipolygonsFun::GetFunction() {
  return OfVoronoi(VoronoiPolygons);
}

ScalarFunction StVoronoilinesFun::GetFunction() {
  return OfVoronoi(VoronoiLines);
}

ScalarFunction StTriangulatepolygonFun::GetFunction() {
  return ToGeometry({{"g1", LogicalType::GEOMETRY()}}, TrianglesOfPolygons);
}

ScalarFunction StConcavehullFun::GetFunction() {
  return ToGeometry(
    {{"param_geom", LogicalType::GEOMETRY()},
     {"param_pctconvex", LogicalType::DOUBLE},
     {"param_allow_holes", LogicalType::BOOLEAN, Value::BOOLEAN(false)}},
    ConcaveHulls);
}

ScalarFunction StSimplifypolygonhullFun::GetFunction() {
  return ToGeometry({{"geom", LogicalType::GEOMETRY()},
                     {"vertex_fraction", LogicalType::DOUBLE},
                     {"is_outer", LogicalType::BOOLEAN, Value::BOOLEAN(true)}},
                    PolygonHulls);
}

ScalarFunctionSet StGeneratepointsFun::GetFunctions() {
  ScalarFunctionSet set;
  TriangleParameters parameters{{"area", LogicalType::GEOMETRY()},
                                {"npoints", LogicalType::INTEGER}};
  auto random = ToGeometry(parameters, RandomPoints);
  random.SetInitStateCallback(sdb::connector::InitRandomState);
  random.SetVolatile();
  set.AddFunction(random);
  parameters.push_back({"seed", LogicalType::INTEGER});
  set.AddFunction(ToGeometry(parameters, SeededPoints));
  return set;
}

}  // namespace duckdb
