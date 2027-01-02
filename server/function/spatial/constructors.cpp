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
#include <cmath>
#include <optional>
#include <string_view>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/shape_joiner.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/list_aggregate.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

using irs::geo::AreConstant;
using irs::geo::Columns;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::GeometryRows;
using irs::geo::GeometryTree;
using irs::geo::Member;
using irs::geo::ShapeWriter;
using irs::geo::Vertex;
using irs::geo::Vertices;
using enum GeometryType;

string_t WritePoint(ShapeWriter& writer, const Vertex& vertex) {
  writer.Begin({POINT, vertex.axes}, 1);
  writer.Part(VerticesOf(vertex));
  writer.End();
  return writer.Finish();
}

template<VertexType Axes>
void MakePoint(DataChunk& args, ExpressionState&, Vector& result) {
  constexpr size_t kCount = 2 + HasZ(Axes) + HasM(Axes);
  const auto axes = ArgumentsOf(args).first(kCount);
  if (!AreConstant(axes)) {
    irs::geo::MakePoints(Axes, axes, args.size(), result);
    return;
  }
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  const auto write = [&](double x, double y, double third, double fourth) {
    Vertex vertex{.at = {x, y, third, fourth}, .axes = Axes, .empty = false};
    if (!HasZ(Axes)) {
      std::swap(vertex.at[2], vertex.at[3]);
    }
    return WritePoint(writer, vertex);
  };
  if constexpr (kCount == 2) {
    Evaluate<string_t, double, double>(
      axes, args.size(), result,
      [&](double x, double y) { return write(x, y, 0, 0); });
  } else if constexpr (kCount == 3) {
    Evaluate<string_t, double, double, double>(
      axes, args.size(), result,
      [&](double x, double y, double z) { return write(x, y, z, 0); });
  } else {
    Evaluate<string_t, double, double, double, double>(axes, args.size(),
                                                       result, write);
  }
}

[[noreturn]] IRS_NO_INLINE void ThrowNoLine() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Input geometries must be points or lines"));
}

class LineBuilder {
 public:
  void Clear() {
    _line.Clear();
    _axes = VertexType::XY;
    _has_parts = false;
  }

  bool Add(const GeometryRow& row) {
    const auto [type, axes] = row.Shape();
    if (type != POINT && type != MULTIPOINT && type != LINESTRING) {
      return false;
    }
    _tree.Read(row);
    _axes = VertexType{static_cast<uint8_t>(std::to_underlying(_axes) |
                                            std::to_underlying(axes))};
    _has_parts = true;
    for (const auto& run : _tree.RunsOf(_tree.Root())) {
      for (idx_t at = 0; at != run.size(); ++at) {
        const auto vertex = Columns::At(run, at);
        if ((type != LINESTRING && run.IsEmpty(at)) ||
            (type == LINESTRING && at == 0 && _line.size() != 0 &&
             vertex == Columns::At(_line.View(), _line.size() - 1))) {
          continue;
        }
        _line.Add(vertex);
      }
    }
    return true;
  }

  std::optional<string_t> Finish(ShapeWriter& writer) const {
    if (!_has_parts) {
      return std::nullopt;
    }
    writer.Begin({LINESTRING, _axes}, 1);
    writer.Part(_line.View());
    writer.End();
    return writer.Finish();
  }

 private:
  GeometryTree _tree;
  Columns _line;
  VertexType _axes = VertexType::XY;
  bool _has_parts = false;
};

void MakeLine(DataChunk& args, ExpressionState&, Vector& result) {
  LineBuilder line;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      line.Clear();
      if (!line.Add(left) || !line.Add(right)) {
        ThrowNoLine();
      }
      return line.Finish(writer);
    });
}

template<typename Function>
void ForEachIn(const GeometryRows& rows, const list_entry_t& list,
               Function&& function) {
  for (auto at = list.offset; at != list.offset + list.length; ++at) {
    if (rows.IsValid(at)) {
      function(GeometryRow{rows, at});
    }
  }
}

void MakeLines(const Vector& lists, idx_t count, Vector& result,
               const FunctionData*) {
  LineBuilder line;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  const GeometryRows rows{ListVector::GetChild(lists)};
  Evaluate<string_t, list_entry_t>(
    {&lists, 1}, count, result, [&](const list_entry_t& list) {
      line.Clear();
      ForEachIn(rows, list, [&](const GeometryRow& row) { line.Add(row); });
      return line.Finish(writer);
    });
}

void LineFromMultiPoint(DataChunk& args, ExpressionState&, Vector& result) {
  GeometryTree tree;
  Columns line;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      const auto [type, axes] = row.Shape();
      if (type != MULTIPOINT) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("ST_LineFromMultiPoint takes only multipoints"));
      }
      tree.Read(row);
      line.Clear();
      for (const auto& run : tree.RunsOf(tree.Root())) {
        for (idx_t at = 0; at != run.size(); ++at) {
          if (!run.IsEmpty(at)) {
            line.Add(run, at);
          }
        }
      }
      writer.Begin({LINESTRING, axes}, 1);
      writer.Part(line.View());
      writer.End();
      return writer.Finish();
    });
}

const Vertices& RequireRing(const GeometryTree& tree, std::string_view what) {
  const auto& root = tree.Root();
  if (root.Type() != LINESTRING) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ST_MakePolygon: ", what, " is not a line"));
  }
  const auto& ring = tree.RunsOf(root)[0];
  if (ring.size() < 4) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ST_MakePolygon: ", what, " must have at least 4 points"));
  }
  for (size_t axis = 0; axis != 2; ++axis) {
    if (ring.At(axis, 0) != ring.At(axis, ring.size() - 1)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ST_MakePolygon: ", what, " must be closed"));
    }
  }
  return ring;
}

template<bool WithHoles>
void MakePolygon(DataChunk& args, ExpressionState&, Vector& result) {
  GeometryTree shell;
  std::vector<GeometryTree> holes;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  const auto write = [&](const GeometryRow& row) {
    shell.Read(row);
    const auto& ring = RequireRing(shell, "the shell");
    writer.Begin({POLYGON, shell.Root().shape.vertex},
                 static_cast<uint32_t>(1 + holes.size()));
    writer.Part(ring);
    for (const auto& hole : holes) {
      writer.Part(RequireRing(hole, "a hole"));
    }
    writer.End();
    return writer.Finish();
  };
  if constexpr (WithHoles) {
    const GeometryRows rows{ListVector::GetChild(args.data[1])};
    Evaluate<string_t, GeometryRow, list_entry_t>(
      ArgumentsOf(args), args.size(), result,
      [&](const GeometryRow& row, const list_entry_t& list) {
        holes.clear();
        ForEachIn(rows, list, [&](const GeometryRow& hole) {
          holes.emplace_back().Read(hole);
        });
        return write(row);
      });
  } else {
    Evaluate<string_t, GeometryRow>(ArgumentsOf(args), args.size(), result,
                                    write);
  }
}

void MakeEnvelope(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, double, double, double, double>(
    ArgumentsOf(args), args.size(), result,
    [&](double x_min, double y_min, double x_max, double y_max) {
      return writer.Rectangle({{x_min, y_min}, {x_max, y_max}});
    });
}

using irs::geo::ShapeJoiner;

void Collect(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeJoiner joiner;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  const auto& left = args.data[0];
  const auto& right = args.data[1];
  const GeometryRows left_rows{left};
  const GeometryRows right_rows{right};
  const bool constant = AreConstant(ArgumentsOf(args));
  result.SetVectorType(constant ? VectorType::CONSTANT_VECTOR
                                : VectorType::FLAT_VECTOR);
  auto* out = FlatVector::GetDataMutableUnsafe<string_t>(result);
  auto& valid = result.BufferMutable().GetValidityMask();
  const auto count = constant ? idx_t{1} : args.size();
  for (idx_t at = 0; at != count; ++at) {
    const bool has_left = left_rows.IsValid(at);
    const bool has_right = right_rows.IsValid(at);
    if (!has_left && !has_right) {
      valid.SetInvalid(at);
      continue;
    }
    if (has_left != has_right) {
      GeometryRow{has_left ? left_rows : right_rows, at}.Read(writer);
      out[at] = writer.Finish();
      continue;
    }
    joiner.Clear();
    joiner.Add({left_rows, at});
    joiner.Add({right_rows, at});
    out[at] = *joiner.Finish(writer);
  }
  FlatVector::SetSize(result, args.size());
}

void CollectLists(const Vector& lists, idx_t count, Vector& result,
                  const FunctionData*) {
  ShapeJoiner joiner;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  const GeometryRows rows{ListVector::GetChild(lists)};
  Evaluate<string_t, list_entry_t>(
    {&lists, 1}, count, result, [&](const list_entry_t& list) {
      joiner.Clear();
      ForEachIn(rows, list, [&](const GeometryRow& row) { joiner.Add(row); });
      return joiner.Finish(writer);
    });
}

std::vector<GeoParameter> Coordinates(std::string_view axes) {
  std::vector<GeoParameter> parameters;
  for (const auto axis : axes) {
    parameters.push_back({axis == 'x'   ? "xcoordinate"
                          : axis == 'y' ? "ycoordinate"
                          : axis == 'z' ? "zcoordinate"
                                        : "mcoordinate",
                          LogicalType::DOUBLE});
  }
  return parameters;
}

template<VertexType Axes>
ScalarFunction PointOfCoordinates(std::string_view axes) {
  return MakeGeoFunction(Coordinates(axes), LogicalType::GEOMETRY(),
                         MakePoint<Axes>);
}

GeoParameter Srid() {
  return {"srid", LogicalType::INTEGER, Value::INTEGER(0)};
}

template<VertexType Axes>
ScalarFunction PointWithSrid(std::string_view axes) {
  auto parameters = Coordinates(axes);
  parameters.push_back(Srid());
  return MakeGeoFunction(parameters, LogicalType::GEOMETRY(), MakePoint<Axes>,
                         BindSrid);
}

ScalarFunction OfGeometries(std::span<const GeoParameter> parameters,
                            scalar_function_t execute) {
  return MakeGeoFunction(parameters, LogicalType::GEOMETRY(), execute,
                         GeoTypes::PropagateCRS);
}

LogicalType Geometries() { return LogicalType::LIST(LogicalType::GEOMETRY()); }

}  // namespace

ScalarFunction StPointFun::GetFunction() {
  return PointWithSrid<VertexType::XY>("xy");
}

ScalarFunctionSet StMakepointFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(PointOfCoordinates<VertexType::XY>("xy"));
  set.AddFunction(PointOfCoordinates<VertexType::XYZ>("xyz"));
  set.AddFunction(PointOfCoordinates<VertexType::XYZM>("xyzm"));
  return set;
}

ScalarFunction StMakepointmFun::GetFunction() {
  return PointOfCoordinates<VertexType::XYM>("xym");
}

ScalarFunction StPointzFun::GetFunction() {
  return PointWithSrid<VertexType::XYZ>("xyz");
}

ScalarFunction StPointmFun::GetFunction() {
  return PointWithSrid<VertexType::XYM>("xym");
}

ScalarFunction StPointzmFun::GetFunction() {
  return PointWithSrid<VertexType::XYZM>("xyzm");
}

ScalarFunctionSet StMakelineFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(OfGeometries(
    std::array<GeoParameter, 2>{
      {{"geom1", LogicalType::GEOMETRY()}, {"geom2", LogicalType::GEOMETRY()}}},
    MakeLine));
  set.AddFunction(
    OfGeometries(std::array<GeoParameter, 1>{{{"geoms", Geometries()}}},
                 ExecuteGeoLists<MakeLines>));
  return set;
}

AggregateFunction MakelineAggregateFun::GetFunction() {
  return GeoListAggregate<MakeLines>();
}

ScalarFunction StLinefrommultipointFun::GetFunction() {
  return OfGeometries(
    std::array<GeoParameter, 1>{{{"points", LogicalType::GEOMETRY()}}},
    LineFromMultiPoint);
}

ScalarFunctionSet StMakepolygonFun::GetFunctions() {
  const std::array<GeoParameter, 2> parameters{
    {{"shell", LogicalType::GEOMETRY()}, {"holes", Geometries()}}};
  ScalarFunctionSet set;
  set.AddFunction(
    OfGeometries(std::span{parameters}.first(1), MakePolygon<false>));
  set.AddFunction(OfGeometries(parameters, MakePolygon<true>));
  return set;
}

ScalarFunction StPolygonFun::GetFunction() {
  return MakeGeoFunction(
    std::array<GeoParameter, 2>{
      {{"shell", LogicalType::GEOMETRY()}, {"srid", LogicalType::INTEGER}}},
    LogicalType::GEOMETRY(), MakePolygon<false>, BindSrid);
}

ScalarFunction StMakeenvelopeFun::GetFunction() {
  return MakeGeoFunction(std::array<GeoParameter, 5>{{
                           {"xmin", LogicalType::DOUBLE},
                           {"ymin", LogicalType::DOUBLE},
                           {"xmax", LogicalType::DOUBLE},
                           {"ymax", LogicalType::DOUBLE},
                           Srid(),
                         }},
                         LogicalType::GEOMETRY(), MakeEnvelope, BindSrid);
}

ScalarFunctionSet StCollectFun::GetFunctions() {
  ScalarFunctionSet set;
  auto pair = OfGeometries(
    std::array<GeoParameter, 2>{
      {{"geom1", LogicalType::GEOMETRY()}, {"geom2", LogicalType::GEOMETRY()}}},
    Collect);
  pair.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  set.AddFunction(std::move(pair));
  set.AddFunction(
    OfGeometries(std::array<GeoParameter, 1>{{{"geoms", Geometries()}}},
                 ExecuteGeoLists<CollectLists>));
  return set;
}

AggregateFunction CollectAggregateFun::GetFunction() {
  return GeoListAggregate<CollectLists>();
}

AggregateFunction StMemcollectFun::GetFunction() {
  return CollectAggregateFun::GetFunction();
}

}  // namespace duckdb
