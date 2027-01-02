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

#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/row_writer.hpp"
#include "iresearch/utils/geo/shape_joiner.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/list_aggregate.hpp"

namespace duckdb {
namespace {

using irs::geo::AreConstant;
using irs::geo::Columns;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::GeometryRows;
using irs::geo::GeometryTree;
using irs::geo::RowWriter;
using irs::geo::ShapeJoiner;
using irs::geo::ShapeWriter;
using irs::geo::Vertex;
using irs::geo::Vertices;
using enum GeometryType;

template<VertexType Axes>
void MakePoint(DataChunk& args, ExpressionState&, Vector& result) {
  constexpr size_t kCount = GetDimensions(Axes);
  const auto axes = ArgumentsOf(args).first(kCount);
  if (!AreConstant(axes)) {
    irs::geo::MakePoints(Axes, axes, args.size(), result);
    return;
  }
  const auto point = [](double x, double y, double third = 0,
                        double fourth = 0) {
    return Vertex{
      .at = {x, y, HasZ(Axes) ? third : 0, HasZ(Axes) ? fourth : third},
      .axes = Axes,
      .empty = false};
  };
  if constexpr (kCount == 2) {
    Evaluate<Vertex, double, double>(axes, args.size(), result, point);
  } else if constexpr (kCount == 3) {
    Evaluate<Vertex, double, double, double>(axes, args.size(), result, point);
  } else {
    Evaluate<Vertex, double, double, double, double>(axes, args.size(), result,
                                                     point);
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

void MakeLines(const Vector& lists, idx_t count, Vector& result,
               const FunctionData*) {
  LineBuilder line;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  const GeometryRows rows{ListVector::GetChild(lists)};
  Evaluate<string_t, list_entry_t>(
    {&lists, 1}, count, result, [&](const list_entry_t& list) {
      line.Clear();
      ForEachShape(rows, list, [&](const GeometryRow& row) { line.Add(row); });
      return line.Finish(writer);
    });
}

void LineFromMultiPoint(DataChunk& args, ExpressionState&, Vector& result) {
  GeometryTree tree;
  Columns line;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      RequireType(row, MULTIPOINT, "ST_LineFromMultiPoint");
      tree.Read(row);
      line.Clear();
      for (const auto& run : tree.RunsOf(tree.Root())) {
        for (idx_t at = 0; at != run.size(); ++at) {
          if (!run.IsEmpty(at)) {
            line.Add(run, at);
          }
        }
      }
      writer.Begin({LINESTRING, row.Shape().vertex}, 1);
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
        ForEachShape(rows, list, [&](const GeometryRow& hole) {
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

void Collect(DataChunk& args, ExpressionState&, Vector& result) {
  using MaybeRow = std::optional<GeometryRow>;
  RowWriter writer{ArgumentsOf(args), result};
  ShapeJoiner joiner{writer};
  Evaluate<string_t, MaybeRow, MaybeRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const MaybeRow& left, const MaybeRow& right) {
      if (!left || !right) {
        const auto& only = left ? left : right;
        return only ? std::optional{writer.Same(*only)} : std::nullopt;
      }
      joiner.Add(*left);
      joiner.Add(*right);
      return joiner.Finish();
    });
}

void CollectLists(const Vector& lists, idx_t count, Vector& result,
                  const FunctionData*) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  ShapeJoiner joiner{writer};
  const GeometryRows rows{ListVector::GetChild(lists)};
  Evaluate<string_t, list_entry_t>(
    {&lists, 1}, count, result, [&](const list_entry_t& list) {
      ForEachShape(rows, list,
                   [&](const GeometryRow& row) { joiner.Add(row); });
      return joiner.Finish();
    });
}

std::vector<GeoParameter> Coordinates(VertexType axes) {
  std::vector<GeoParameter> parameters{Number("xcoordinate"),
                                       Number("ycoordinate")};
  if (HasZ(axes)) {
    parameters.push_back(Number("zcoordinate"));
  }
  if (HasM(axes)) {
    parameters.push_back(Number("mcoordinate"));
  }
  return parameters;
}

template<VertexType Axes>
ScalarFunction PointOfCoordinates() {
  return MakeGeoFunction(kNoAxes, Coordinates(Axes), LogicalType::GEOMETRY(),
                         MakePoint<Axes>);
}

template<VertexType Axes>
ScalarFunction PointWithSrid() {
  auto parameters = Coordinates(Axes);
  parameters.push_back(Integer("srid", 0));
  return MakeGeoFunction(kNoAxes, std::move(parameters),
                         LogicalType::GEOMETRY(), MakePoint<Axes>,
                         {.bind = BindSrid});
}

ScalarFunction Constructor(std::vector<GeoParameter> parameters,
                           scalar_function_t execute,
                           const GeoTraits& traits = {}) {
  return MakeGeoFunction(kAllAxes, std::move(parameters),
                         LogicalType::GEOMETRY(), execute, traits);
}

}  // namespace

ScalarFunction StPointFun::GetFunction() {
  return PointWithSrid<VertexType::XY>();
}

ScalarFunctionSet StMakepointFun::GetFunctions() {
  return Overloads({
    PointOfCoordinates<VertexType::XY>(),
    PointOfCoordinates<VertexType::XYZ>(),
    PointOfCoordinates<VertexType::XYZM>(),
  });
}

ScalarFunction StMakepointmFun::GetFunction() {
  return PointOfCoordinates<VertexType::XYM>();
}

ScalarFunction StPointzFun::GetFunction() {
  return PointWithSrid<VertexType::XYZ>();
}

ScalarFunction StPointmFun::GetFunction() {
  return PointWithSrid<VertexType::XYM>();
}

ScalarFunction StPointzmFun::GetFunction() {
  return PointWithSrid<VertexType::XYZM>();
}

ScalarFunctionSet StMakelineFun::GetFunctions() {
  return Overloads({
    Constructor({Geom("geom1"), Geom("geom2")}, MakeLine),
    Constructor({Geoms()}, ExecuteGeoLists<MakeLines>),
  });
}

AggregateFunction MakelineAggregateFun::GetFunction() {
  return GeoListAggregate<MakeLines>(kAllAxes);
}

ScalarFunction StLinefrommultipointFun::GetFunction() {
  return Constructor({Geom("points")}, LineFromMultiPoint);
}

ScalarFunctionSet StMakepolygonFun::GetFunctions() {
  return Overloads({
    Constructor({Geom("shell")}, MakePolygon<false>),
    Constructor({Geom("shell"), Geoms("holes")}, MakePolygon<true>),
  });
}

ScalarFunction StPolygonFun::GetFunction() {
  return Constructor({Geom("shell"), Integer("srid")}, MakePolygon<false>,
                     {.bind = BindSrid});
}

ScalarFunction StMakeenvelopeFun::GetFunction() {
  return MakeGeoFunction(kNoAxes,
                         {Number("xmin"), Number("ymin"), Number("xmax"),
                          Number("ymax"), Integer("srid", 0)},
                         LogicalType::GEOMETRY(), MakeEnvelope,
                         {.bind = BindSrid});
}

ScalarFunctionSet StCollectFun::GetFunctions() {
  return Overloads({
    Constructor({Geom("geom1"), Geom("geom2")}, Collect, {.takes_null = true}),
    Constructor({Geoms()}, ExecuteGeoLists<CollectLists>),
  });
}

AggregateFunction CollectAggregateFun::GetFunction() {
  return GeoListAggregate<CollectLists>(kAllAxes);
}

}  // namespace duckdb
