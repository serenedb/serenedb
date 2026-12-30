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

#include "iresearch/utils/geo/accessors.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <optional>
#include <string_view>

#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/measures.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::GeometryTree;
using irs::geo::Member;
using irs::geo::ShapeWriter;
using irs::geo::Slice;
using irs::geo::Vertices;
using enum GeometryType;

template<typename Result, typename Function>
void OfRow(DataChunk& args, Vector& result, Function&& function) {
  Evaluate<Result, GeometryRow>(ArgumentsOf(args), args.size(), result,
                                std::forward<Function>(function));
}

template<typename Function>
void PartOfRow(DataChunk& args, Vector& result, Function&& function) {
  GeometryTree tree;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row) -> std::optional<string_t> {
      tree.Read(row);
      return function(tree, writer) ? std::optional{writer.Finish()}
                                    : std::nullopt;
    });
}

template<typename Function>
void NumberedPartOfRow(DataChunk& args, Vector& result, Function&& function) {
  GeometryTree tree;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t n) -> std::optional<string_t> {
      tree.Read(row);
      return function(tree, n, writer) ? std::optional{writer.Finish()}
                                       : std::nullopt;
    });
}

std::string_view NameOf(GeometryType type) {
  constexpr std::array<std::string_view, 8> kNames{
    "GEOMETRY",   "POINT",           "LINESTRING",   "POLYGON",
    "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON", "GEOMETRYCOLLECTION"};
  return kNames[static_cast<size_t>(type)];
}

std::string_view StandardNameOf(GeometryType type) {
  constexpr std::array<std::string_view, 8> kNames{
    "ST_Geometry",     "ST_Point",
    "ST_LineString",   "ST_Polygon",
    "ST_MultiPoint",   "ST_MultiLineString",
    "ST_MultiPolygon", "ST_GeometryCollection"};
  return kNames[static_cast<size_t>(type)];
}

void TypeName(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  OfRow<string_t>(args, result, [&](const GeometryRow& row) {
    const auto [type, vertex] = row.Shape();
    if (vertex != VertexType::XYM) {
      return heap.AddString(NameOf(type));
    }
    return heap.AddString(std::string{NameOf(type)} + "M");
  });
}

void StandardTypeName(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  OfRow<string_t>(args, result, [&](const GeometryRow& row) {
    return heap.AddString(StandardNameOf(row.Shape().type));
  });
}

constexpr int32_t DimensionOf(GeometryType type) noexcept {
  switch (type) {
    case LINESTRING:
    case MULTILINESTRING:
      return 1;
    case POLYGON:
    case MULTIPOLYGON:
      return 2;
    default:
      return 0;
  }
}

struct DimensionSink {
  void Begin(GeometryShape shape, uint32_t) noexcept {
    dimension = std::max(dimension, DimensionOf(shape.type));
  }
  void Part(const Vertices&) noexcept {}
  void End() noexcept {}

  int32_t dimension = 0;
};

void Dimension(DataChunk& args, ExpressionState&, Vector& result) {
  OfRow<int32_t>(args, result, [](const GeometryRow& row) {
    const auto type = row.Shape().type;
    if (type != GEOMETRYCOLLECTION) {
      return DimensionOf(type);
    }
    DimensionSink sink;
    row.Read(sink);
    return sink.dimension;
  });
}

void AxisCount(DataChunk& args, ExpressionState&, Vector& result) {
  OfRow<int16_t>(args, result, [](const GeometryRow& row) {
    return static_cast<int16_t>(GetDimensions(row.Shape().vertex));
  });
}

template<size_t Axis>
void HasAxis(DataChunk& args, ExpressionState&, Vector& result) {
  OfRow<bool>(args, result, [](const GeometryRow& row) {
    return irs::geo::HasAxis(row.Shape().vertex, Axis);
  });
}

void AxisFlags(DataChunk& args, ExpressionState&, Vector& result) {
  OfRow<int16_t>(args, result, [](const GeometryRow& row) {
    const auto vertex = row.Shape().vertex;
    return static_cast<int16_t>((HasZ(vertex) ? 2 : 0) +
                                (HasM(vertex) ? 1 : 0));
  });
}

void PointCount(DataChunk& args, ExpressionState&, Vector& result) {
  irs::geo::VertexCounts(args.data[0], args.size(), result);
}

struct CountSink {
  void Begin(GeometryShape shape, uint32_t count) noexcept {
    if (depth++ == 0) {
      top = shape.type;
      parts = count;
    }
    polygon = shape.type == POLYGON;
  }

  void Part(const Vertices& vertices) noexcept {
    rings += polygon;
    for (idx_t at = 0; empty && at != vertices.size(); ++at) {
      empty =
        (top == POINT || top == MULTIPOINT || top == GEOMETRYCOLLECTION) &&
        vertices.IsEmpty(at);
    }
    if (depth == 1 && top == LINESTRING) {
      line_vertices = static_cast<int32_t>(vertices.size());
    }
  }

  void End() noexcept { --depth; }

  GeometryType top = INVALID;
  int32_t depth = 0;
  uint32_t parts = 0;
  int32_t rings = 0;
  int32_t line_vertices = 0;
  bool polygon = false;
  bool empty = true;
};

CountSink Count(const GeometryRow& row) {
  CountSink sink;
  row.Read(sink);
  return sink;
}

void LinePointCount(DataChunk& args, ExpressionState&, Vector& result) {
  OfRow<int32_t>(args, result,
                 [](const GeometryRow& row) -> std::optional<int32_t> {
                   if (row.Shape().type != LINESTRING) {
                     return std::nullopt;
                   }
                   return Count(row).line_vertices;
                 });
}

constexpr bool IsCollection(GeometryType type) noexcept {
  return type >= MULTIPOINT;
}

void MemberCount(DataChunk& args, ExpressionState&, Vector& result) {
  OfRow<int32_t>(args, result, [](const GeometryRow& row) {
    const auto sink = Count(row);
    return sink.empty
             ? 0
             : static_cast<int32_t>(IsCollection(sink.top) ? sink.parts : 1);
  });
}

void RingCount(DataChunk& args, ExpressionState&, Vector& result) {
  OfRow<int32_t>(args, result,
                 [](const GeometryRow& row) { return Count(row).rings; });
}

void HoleCount(DataChunk& args, ExpressionState&, Vector& result) {
  OfRow<int32_t>(args, result,
                 [](const GeometryRow& row) -> std::optional<int32_t> {
                   if (row.Shape().type != POLYGON) {
                     return std::nullopt;
                   }
                   return std::max(Count(row).rings - 1, 0);
                 });
}

void IsEmpty(DataChunk& args, ExpressionState&, Vector& result) {
  OfRow<bool>(args, result,
              [](const GeometryRow& row) { return Count(row).empty; });
}

void IsCollectionRow(DataChunk& args, ExpressionState&, Vector& result) {
  OfRow<bool>(args, result, [](const GeometryRow& row) {
    return IsCollection(row.Shape().type);
  });
}

struct ClosedSink {
  void Begin(GeometryShape shape, uint32_t parts) noexcept {
    line = shape.type != POINT && shape.type != MULTIPOINT;
    closed &= parts != 0;
  }

  void Part(const Vertices& vertices) noexcept {
    const auto count = vertices.size();
    if (count == 0 || (!line && count == 1 && vertices.IsEmpty(0))) {
      closed = false;
      return;
    }
    for (size_t axis = 0; line && axis != 3; ++axis) {
      closed &= !vertices.Has(axis) ||
                vertices.At(axis, 0) == vertices.At(axis, count - 1);
    }
  }

  void End() noexcept {}

  bool line = false;
  bool closed = true;
};

void IsClosed(DataChunk& args, ExpressionState&, Vector& result) {
  OfRow<bool>(args, result, [](const GeometryRow& row) {
    ClosedSink sink;
    row.Read(sink);
    return sink.closed;
  });
}

template<size_t Axis>
void Ordinate(DataChunk& args, ExpressionState&, Vector& result) {
  constexpr std::array<std::string_view, irs::geo::kAxes> kNames{
    "ST_X", "ST_Y", "ST_Z", "ST_M"};
  irs::geo::OrdinatesOfPoints(args.data[0], Axis, args.size(), result,
                              kNames[Axis]);
}

bool WritePoint(const Vertices& vertices, idx_t at, VertexType axes,
                ShapeWriter& writer) {
  writer.Begin({POINT, axes}, 1);
  writer.Part(Slice(vertices, at, 1));
  writer.End();
  return true;
}

bool WriteLine(const Vertices& vertices, VertexType axes, ShapeWriter& writer) {
  writer.Begin({LINESTRING, axes}, 1);
  writer.Part(vertices);
  writer.End();
  return true;
}

bool WriteStart(const GeometryTree& tree, ShapeWriter& writer) {
  const auto nodes = tree.Nodes();
  const auto first = absl::c_find_if(nodes, [](const GeometryTree::Node& node) {
    return node.Type() < MULTIPOLYGON || node.parts == 0;
  });
  const auto runs = tree.RunsOf(*first);
  const bool points = first->Type() == POINT || first->Type() == MULTIPOINT;
  return !runs.empty() && runs[0].size() != 0 &&
         !(points && runs[0].IsEmpty(0)) &&
         WritePoint(runs[0], 0, first->shape.vertex, writer);
}

bool WritePointN(const GeometryTree& tree, int64_t n, ShapeWriter& writer) {
  const auto& root = tree.Root();
  if (root.Type() != LINESTRING) {
    return false;
  }
  const auto& line = tree.RunsOf(root)[0];
  const auto count = static_cast<int64_t>(line.size());
  const auto at = n < 0 ? count + n : n - 1;
  return at >= 0 && at < count &&
         WritePoint(line, static_cast<idx_t>(at), root.shape.vertex, writer);
}

void StartPoint(DataChunk& args, ExpressionState&, Vector& result) {
  PartOfRow(args, result, WriteStart);
}

void EndPoint(DataChunk& args, ExpressionState&, Vector& result) {
  PartOfRow(args, result, [](const GeometryTree& tree, ShapeWriter& writer) {
    return WritePointN(tree, -1, writer);
  });
}

void PointN(DataChunk& args, ExpressionState&, Vector& result) {
  NumberedPartOfRow(args, result, WritePointN);
}

void GeometryN(DataChunk& args, ExpressionState&, Vector& result) {
  NumberedPartOfRow(
    args, result, [](const GeometryTree& tree, int32_t n, ShapeWriter& writer) {
      const auto& root = tree.Root();
      if (tree.IsEmpty(root)) {
        return false;
      }
      int32_t at = 0;
      tree.ForEachMember(root, [&](const Member& member) {
        if (++at == n) {
          Write(tree, member, writer);
        }
      });
      return n >= 1 && n <= at;
    });
}

void ExteriorRing(DataChunk& args, ExpressionState&, Vector& result) {
  PartOfRow(args, result, [](const GeometryTree& tree, ShapeWriter& writer) {
    const auto& root = tree.Root();
    if (root.Type() != POLYGON) {
      return false;
    }
    const auto rings = tree.RunsOf(root);
    return WriteLine(rings.empty() ? Vertices{{}, sizeof(double), 0} : rings[0],
                     root.shape.vertex, writer);
  });
}

void InteriorRingN(DataChunk& args, ExpressionState&, Vector& result) {
  NumberedPartOfRow(
    args, result, [](const GeometryTree& tree, int32_t n, ShapeWriter& writer) {
      const auto& root = tree.Root();
      if (root.Type() != POLYGON) {
        return false;
      }
      const auto rings = tree.RunsOf(root);
      return n >= 1 && static_cast<size_t>(n) < rings.size() &&
             WriteLine(rings[static_cast<size_t>(n)], root.shape.vertex,
                       writer);
    });
}

void Points(DataChunk& args, ExpressionState&, Vector& result) {
  PartOfRow(args, result, [](const GeometryTree& tree, ShapeWriter& writer) {
    const auto for_each_point = [&](auto&& on_point) {
      for (const auto& node : tree.Nodes()) {
        const bool points = node.Type() == POINT || node.Type() == MULTIPOINT;
        for (const auto& run : tree.RunsOf(node)) {
          for (idx_t at = 0; at != run.size(); ++at) {
            if (!points || !run.IsEmpty(at)) {
              on_point(Slice(run, at, 1));
            }
          }
        }
      }
    };
    uint32_t count = 0;
    for_each_point([&](const Vertices&) { ++count; });
    writer.Begin({MULTIPOINT, tree.Root().shape.vertex}, count);
    for_each_point([&](const Vertices& point) { writer.Part(point); });
    writer.End();
    return true;
  });
}

struct OrientationSink {
  void Begin(GeometryShape shape, uint32_t) noexcept {
    in_polygon = shape.type == POLYGON;
    is_shell = true;
  }

  void Part(const Vertices& vertices) noexcept {
    if (!in_polygon || vertices.size() == 0) {
      return;
    }
    const auto area = irs::geo::SignedRingArea(vertices);
    counter_clockwise &= is_shell ? area > 0 : area <= 0;
    clockwise &= is_shell ? area < 0 : area >= 0;
    is_shell = false;
  }

  void End() noexcept {}

  bool in_polygon = false;
  bool is_shell = true;
  bool counter_clockwise = true;
  bool clockwise = true;
};

template<bool ShellsCounterClockwise>
void AreRingsOriented(DataChunk& args, ExpressionState&, Vector& result) {
  OfRow<bool>(args, result, [](const GeometryRow& row) {
    OrientationSink sink;
    row.Read(sink);
    return ShellsCounterClockwise ? sink.counter_clockwise : sink.clockwise;
  });
}

ScalarFunction OfGeometry(const LogicalType& type, scalar_function_t execute) {
  return MakeGeoFunction(
    std::array<GeoParameter, 1>{{{"geom", LogicalType::GEOMETRY()}}}, type,
    execute, GeoTypes::PropagateCRS);
}

ScalarFunction NumberedOfGeometry(scalar_function_t execute) {
  return MakeGeoFunction(
    std::array<GeoParameter, 2>{
      {{"geom", LogicalType::GEOMETRY()}, {"n", LogicalType::INTEGER}}},
    LogicalType::GEOMETRY(), execute, GeoTypes::PropagateCRS);
}

ScalarFunction OfStructure(const LogicalType& type, scalar_function_t execute) {
  return ReadsOnly(GeometryAxes::None(),
                   NeverFailing(OfGeometry(type, execute)));
}

ScalarFunctionSet OfStructures(const LogicalType& result,
                               scalar_function_t execute) {
  return ForEachGeoType([&](const LogicalType& type) {
    return ReadsOnly(GeometryAxes::None(),
                     NeverFailing(MakeGeoFunction(
                       std::array<GeoParameter, 1>{{{"geom", type}}}, result,
                       execute, GeoTypes::PropagateCRS)));
  });
}

template<size_t Axis>
ScalarFunction OfAxis() {
  return ReadsOnly(GeometryAxes::Of(Axis),
                   OfGeometry(LogicalType::DOUBLE, Ordinate<Axis>));
}

}  // namespace

ScalarFunctionSet GeometrytypeFun::GetFunctions() {
  return OfStructures(LogicalType::VARCHAR, TypeName);
}

ScalarFunction StGeometrytypeFun::GetFunction() {
  return OfStructure(LogicalType::VARCHAR, StandardTypeName);
}

ScalarFunction StDimensionFun::GetFunction() {
  return OfStructure(LogicalType::INTEGER, Dimension);
}

ScalarFunction StNdimsFun::GetFunction() {
  return OfStructure(LogicalType::SMALLINT, AxisCount);
}

ScalarFunction StHaszFun::GetFunction() {
  return OfStructure(LogicalType::BOOLEAN, HasAxis<2>);
}

ScalarFunction StHasmFun::GetFunction() {
  return OfStructure(LogicalType::BOOLEAN, HasAxis<3>);
}

ScalarFunction StZmflagFun::GetFunction() {
  return OfStructure(LogicalType::SMALLINT, AxisFlags);
}

ScalarFunction StNpointsFun::GetFunction() {
  return OfStructure(LogicalType::INTEGER, PointCount);
}

ScalarFunction StNumpointsFun::GetFunction() {
  return OfStructure(LogicalType::INTEGER, LinePointCount);
}

ScalarFunction StNumgeometriesFun::GetFunction() {
  return OfStructure(LogicalType::INTEGER, MemberCount);
}

ScalarFunction StNringsFun::GetFunction() {
  return OfStructure(LogicalType::INTEGER, RingCount);
}

ScalarFunction StNuminteriorringsFun::GetFunction() {
  return OfStructure(LogicalType::INTEGER, HoleCount);
}

ScalarFunctionSet StIsemptyFun::GetFunctions() {
  return OfStructures(LogicalType::BOOLEAN, IsEmpty);
}

ScalarFunction StIscollectionFun::GetFunction() {
  return OfStructure(LogicalType::BOOLEAN, IsCollectionRow);
}

ScalarFunction StIsclosedFun::GetFunction() {
  return NeverFailing(OfGeometry(LogicalType::BOOLEAN, IsClosed));
}

ScalarFunction StIspolygoncwFun::GetFunction() {
  return OfGeometry(LogicalType::BOOLEAN, AreRingsOriented<false>);
}

ScalarFunction StIspolygonccwFun::GetFunction() {
  return OfGeometry(LogicalType::BOOLEAN, AreRingsOriented<true>);
}

ScalarFunction StXFun::GetFunction() { return OfAxis<0>(); }

ScalarFunction StYFun::GetFunction() { return OfAxis<1>(); }

ScalarFunction StZFun::GetFunction() { return OfAxis<2>(); }

ScalarFunction StMFun::GetFunction() { return OfAxis<3>(); }

ScalarFunction StStartpointFun::GetFunction() {
  return OfGeometry(LogicalType::GEOMETRY(), StartPoint);
}

ScalarFunction StEndpointFun::GetFunction() {
  return OfGeometry(LogicalType::GEOMETRY(), EndPoint);
}

ScalarFunction StPointnFun::GetFunction() { return NumberedOfGeometry(PointN); }

ScalarFunction StGeometrynFun::GetFunction() {
  return NumberedOfGeometry(GeometryN);
}

ScalarFunction StExteriorringFun::GetFunction() {
  return OfGeometry(LogicalType::GEOMETRY(), ExteriorRing);
}

ScalarFunction StInteriorringnFun::GetFunction() {
  return NumberedOfGeometry(InteriorRingN);
}

ScalarFunction StPointsFun::GetFunction() {
  return OfGeometry(LogicalType::GEOMETRY(), Points);
}

}  // namespace duckdb
