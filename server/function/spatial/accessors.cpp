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
#include <absl/strings/str_cat.h>

#include <array>
#include <optional>
#include <string_view>
#include <utility>

#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/measures.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/edit.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/statistics.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::GeometryTree;
using irs::geo::Member;
using irs::geo::ShapeWriter;
using irs::geo::Slice;
using irs::geo::Vertex;
using irs::geo::Vertices;
using enum GeometryType;

template<typename Result, typename Function>
void OfRow(DataChunk& args, Vector& result, Function&& function) {
  Evaluate<Result, GeometryRow>(ArgumentsOf(args), args.size(), result,
                                std::forward<Function>(function));
}

template<typename Result, typename Function>
void OfShape(DataChunk& args, Vector& result, Function&& function) {
  if (const auto only = irs::geo::GeometryRows{args.data[0]}.ShapeOfAll()) {
    irs::geo::ResultColumn<Result> out{result, VectorType::CONSTANT_VECTOR, 1};
    out.Set(0, function(*only));
    out.Finish(args.size());
    return;
  }
  OfRow<Result>(args, result, [&](const GeometryRow& row) -> Result {
    return function(row.Shape());
  });
}

void TypeName(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  OfShape<string_t>(args, result, [&](GeometryShape shape) {
    const auto name = NameOf(shape.type);
    return shape.vertex == VertexType::XYM
             ? heap.AddString(absl::StrCat(name, "M"))
             : string_t{name};
  });
}

void StandardTypeName(DataChunk& args, ExpressionState&, Vector& result) {
  OfShape<string_t>(args, result, [](GeometryShape shape) {
    return string_t{StandardNameOf(shape.type)};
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
  if (irs::geo::GeometryRows{args.data[0]}.ShapeOfAll()) {
    OfShape<int32_t>(args, result, [](GeometryShape shape) {
      return DimensionOf(shape.type);
    });
    return;
  }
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
  OfShape<int16_t>(args, result, [](GeometryShape shape) {
    return static_cast<int16_t>(GetDimensions(shape.vertex));
  });
}

template<size_t Axis>
void HasAxis(DataChunk& args, ExpressionState&, Vector& result) {
  OfShape<bool>(args, result, [](GeometryShape shape) {
    return irs::geo::HasAxis(shape.vertex, Axis);
  });
}

void AxisFlags(DataChunk& args, ExpressionState&, Vector& result) {
  OfShape<int16_t>(args, result, [](GeometryShape shape) {
    return static_cast<int16_t>((HasZ(shape.vertex) ? 2 : 0) +
                                (HasM(shape.vertex) ? 1 : 0));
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
  OfShape<bool>(args, result,
                [](GeometryShape shape) { return IsCollection(shape.type); });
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

bool WriteLine(const Vertices& vertices, VertexType axes, ShapeWriter& writer) {
  writer.Begin({LINESTRING, axes}, 1);
  writer.Part(vertices);
  writer.End();
  return true;
}

std::optional<Vertex> StartOf(const GeometryTree& tree) {
  const auto nodes = tree.Nodes();
  const auto first = absl::c_find_if(nodes, [](const GeometryTree::Node& node) {
    return node.Type() < MULTIPOLYGON || node.parts == 0;
  });
  const auto runs = tree.RunsOf(*first);
  if (runs.empty() || runs[0].size() == 0 ||
      (IsPointLike(first->Type()) && runs[0].IsEmpty(0))) {
    return std::nullopt;
  }
  return Vertex::Of(runs[0], 0, first->shape.vertex);
}

std::optional<Vertex> PointOf(const GeometryTree& tree, int64_t n) {
  const auto& root = tree.Root();
  if (root.Type() != LINESTRING) {
    return std::nullopt;
  }
  const auto& line = tree.RunsOf(root)[0];
  const auto count = static_cast<int64_t>(line.size());
  const auto at = n < 0 ? count + n : n - 1;
  return at >= 0 && at < count
           ? std::optional{Vertex::Of(line, static_cast<idx_t>(at),
                                      root.shape.vertex)}
           : std::nullopt;
}

void StartPoint(DataChunk& args, ExpressionState&, Vector& result) {
  GeometryTree tree;
  OfRow<Vertex>(args, result, [&](const GeometryRow& row) {
    tree.Read(row);
    return StartOf(tree);
  });
}

void EndPoint(DataChunk& args, ExpressionState&, Vector& result) {
  GeometryTree tree;
  OfRow<Vertex>(args, result, [&](const GeometryRow& row) {
    tree.Read(row);
    return PointOf(tree, -1);
  });
}

void PointN(DataChunk& args, ExpressionState&, Vector& result) {
  GeometryTree tree;
  Evaluate<Vertex, GeometryRow, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t n) {
      tree.Read(row);
      return PointOf(tree, n);
    });
}

void GeometryN(DataChunk& args, ExpressionState&, Vector& result) {
  WriteFromTrees<int32_t>(
    args, result, [](const GeometryTree& tree, ShapeWriter& writer, int32_t n) {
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
  WriteFromTrees<>(
    args, result, [](const GeometryTree& tree, ShapeWriter& writer) {
      const auto& root = tree.Root();
      if (root.Type() != POLYGON) {
        return false;
      }
      const auto rings = tree.RunsOf(root);
      return WriteLine(
        rings.empty() ? Vertices{{}, sizeof(double), 0} : rings[0],
        root.shape.vertex, writer);
    });
}

void InteriorRingN(DataChunk& args, ExpressionState&, Vector& result) {
  WriteFromTrees<int32_t>(
    args, result, [](const GeometryTree& tree, ShapeWriter& writer, int32_t n) {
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
  WriteFromTrees<>(
    args, result, [](const GeometryTree& tree, ShapeWriter& writer) {
      const auto for_each_point = [&](auto&& on_point) {
        for (const auto& node : tree.Nodes()) {
          const bool points = IsPointLike(node.Type());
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

ScalarFunction OfStructure(const LogicalType& result, scalar_function_t execute,
                           GeoParameter of = Geom()) {
  return MakeGeoFunction(kNoAxes, {std::move(of)}, result, execute,
                         {.never_fails = true});
}

ScalarFunctionSet OfStructures(const LogicalType& result,
                               scalar_function_t execute) {
  return Overloads({
    OfStructure(result, execute),
    OfStructure(result, execute, Geog("geom")),
  });
}

ScalarFunction Part(scalar_function_t execute) {
  return MakeGeoFunction(kAllAxes, {Geom()}, LogicalType::GEOMETRY(), execute);
}

ScalarFunction PartOfNumber(scalar_function_t execute) {
  return MakeGeoFunction(kAllAxes, {Geom(), Integer("n")},
                         LogicalType::GEOMETRY(), execute);
}

ScalarFunction OfRings(scalar_function_t execute) {
  return MakeGeoFunction(kPlaneAxes, {Geom()}, LogicalType::BOOLEAN, execute);
}

template<size_t Axis>
ScalarFunction OfAxis() {
  return MakeGeoFunction(GeometryAxes::Of(Axis), {Geom()}, LogicalType::DOUBLE,
                         Ordinate<Axis>,
                         {.statistics = OrdinateStatistics<Axis>});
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
  return MakeGeoFunction(kSpaceAxes, {Geom()}, LogicalType::BOOLEAN, IsClosed,
                         {.never_fails = true});
}

ScalarFunction StIspolygoncwFun::GetFunction() {
  return OfRings(AreRingsOriented<false>);
}

ScalarFunction StIspolygonccwFun::GetFunction() {
  return OfRings(AreRingsOriented<true>);
}

ScalarFunction StXFun::GetFunction() { return OfAxis<0>(); }

ScalarFunction StYFun::GetFunction() { return OfAxis<1>(); }

ScalarFunction StZFun::GetFunction() { return OfAxis<2>(); }

ScalarFunction StMFun::GetFunction() { return OfAxis<3>(); }

ScalarFunction StStartpointFun::GetFunction() { return Part(StartPoint); }

ScalarFunction StEndpointFun::GetFunction() { return Part(EndPoint); }

ScalarFunction StPointnFun::GetFunction() { return PartOfNumber(PointN); }

ScalarFunction StGeometrynFun::GetFunction() { return PartOfNumber(GeometryN); }

ScalarFunction StExteriorringFun::GetFunction() { return Part(ExteriorRing); }

ScalarFunction StInteriorringnFun::GetFunction() {
  return PartOfNumber(InteriorRingN);
}

ScalarFunction StPointsFun::GetFunction() { return Part(Points); }

}  // namespace duckdb
