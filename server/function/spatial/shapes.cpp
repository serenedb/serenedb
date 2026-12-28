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

#include <array>
#include <optional>
#include <vector>

#include "iresearch/utils/geo/box_shape.hpp"
#include "iresearch/utils/geo/centroid.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/hull.hpp"
#include "iresearch/utils/geo/normalize.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/point_inside.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

using irs::geo::Columns;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::GeometryTree;
using irs::geo::Member;
using irs::geo::Point;
using irs::geo::ShapeWriter;
using irs::geo::Vertices;
using enum GeometryType;

constexpr GeometryType MultiOf(GeometryType type) noexcept {
  return static_cast<GeometryType>(static_cast<uint8_t>(type) + 3);
}

string_t WriteCentroid(const GeometryRow& row,
                       const std::optional<Point>& point, ShapeWriter& writer) {
  if (point) {
    return writer.Point(*point);
  }
  writer.Empty({POINT, row.Shape().vertex});
  return writer.Finish();
}

void PlaneCentroid(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      return WriteCentroid(row, irs::geo::CentroidOnPlane(row), writer);
    });
}

void GlobeCentroid(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::GlobeShape shape;
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      shape.Read(row);
      return WriteCentroid(row, irs::geo::CentroidOnGlobe(shape), writer);
    });
}

void Normalize(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::Normalizer normalizer;
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row) { return normalizer.Normalize(row, writer); });
}

template<typename OnMember>
void ForEachLeaf(const GeometryTree& tree, const GeometryTree::Node& node,
                 OnMember&& on_member) {
  if (node.Type() == GEOMETRYCOLLECTION) {
    tree.ForEachChild(node, [&](const GeometryTree::Node& child) {
      ForEachLeaf(tree, child, on_member);
    });
  } else {
    tree.ForEachMember(node, on_member);
  }
}

void Homogenize(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  GeometryTree tree;
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      tree.Read(row);
      const auto& root = tree.Root();
      const auto vertex = root.shape.vertex;
      std::array<uint32_t, 4> counts{};
      ForEachLeaf(tree, root, [&](const Member& member) {
        ++counts[static_cast<size_t>(member.shape.type)];
      });
      const auto kinds = 4 - absl::c_count(counts, 0);
      if (kinds == 0) {
        writer.Empty(root.shape);
        return writer.Finish();
      }
      if (kinds > 1) {
        writer.Begin({GEOMETRYCOLLECTION, vertex},
                     static_cast<uint32_t>(kinds));
      }
      for (const auto type : {POINT, LINESTRING, POLYGON}) {
        const auto count = counts[static_cast<size_t>(type)];
        if (count > 1) {
          writer.Begin({MultiOf(type), vertex}, count);
        }
        if (count != 0) {
          ForEachLeaf(tree, root, [&](const Member& member) {
            if (member.shape.type == type) {
              Write(tree, member, writer);
            }
          });
        }
      }
      return writer.Finish();
    });
}

class BoundaryWriter {
 public:
  explicit BoundaryWriter(Vector& result)
    : _writer{StringVector::GetStringHeap(result)} {}

  string_t Write(const GeometryRow& row) {
    _tree.Read(row);
    const auto& root = _tree.Root();
    const auto vertex = root.shape.vertex;
    size_t ends = 0;
    size_t rings = 0;
    ForEachPart(root, [&](const GeometryTree::Node& part) {
      if (part.Type() == POLYGON) {
        rings += part.runs;
      } else {
        FindEnds(part);
        ends += _kept.size();
      }
    });
    if (ends == 0 && rings == 0) {
      _writer.Empty({EmptyBoundaryOf(root.Type()), vertex});
      return _writer.Finish();
    }
    if (ends != 0 && rings != 0) {
      _writer.Begin(root.shape, 2);
    }
    if (ends != 0) {
      _writer.Begin({MULTIPOINT, vertex}, static_cast<uint32_t>(ends));
      ForEachPart(root, [&](const GeometryTree::Node& part) {
        if (part.Type() != POLYGON) {
          FindEnds(part);
          for (const auto at : _kept) {
            _writer.Part(Slice(_ends.View(), at, 1));
          }
        }
      });
    }
    if (rings != 0) {
      _writer.Begin({rings == 1 ? LINESTRING : MULTILINESTRING, vertex},
                    static_cast<uint32_t>(rings));
      ForEachPart(root, [&](const GeometryTree::Node& part) {
        if (part.Type() == POLYGON) {
          for (const auto& ring : _tree.RunsOf(part)) {
            _writer.Part(ring);
          }
        }
      });
    }
    return _writer.Finish();
  }

 private:
  static constexpr GeometryType EmptyBoundaryOf(GeometryType type) noexcept {
    switch (type) {
      case POINT:
        return POINT;
      case MULTIPOINT:
      case LINESTRING:
      case MULTILINESTRING:
        return MULTIPOINT;
      case POLYGON:
        return MULTILINESTRING;
      default:
        return GEOMETRYCOLLECTION;
    }
  }

  template<typename OnPart>
  void ForEachPart(const GeometryTree::Node& node, OnPart&& on_part) const {
    if (node.Type() == GEOMETRYCOLLECTION || node.Type() == MULTIPOLYGON) {
      _tree.ForEachChild(node, [&](const GeometryTree::Node& child) {
        ForEachPart(child, on_part);
      });
    } else if (node.Type() != POINT && node.Type() != MULTIPOINT) {
      on_part(node);
    }
  }

  void FindEnds(const GeometryTree::Node& node) {
    _ends.Clear();
    _kept.clear();
    for (const auto& line : _tree.RunsOf(node)) {
      if (line.size() != 0) {
        _ends.Add(line, 0);
        _ends.Add(line, line.size() - 1);
      }
    }
    const auto view = _ends.View();
    std::vector<uint32_t> order(view.size());
    for (uint32_t at = 0; at != order.size(); ++at) {
      order[at] = at;
    }
    const auto end_at = [&](uint32_t at) {
      const auto end = Columns::At(view, at);
      return std::array{end[0], end[1], end[2]};
    };
    absl::c_stable_sort(order, [&](uint32_t left, uint32_t right) {
      return end_at(left) < end_at(right);
    });
    for (size_t at = 0; at != order.size();) {
      auto next = at + 1;
      while (next != order.size() && end_at(order[next]) == end_at(order[at])) {
        ++next;
      }
      if ((next - at) % 2 != 0) {
        _kept.push_back(order[next - 1]);
      }
      at = next;
    }
    absl::c_sort(_kept);
  }

  GeometryTree _tree;
  ShapeWriter _writer;
  Columns _ends;
  std::vector<uint32_t> _kept;
};

void Boundary(DataChunk& args, ExpressionState&, Vector& result) {
  BoundaryWriter writer{result};
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row) { return writer.Write(row); });
}

void Hull(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::ConvexHull hull;
  irs::geo::PlaneShapeZ shape;
  irs::geo::PlaneResult area;
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      shape.Read(row);
      if (shape.IsEmpty()) {
        row.Read(writer);
        return writer.Finish();
      }
      const auto vertices = hull.Compute(shape);
      area.Clear(shape.HasZ());
      auto& into = vertices.size() == 1
                     ? area.Points()
                     : (vertices.size() == 2 ? area.Lines() : area.Rings());
      for (const auto& vertex : vertices) {
        into.Add(vertex.at, vertex.z);
      }
      if (vertices.size() > 1) {
        into.Close({});
      }
      if (vertices.size() > 2) {
        area.ClosePolygon(1);
      }
      area.Write(writer, irs::geo::PartOrder::AreasLinesPoints);
      return writer.Finish();
    });
}

void PointOnSurface(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::PlaneShapeZ shape;
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      shape.Read(row);
      const auto place = irs::geo::PointInside(shape);
      if (!place) {
        writer.Empty({POINT, VertexType::XY});
        return writer.Finish();
      }
      const auto& [at, vertex] = *place;
      if (!vertex || !shape.HasZ()) {
        return writer.Point(at);
      }
      writer.Begin({POINT, VertexType::XYZ}, 1);
      writer.Part(irs::geo::VerticesOf(
        irs::geo::Vertex{.at = {at.x, at.y, shape.ZAt(*vertex), 0}}));
      writer.End();
      return writer.Finish();
    });
}

void OrderingEquals(DataChunk& args, ExpressionState&, Vector& result) {
  StringHeap heap;
  ShapeWriter left_writer{heap};
  ShapeWriter right_writer{heap};
  Evaluate<bool, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      const auto shape = left.Shape();
      const auto other = right.Shape();
      if (shape.type != other.type || shape.vertex != other.vertex) {
        return false;
      }
      left_writer.Clear();
      right_writer.Clear();
      left.Read(left_writer);
      right.Read(right_writer);
      return left_writer.View() == right_writer.View();
    });
}

ScalarFunction OfGeometry(scalar_function_t execute) {
  return MakeGeoFunction(
    std::array<GeoParameter, 1>{{{"geom", LogicalType::GEOMETRY()}}},
    LogicalType::GEOMETRY(), execute, GeoTypes::PropagateCRS);
}

}  // namespace

ScalarFunctionSet StCentroidFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(OfGeometry(PlaneCentroid));
  set.AddFunction(MakeGeoFunction(
    std::array<GeoParameter, 2>{
      {{"geog", LogicalType::GEOGRAPHY()}, UseSpheroid()}},
    LogicalType::GEOGRAPHY(), GlobeCentroid, GeoTypes::PropagateCRS));
  return set;
}

ScalarFunction StNormalizeFun::GetFunction() { return OfGeometry(Normalize); }

ScalarFunction StConvexhullFun::GetFunction() { return OfGeometry(Hull); }

ScalarFunction StPointonsurfaceFun::GetFunction() {
  return OfGeometry(PointOnSurface);
}

ScalarFunction StCollectionhomogenizeFun::GetFunction() {
  return OfGeometry(Homogenize);
}

ScalarFunction StBoundaryFun::GetFunction() { return OfGeometry(Boundary); }

ScalarFunction StOrderingequalsFun::GetFunction() {
  return MakeGeoFunction(
    std::array<GeoParameter, 2>{
      {{"geom1", LogicalType::GEOMETRY()}, {"geom2", LogicalType::GEOMETRY()}}},
    LogicalType::BOOLEAN, OrderingEquals, GeoTypes::PropagateCRS);
}

}  // namespace duckdb
