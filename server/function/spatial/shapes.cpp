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
#include <compare>
#include <cstring>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/geo/box_shape.hpp"
#include "iresearch/utils/geo/centroid.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/hull.hpp"
#include "iresearch/utils/geo/normalize.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/point_inside.hpp"
#include "iresearch/utils/geo/row_writer.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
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
using irs::geo::kAxes;
using irs::geo::Point;
using irs::geo::RowWriter;
using irs::geo::ShapeWriter;
using irs::geo::Vertex;
using irs::geo::Vertices;
using enum GeometryType;

Vertex CentroidOr(const GeometryRow& row, const std::optional<Point>& point) {
  return point ? Vertex::Of(*point) : Vertex{.axes = row.Shape().vertex};
}

void PlaneCentroid(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<Vertex, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [](const GeometryRow& row) {
      return CentroidOr(row, irs::geo::CentroidOnPlane(row));
    });
}

void GlobeCentroid(DataChunk& args, ExpressionState&, Vector& result) {
  irs::geo::GlobeShape shape;
  Evaluate<Vertex, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      shape.Read(row);
      return CentroidOr(row, irs::geo::CentroidOnGlobe(shape));
    });
}

void Normalize(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::Normalizer normalizer;
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row) { return normalizer.Normalize(row, writer); });
}

void Homogenize(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  GeometryTree tree;
  Evaluate<string_t, GeometryRow>(ArgumentsOf(args), args.size(), result,
                                  [&](const GeometryRow& row) {
                                    tree.Read(row);
                                    WriteByType(tree, writer);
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
    _ends.Clear();
    size_t rings = 0;
    ForEachPart(root, [&](const GeometryTree::Node& part) {
      if (part.Type() == POLYGON) {
        rings += part.runs;
      } else {
        AddEnds(part);
      }
    });
    const auto ends = _ends.size();
    if (ends == 0 && rings == 0) {
      _writer.Empty({EmptyBoundaryOf(root.Type()), vertex});
      return _writer.Finish();
    }
    if (ends != 0 && rings != 0) {
      _writer.Begin(root.shape, 2);
    }
    if (ends != 0) {
      _writer.Begin({MULTIPOINT, vertex}, static_cast<uint32_t>(ends));
      _writer.Part(_ends.View());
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
  struct End {
    const Vertices* line;
    idx_t at;
    std::array<double, 3> place;
    uint32_t order;
  };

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

  static std::weak_ordering Compare(const End& left, const End& right) {
    return std::lexicographical_compare_three_way(
      left.place.begin(), left.place.end(), right.place.begin(),
      right.place.end(),
      [](double own, double other) { return std::weak_order(own, other); });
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

  void AddEnds(const GeometryTree::Node& node) {
    _found.clear();
    const auto add = [&](const Vertices& line, idx_t at) {
      const auto values = Columns::At(line, at);
      _found.push_back({.line = &line,
                        .at = at,
                        .place = {values[0], values[1], values[2]},
                        .order = static_cast<uint32_t>(_found.size())});
    };
    for (const auto& line : _tree.RunsOf(node)) {
      if (line.size() != 0) {
        add(line, 0);
        add(line, line.size() - 1);
      }
    }
    irs::ordering::UnstableSort(
      std::span{_found}, [](const End& left, const End& right) {
        const auto order = Compare(left, right);
        return order != 0 ? order < 0 : left.order < right.order;
      });
    size_t kept = 0;
    for (size_t at = 0; at != _found.size();) {
      auto next = at + 1;
      while (next != _found.size() && Compare(_found[next], _found[at]) == 0) {
        ++next;
      }
      if ((next - at) % 2 != 0) {
        _found[kept++] = _found[next - 1];
      }
      at = next;
    }
    _found.resize(kept);
    irs::ordering::UnstableSort(std::span{_found},
                                [](const End& left, const End& right) {
                                  return left.order < right.order;
                                });
    for (const auto& end : _found) {
      _ends.Add(*end.line, end.at);
    }
  }

  GeometryTree _tree;
  ShapeWriter _writer;
  Columns _ends;
  std::vector<End> _found;
};

void Boundary(DataChunk& args, ExpressionState&, Vector& result) {
  BoundaryWriter writer{result};
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row) { return writer.Write(row); });
}

void Hull(DataChunk& args, ExpressionState&, Vector& result) {
  RowWriter writer{ArgumentsOf(args), result};
  irs::geo::ConvexHull hull;
  irs::geo::PlaneShape shape{irs::geo::Heights::Keep};
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      shape.Read(row);
      if (shape.IsEmpty()) {
        return writer.Same(row);
      }
      shape.CheckCoordinates("ST_ConvexHull");
      return irs::geo::WriteHull(hull.Compute(shape), shape.HasZ(), writer);
    });
}

void PointOnSurface(DataChunk& args, ExpressionState&, Vector& result) {
  irs::geo::PlaneShape shape{irs::geo::Heights::Keep};
  Evaluate<Vertex, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      shape.Read(row);
      const auto place = irs::geo::PointInside(shape);
      if (!place) {
        return Vertex{};
      }
      const auto& [at, vertex] = *place;
      if (!vertex || !shape.HasZ()) {
        return Vertex::Of(at);
      }
      return Vertex{.at = {at.x, at.y, shape.ZAt(*vertex)},
                    .axes = VertexType::XYZ,
                    .empty = false};
    });
}

class Parts {
 public:
  void Read(const GeometryRow& row) {
    _begun.clear();
    _runs.clear();
    row.Read(*this);
  }

  void Begin(GeometryShape shape, uint32_t parts) {
    _begun.push_back({shape, parts});
  }
  void Part(const Vertices& vertices) { _runs.push_back(vertices); }
  void End() noexcept {}

  bool operator==(const Parts& other) const {
    return _begun == other._begun && absl::c_equal(_runs, other._runs, AreSame);
  }

 private:
  struct Begun {
    bool operator==(const Begun&) const = default;

    GeometryShape shape;
    uint32_t parts;
  };

  static bool AreSame(const Vertices& own, const Vertices& other) {
    if (own.size() != other.size()) {
      return false;
    }
    for (size_t axis = 0; axis != kAxes; ++axis) {
      for (idx_t at = 0; own.Has(axis) && at != own.size(); ++at) {
        if (std::memcmp(own.DataAt(axis, at), other.DataAt(axis, at),
                        sizeof(double)) != 0) {
          return false;
        }
      }
    }
    return true;
  }

  std::vector<Begun> _begun;
  std::vector<Vertices> _runs;
};

void OrderingEquals(DataChunk& args, ExpressionState&, Vector& result) {
  Parts left_parts;
  Parts right_parts;
  Evaluate<bool, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      const auto blob = left.Blob();
      if (const auto other = right.Blob(); blob && other) {
        return *blob == *other;
      }
      if (left.Shape() != right.Shape()) {
        return false;
      }
      left_parts.Read(left);
      right_parts.Read(right);
      return left_parts == right_parts;
    });
}

constexpr irs::geo::PairRule kSame{.boxes = irs::geo::BoxRule::Same};

}  // namespace

ScalarFunctionSet StCentroidFun::GetFunctions() {
  return Overloads({
    MakeGeoFunction(kPlaneAxes, {Geom()}, LogicalType::GEOMETRY(),
                    PlaneCentroid),
    MakeGeoFunction(kPlaneAxes, {Geog(), UseSpheroid()},
                    LogicalType::GEOGRAPHY(), GlobeCentroid),
  });
}

ScalarFunction StNormalizeFun::GetFunction() {
  return MakeGeoFunction(kAllAxes, {Geom()}, LogicalType::GEOMETRY(),
                         Normalize);
}

ScalarFunction StConvexhullFun::GetFunction() {
  return MakeGeoFunction(kAllAxes, {Geom()}, LogicalType::GEOMETRY(), Hull);
}

ScalarFunction StPointonsurfaceFun::GetFunction() {
  return MakeGeoFunction(kSpaceAxes, {Geom()}, LogicalType::GEOMETRY(),
                         PointOnSurface);
}

ScalarFunction StCollectionhomogenizeFun::GetFunction() {
  return MakeGeoFunction(kAllAxes, {Geom()}, LogicalType::GEOMETRY(),
                         Homogenize);
}

ScalarFunction StBoundaryFun::GetFunction() {
  return MakeGeoFunction(kAllAxes, {Geom()}, LogicalType::GEOMETRY(), Boundary);
}

ScalarFunction StOrderingequalsFun::GetFunction() {
  return MakeGeoFunction(kAllAxes, {Geom("geom1"), Geom("geom2")},
                         LogicalType::BOOLEAN, OrderingEquals,
                         {.pairs = &kSame, .never_fails = true});
}

}  // namespace duckdb
