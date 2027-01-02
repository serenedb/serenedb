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

#include "iresearch/utils/geo/linework.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_split.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/box_clipper.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/element_sink.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/line_merger.hpp"
#include "iresearch/utils/geo/make_valid.hpp"
#include "iresearch/utils/geo/overlay.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/polygonizer.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/list_aggregate.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/types/geometric.hpp"

namespace duckdb {
namespace {

using irs::geo::Box;
using irs::geo::BoxClipper;
using irs::geo::Columns;
using irs::geo::ElementSink;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::GeometryRows;
using irs::geo::Grouping;
using irs::geo::Heights;
using irs::geo::LineMerger;
using irs::geo::LineSet;
using irs::geo::Linework;
using irs::geo::MakeValid;
using irs::geo::Overlay;
using irs::geo::PartOrder;
using irs::geo::PlaneResult;
using irs::geo::PlaneShape;
using irs::geo::Point;
using irs::geo::Polygonizer;
using irs::geo::RepairMethod;
using irs::geo::ShapeLayers;
using irs::geo::ShapeWriter;
using irs::geo::Subdivider;
using irs::geo::Vertices;
using enum GeometryType;

string_t WriteLines(const PlaneResult& result, ShapeWriter& writer) {
  result.WriteLines(writer, Grouping::Many);
  return writer.Finish();
}

void Node(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Linework linework;
  PlaneShape shape{Heights::Keep};
  PlaneResult nodes;
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      shape.Read(row);
      if (shape.IsEmpty()) {
        row.Read(writer);
        return writer.Finish();
      }
      if (shape.HasPoints() || shape.HasAreas()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ST_Node takes only lines"));
      }
      shape.CheckCoordinates("ST_Node");
      nodes.Clear(shape.HasZ());
      linework.Node(shape, nodes.Lines());
      if (nodes.IsEmpty()) {
        writer.Empty({LINESTRING, nodes.Axes()});
        return writer.Finish();
      }
      return WriteLines(nodes, writer);
    });
}

void MergeLines(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  LineMerger merger;
  PlaneShape shape{Heights::Keep};
  LineSet lines;
  PlaneResult merged;
  Evaluate<string_t, GeometryRow, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, bool directed) {
      shape.Read(row);
      if (shape.IsEmpty()) {
        row.Read(writer);
        return writer.Finish();
      }
      shape.CheckCoordinates("ST_LineMerge");
      lines.Clear(shape.HasZ());
      irs::geo::AddLinesOf(shape, 0, lines);
      merged.Clear(shape.HasZ());
      merger.Merge(lines, directed, merged.Lines());
      if (merged.IsEmpty()) {
        writer.Empty({GEOMETRYCOLLECTION, merged.Axes()});
        return writer.Finish();
      }
      return WriteLines(merged, writer);
    });
}

void PolygonizeLists(const Vector& lists, idx_t count, Vector& result,
                     const FunctionData*) {
  const GeometryRows rows{ListVector::GetChild(lists)};
  const auto entries = lists.Values<list_entry_t>();
  irs::geo::ResultColumn<string_t> out{result};
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Polygonizer polygonizer;
  PlaneShape shape{Heights::Keep};
  LineSet lines;
  PlaneResult faces;
  for (idx_t row = 0; row != count; ++row) {
    const auto entry = entries[row];
    shape.Clear();
    bool found = false;
    if (entry.IsValid()) {
      const auto [offset, length] = entry.GetValue();
      for (auto at = offset; at != offset + length; ++at) {
        if (rows.IsValid(at)) {
          GeometryRow{rows, at}.Read(shape);
          found = true;
        }
      }
    }
    if (!found) {
      out.SetNull(row);
      continue;
    }
    shape.CheckCoordinates("ST_Polygonize");
    lines.Clear(shape.HasZ());
    irs::geo::AddLinesOf(shape, 0, lines);
    polygonizer.Read(lines);
    faces.Clear(shape.HasZ());
    polygonizer.AddFaces(faces);
    writer.Begin({GEOMETRYCOLLECTION, faces.Axes()}, faces.Count());
    faces.WritePolygons(writer, Grouping::None);
    writer.End();
    out.Set(row, writer.Finish());
  }
}

void BuildArea(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Polygonizer polygonizer;
  PlaneShape shape{Heights::Keep};
  LineSet lines;
  PlaneResult area;
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row) -> std::optional<string_t> {
      shape.Read(row);
      area.Clear(shape.HasZ());
      if (shape.IsEmpty()) {
        writer.Empty({POLYGON, area.Axes()});
        return writer.Finish();
      }
      shape.CheckCoordinates("ST_BuildArea");
      lines.Clear(shape.HasZ());
      irs::geo::AddLinesOf(shape, 0, lines);
      polygonizer.Read(lines);
      polygonizer.AddArea(area);
      if (area.IsEmpty()) {
        return std::nullopt;
      }
      area.WritePolygons(writer, Grouping::Many);
      return writer.Finish();
    });
}

struct Repair {
  explicit Repair(std::string_view options) {
    for (const auto option :
         absl::StrSplit(options, absl::ByAnyChar(" \t\n"), absl::SkipEmpty())) {
      const auto at = option.find('=');
      if (at == std::string_view::npos) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("ST_MakeValid takes options as name=value, not \"", option,
                  "\""));
      }
      const auto name = option.substr(0, at);
      const auto value = option.substr(at + 1);
      if (absl::EqualsIgnoreCase(name, "method")) {
        method = MethodOf(value);
      } else if (absl::EqualsIgnoreCase(name, "keepcollapsed")) {
        keeps_collapsed = IsTrue(value);
      } else {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ST_MakeValid has no option \"", name, "\""),
                        ERR_HINT("Its options are method and keepcollapsed."));
      }
    }
  }

  static RepairMethod MethodOf(std::string_view value) {
    if (absl::EqualsIgnoreCase(value, "linework")) {
      return RepairMethod::Linework;
    }
    if (absl::EqualsIgnoreCase(value, "structure")) {
      return RepairMethod::Structure;
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ST_MakeValid has no method \"", value, "\""),
                    ERR_HINT("Its methods are linework and structure."));
  }

  static bool IsTrue(std::string_view value) {
    const bool is_true = absl::EqualsIgnoreCase(value, "true");
    if (!is_true && !absl::EqualsIgnoreCase(value, "false")) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("keepcollapsed is true or false, not \"", value, "\""));
    }
    return is_true;
  }

  RepairMethod method = RepairMethod::Linework;
  bool keeps_collapsed = false;
};

void RepairShapes(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  MakeValid make_valid{writer};
  Evaluate<string_t, GeometryRow, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const string_t& options) {
      const Repair repair{options.AsView()};
      return make_valid.Compute(row, repair.method, repair.keeps_collapsed);
    });
}

void SharedPaths(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Linework linework;
  PlaneShape left{Heights::Keep};
  PlaneShape right{Heights::Keep};
  std::array<PlaneResult, 2> shared;
  Evaluate<string_t, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left_row, const GeometryRow& right_row) {
      left.Read(left_row);
      right.Read(right_row);
      if (left.HasPoints() || left.HasAreas() || right.HasPoints() ||
          right.HasAreas()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ST_SharedPaths takes only lines"));
      }
      left.CheckCoordinates("ST_SharedPaths");
      right.CheckCoordinates("ST_SharedPaths");
      for (auto& paths : shared) {
        paths.Clear(left.HasZ() || right.HasZ());
      }
      linework.Share(left, right, shared[0].Lines(), shared[1].Lines());
      writer.Begin({GEOMETRYCOLLECTION, shared[0].Axes()}, 2);
      for (const auto& paths : shared) {
        if (paths.IsEmpty()) {
          writer.Begin({MULTILINESTRING, paths.Axes()}, 0);
          writer.End();
        } else {
          paths.WriteLines(writer, Grouping::Always);
        }
      }
      writer.End();
      return writer.Finish();
    });
}

class PointSplitter {
 public:
  explicit PointSplitter(ShapeWriter& writer) noexcept : _writer{writer} {}

  string_t Split(const GeometryRow& row, const PlaneShape& points) {
    _points.clear();
    for (uint32_t at = 0; at != points.VertexCount(); ++at) {
      if (const auto point = points.At(at); point == point) {
        _points.push_back(point);
      }
    }
    irs::containers::SortUnique(_points);
    _vertices.Clear();
    _ends.clear();
    row.Read(*this);
    const auto axes = row.Shape().vertex;
    const auto vertices = _vertices.View();
    _writer.Begin({GEOMETRYCOLLECTION, axes},
                  static_cast<uint32_t>(_ends.size()));
    idx_t first = 0;
    for (const auto end : _ends) {
      _writer.Begin({LINESTRING, axes}, 1);
      _writer.Part(Slice(vertices, first, end - first));
      _writer.End();
      first = end;
    }
    _writer.End();
    return _writer.Finish();
  }

  void Begin(GeometryShape shape, uint32_t) noexcept {
    _is_line = shape.type == LINESTRING || shape.type == MULTILINESTRING;
  }
  void End() noexcept {}

  void Part(const Vertices& line) {
    if (!_is_line) {
      return;
    }
    const auto at = [&](idx_t vertex) {
      return Point{line.X(vertex), line.Y(vertex)};
    };
    auto distinct = line.size();
    while (distinct > 1 && at(distinct - 1) == at(distinct - 2)) {
      --distinct;
    }
    std::optional<Point> start;
    for (idx_t vertex = 0; vertex != line.size(); ++vertex) {
      const auto to = at(vertex);
      bool cuts_vertex = false;
      if (vertex != 0) {
        const auto from = at(vertex - 1);
        FindStops(from, to);
        for (const auto& stop : _stops) {
          if (stop.at == to) {
            cuts_vertex = vertex + 1 < distinct;
            continue;
          }
          Cut(Between(line, vertex, stop));
          start = stop.at;
        }
      }
      if (start == to) {
        continue;
      }
      start.reset();
      _vertices.Add(line, vertex);
      if (cuts_vertex) {
        _ends.push_back(_vertices.size());
        _vertices.Add(line, vertex);
        start = to;
      }
    }
    _ends.push_back(_vertices.size());
  }

 private:
  struct Stop {
    Point at;
    double part;
  };

  void FindStops(const Point& from, const Point& to) {
    _stops.clear();
    const auto [low, high] = std::minmax(from.x, to.x);
    for (auto point = absl::c_lower_bound(
           _points, low,
           [](const Point& left, double right) { return left.x < right; });
         point != _points.end() && point->x <= high; ++point) {
      if (*point == from) {
        continue;
      }
      const auto part = irs::geo::EdgeFoot{*point, from, to}.Part();
      const Point nearest{from.x + part * (to.x - from.x),
                          from.y + part * (to.y - from.y)};
      if (*point == nearest || *point == to) {
        _stops.push_back({.at = *point, .part = part});
      }
    }
    absl::c_sort(_stops, [](const Stop& left, const Stop& right) {
      return left.part < right.part;
    });
  }

  static Columns::Values Between(const Vertices& line, idx_t to,
                                 const Stop& stop) noexcept {
    auto vertex = Columns::At(line, to - 1);
    const auto end = Columns::At(line, to);
    for (const auto axis : {2, 3}) {
      vertex[axis] = std::lerp(vertex[axis], end[axis], stop.part);
    }
    vertex[0] = stop.at.x;
    vertex[1] = stop.at.y;
    return vertex;
  }

  void Cut(const Columns::Values& vertex) {
    _vertices.Add(vertex);
    _ends.push_back(_vertices.size());
    _vertices.Add(vertex);
  }

  ShapeWriter& _writer;
  std::vector<Point> _points;
  std::vector<Stop> _stops;
  Columns _vertices;
  std::vector<idx_t> _ends;
  bool _is_line = false;
};

void SplitShapes(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Linework linework;
  Overlay overlay{"ST_Split"};
  PointSplitter at_points{writer};
  ShapeLayers shapes;
  ShapeLayers blade;
  PlaneResult parts;
  Evaluate<string_t, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const GeometryRow& blade_row) {
      const auto refuse = [](std::string_view what) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ST_Split cannot split ", what));
      };
      shapes.Clear();
      row.Read(shapes);
      blade.Clear();
      blade_row.Read(blade);
      const auto type = row.Shape().type;
      if (!shapes.Points().IsEmpty() || type == POINT || type == MULTIPOINT) {
        refuse("points");
      }
      if (blade.IsCollection()) {
        refuse("by a collection");
      }
      const auto& edge = blade.Highest();
      shapes.CheckCoordinates("ST_Split");
      edge.CheckCoordinates("ST_Split");
      if (!shapes.Areas().IsEmpty() && edge.HasPoints()) {
        refuse("a polygon by points");
      }
      if (shapes.Areas().IsEmpty() && (edge.HasPoints() || edge.IsEmpty())) {
        return at_points.Split(row, edge);
      }
      parts.Clear(shapes.HasZ());
      if (!shapes.Areas().IsEmpty()) {
        overlay.SplitAreas(shapes.Areas(), edge, parts);
      }
      if (!shapes.Lines().IsEmpty() &&
          !linework.Split(shapes.Lines(), edge, parts.Lines())) {
        refuse("a line by a blade that runs along it");
      }
      writer.Begin({GEOMETRYCOLLECTION, parts.Axes()}, parts.Count());
      parts.WriteLines(writer, Grouping::None);
      parts.WritePolygons(writer, Grouping::None);
      writer.End();
      return writer.Finish();
    });
}

class SnapSink {
 public:
  SnapSink(ShapeWriter& writer, std::span<const Columns::Values> targets,
           bool targets_have_z, double tolerance)
    : _writer{writer},
      _targets{targets},
      _tolerance{tolerance},
      _targets_have_z{targets_have_z} {}

  void Begin(GeometryShape shape, uint32_t parts) {
    _shape = shape;
    _writer.Begin(shape, parts);
  }

  void End() { _writer.End(); }

  void Part(const Vertices& vertices) {
    if (_targets.empty() || vertices.size() == 0 || vertices.IsEmpty(0)) {
      _writer.Part(vertices);
      return;
    }
    _line.clear();
    _bounds = irs::geo::Box::Nothing();
    for (idx_t at = 0; at != vertices.size(); ++at) {
      _line.push_back(Columns::At(vertices, at));
      _bounds.Add(At(_line.back()));
    }
    if (_shape.type == POINT || _shape.type == MULTIPOINT) {
      for (auto& vertex : _line) {
        MovePoint(vertex);
      }
    } else {
      MoveVertices();
      AddVertices();
    }
    _moved.Clear();
    for (const auto& vertex : _line) {
      _moved.Add(vertex);
    }
    _writer.Part(_moved.View());
  }

 private:
  static bool AreEqual(const Columns::Values& left,
                       const Columns::Values& right) noexcept {
    return left[0] == right[0] && left[1] == right[1];
  }

  static Point At(const Columns::Values& vertex) noexcept {
    return {vertex[0], vertex[1]};
  }

  void Move(Columns::Values& vertex, const Columns::Values& target) noexcept {
    vertex[0] = target[0];
    vertex[1] = target[1];
    _bounds.Add(At(target));
    if (_targets_have_z) {
      vertex[2] = target[2];
    }
  }

  void MovePoint(Columns::Values& vertex) {
    for (const auto& target : _targets) {
      if (irs::geo::SquaredGap(At(target), At(vertex)) < SquaredTolerance()) {
        Move(vertex, target);
      }
    }
  }

  void MoveVertices() {
    const bool is_closed =
      _line.size() > 1 && AreEqual(_line.front(), _line.back());
    const auto end = is_closed ? _line.size() - 1 : _line.size();
    for (const auto& target : _targets) {
      if (!Reaches(target)) {
        continue;
      }
      std::optional<size_t> nearest;
      auto least = SquaredTolerance();
      for (size_t at = 0; at != end; ++at) {
        const auto gap = irs::geo::SquaredGap(At(target), At(_line[at]));
        if (gap == 0) {
          nearest.reset();
          break;
        }
        if (gap < least) {
          least = gap;
          nearest = at;
        }
      }
      if (nearest) {
        Move(_line[*nearest], target);
        if (*nearest == 0 && is_closed) {
          Move(_line.back(), target);
        }
      }
    }
  }

  void AddVertices() {
    for (const auto& target : _targets) {
      if (!Reaches(target)) {
        continue;
      }
      std::optional<size_t> nearest;
      auto least = _tolerance;
      for (size_t at = 0; at + 1 < _line.size(); ++at) {
        if (AreEqual(_line[at], target) || AreEqual(_line[at + 1], target)) {
          nearest.reset();
          break;
        }
        const auto gap =
          irs::geo::EdgeFoot{At(target), At(_line[at]), At(_line[at + 1])}
            .Gap();
        if (gap < least) {
          least = gap;
          nearest = at;
        }
      }
      if (nearest) {
        Insert(target, *nearest);
      }
    }
  }

  void Insert(const Columns::Values& target, size_t edge) {
    const auto place = At(target);
    const auto part =
      irs::geo::EdgeFoot{place, At(_line[edge]), At(_line[edge + 1])}.Part();
    auto added = _line[edge];
    for (const auto axis : {2, 3}) {
      added[axis] = std::lerp(added[axis], _line[edge + 1][axis], part);
    }
    Move(added, target);
    if (part > 0 && part < 1) {
      _line.insert(_line.begin() + edge + 1, added);
      return;
    }
    const auto last = _line.size() - 1;
    const auto vertex = part > 0 ? edge + 1 : edge;
    const bool is_end = vertex == 0 || vertex == last;
    if (is_end && !AreEqual(_line.front(), _line.back())) {
      _line.insert(vertex == 0 ? _line.begin() : _line.end(), added);
      return;
    }
    const auto at = At(_line[vertex]);
    const auto before = At(_line[is_end ? last - 1 : vertex - 1]);
    const auto after = At(_line[is_end ? 1 : vertex + 1]);
    const bool comes_after = irs::geo::EdgeFoot{at, before, place}.Gap() <=
                             irs::geo::EdgeFoot{at, place, after}.Gap();
    if (!is_end) {
      _line.insert(_line.begin() + vertex + comes_after, added);
    } else if (comes_after) {
      _line.front() = added;
      _line.push_back(added);
    } else {
      _line.back() = added;
      _line.insert(_line.begin(), added);
    }
  }

  bool Reaches(const Columns::Values& target) const noexcept {
    return target[0] >= _bounds.low.x - _tolerance &&
           target[0] <= _bounds.high.x + _tolerance &&
           target[1] >= _bounds.low.y - _tolerance &&
           target[1] <= _bounds.high.y + _tolerance;
  }

  double SquaredTolerance() const noexcept {
    return _tolerance > 0 ? _tolerance * _tolerance : 0;
  }

  ShapeWriter& _writer;
  std::span<const Columns::Values> _targets;
  double _tolerance;
  bool _targets_have_z;
  GeometryShape _shape;
  std::vector<Columns::Values> _line;
  irs::geo::Box _bounds = irs::geo::Box::Nothing();
  Columns _moved;
};

class DistinctVertices {
 public:
  void Clear() {
    _vertices.clear();
    _known.clear();
  }

  std::span<const Columns::Values> All() const noexcept { return _vertices; }
  bool HaveZ() const noexcept { return _have_z; }

  void Begin(GeometryShape shape, uint32_t) noexcept {
    _have_z = HasZ(shape.vertex);
  }
  void End() noexcept {}
  void Part(const Vertices& vertices) {
    for (idx_t at = 0; at != vertices.size(); ++at) {
      const auto vertex = Columns::At(vertices, at);
      if (!vertices.IsEmpty(at) &&
          _known.insert(std::pair{vertex[0], vertex[1]}).second) {
        _vertices.push_back(vertex);
      }
    }
  }

 private:
  std::vector<Columns::Values> _vertices;
  irs::containers::FlatHashSet<std::pair<double, double>> _known;
  bool _have_z = false;
};

void Snap(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  DistinctVertices targets;
  Evaluate<string_t, GeometryRow, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const GeometryRow& other, double tolerance) {
      targets.Clear();
      other.Read(targets);
      row.Read(SnapSink{writer, targets.All(), targets.HaveZ(), tolerance});
      return writer.Finish();
    });
}

void ClipByBox(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  BoxClipper clipper;
  ShapeLayers shapes;
  PlaneResult clipped;
  Evaluate<string_t, GeometryRow, irs::geo::Box2d>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const irs::geo::Box2d& box) {
      shapes.Clear();
      row.Read(shapes);
      if (shapes.IsEmpty()) {
        row.Read(writer);
        return writer.Finish();
      }
      shapes.CheckCoordinates("ST_ClipByBox2D");
      const Box window{{box.low[0], box.low[1]}, {box.high[0], box.high[1]}};
      if (absl::c_all_of(shapes.All(), [&](const PlaneShape& layer) {
            return layer.IsEmpty() || window.Covers(layer.Bounds());
          })) {
        row.Read(writer);
        return writer.Finish();
      }
      clipper.Clip(shapes, window, -1, clipped);
      if (clipped.IsEmpty()) {
        writer.Empty({row.Shape().type, clipped.Axes()});
        return writer.Finish();
      }
      clipped.Write(writer, PartOrder::AreasLinesPoints);
      return writer.Finish();
    });
}

void Subdivide(DataChunk& args, ExpressionState&, Vector& result) {
  const auto count = args.size();
  const GeometryRows rows{args.data[0]};
  const auto most_vertices = args.data[1].Values<int32_t>();
  const auto grid_sizes = args.data[2].Values<double>();
  auto& child = ListVector::GetChildMutable(result);
  ShapeWriter writer{StringVector::GetStringHeap(child)};
  Subdivider subdivider;
  ShapeLayers shapes;
  std::vector<string_t> parts;
  auto* entries = FlatVector::GetDataMutable<list_entry_t>(result);
  auto& nulls = FlatVector::ValidityMutable(result);
  PlaneResult part;
  for (idx_t row = 0; row != count; ++row) {
    const auto first = parts.size();
    const auto most = most_vertices[row];
    const auto grid_size = grid_sizes[row];
    if (!rows.IsValid(row) || !most.IsValid() || !grid_size.IsValid()) {
      nulls.SetInvalid(row);
      entries[row] = {first, 0};
      continue;
    }
    constexpr int32_t kFewest = 5;
    if (most.GetValue() < kFewest) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_Subdivide makes parts of at least ", kFewest, " vertices"));
    }
    shapes.Clear();
    GeometryRow{rows, row}.Read(shapes);
    shapes.CheckCoordinates("ST_Subdivide");
    subdivider.Divide(shapes, static_cast<uint32_t>(most.GetValue()),
                      grid_size.GetValue(), [&](const ShapeLayers& layers) {
                        part.Clear(layers.HasZ());
                        for (const auto& layer : layers.All()) {
                          part.Add(layer, layer.Runs());
                        }
                        part.Write(writer, PartOrder::AreasLinesPoints);
                        parts.push_back(writer.Finish());
                      });
    entries[row] = {first, parts.size() - first};
  }
  ListVector::Reserve(result, parts.size());
  absl::c_copy(parts, FlatVector::GetDataMutable<string_t>(child));
  ListVector::SetListSize(result, parts.size());
  FlatVector::SetSize(result, count);
}

void ReducePrecision(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Overlay overlay{"ST_ReducePrecision"};
  PlaneShape shape{Heights::Keep};
  PlaneResult reduced;
  Evaluate<string_t, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double grid_size) {
      if (!(grid_size > 0)) {
        row.Read(writer);
        return writer.Finish();
      }
      const irs::geo::Grid grid{grid_size};
      row.Read(ElementSink{
        &writer, shape, [&](GeometryShape own) {
          shape.CheckCoordinates("ST_ReducePrecision");
          reduced.Clear(shape.HasZ());
          if (shape.HasAreas()) {
            overlay.UniteAreas(shape, grid_size, reduced);
          }
          for (const auto& run : shape.Runs()) {
            if (run.IsRing()) {
              continue;
            }
            const bool is_line = shape.HasLines();
            auto& to = is_line ? reduced.Lines() : reduced.Points();
            for (auto at = run.first; at != run.first + run.size; ++at) {
              const auto point = grid.Round(shape.At(at));
              if (is_line) {
                to.AddUnlessRepeated(point, shape.ZAt(at));
              } else {
                to.Add(point, shape.ZAt(at));
              }
            }
            if (is_line && to.OpenSize() > 1) {
              to.Close({});
            } else if (is_line) {
              to.DropOpen();
            }
          }
          const auto grouping = own.type == MULTIPOINT ||
                                    own.type == MULTILINESTRING ||
                                    own.type == MULTIPOLYGON
                                  ? Grouping::Always
                                  : Grouping::Many;
          if (reduced.IsEmpty()) {
            writer.Empty(own);
          } else {
            reduced.WritePolygons(writer, grouping);
            reduced.WriteLines(writer, grouping);
            reduced.WritePoints(writer, grouping);
          }
        }});
      return writer.Finish();
    });
}

GeoParameter Shape(std::string_view name) {
  return {name, LogicalType::GEOMETRY()};
}

template<size_t Count>
ScalarFunction OfShapes(const std::array<GeoParameter, Count>& parameters,
                        scalar_function_t execute) {
  return MakeGeoFunction(parameters, LogicalType::GEOMETRY(), execute,
                         GeoTypes::PropagateCRS);
}

}  // namespace

ScalarFunction StNodeFun::GetFunction() {
  return OfShapes(std::array{Shape("lines")}, Node);
}

ScalarFunction StLinemergeFun::GetFunction() {
  return OfShapes(
    std::array{Shape("lines"), GeoParameter{"directed", LogicalType::BOOLEAN,
                                            Value::BOOLEAN(false)}},
    MergeLines);
}

ScalarFunction StPolygonizeFun::GetFunction() {
  return OfShapes(std::array{GeoParameter{
                    "geoms", LogicalType::LIST(LogicalType::GEOMETRY())}},
                  ExecuteGeoLists<PolygonizeLists>);
}

AggregateFunction PolygonizeAggregateFun::GetFunction() {
  return GeoListAggregate<PolygonizeLists>();
}

ScalarFunction StBuildareaFun::GetFunction() {
  return OfShapes(std::array{Shape("geom")}, BuildArea);
}

ScalarFunction StMakevalidFun::GetFunction() {
  return OfShapes(
    std::array{Shape("geom"),
               GeoParameter{"params", LogicalType::VARCHAR, Value{""}}},
    RepairShapes);
}

ScalarFunction StSharedpathsFun::GetFunction() {
  return OfShapes(std::array{Shape("lines1"), Shape("lines2")}, SharedPaths);
}

ScalarFunction StSplitFun::GetFunction() {
  return OfShapes(std::array{Shape("geom"), Shape("blade")}, SplitShapes);
}

ScalarFunction StSnapFun::GetFunction() {
  return OfShapes(std::array{Shape("geom"), Shape("reference"),
                             GeoParameter{"tolerance", LogicalType::DOUBLE}},
                  Snap);
}

ScalarFunction StClipbybox2DFun::GetFunction() {
  return OfShapes(
    std::array{Shape("geom"), GeoParameter{"box", irs::pg::BOX2D()}},
    ClipByBox);
}

ScalarFunction SdbSubdivideFun::GetFunction() {
  return MakeGeoFunction(
    std::array{Shape("geom"), GeoParameter{"maxvertices", LogicalType::INTEGER},
               GeoParameter{"gridsize", LogicalType::DOUBLE}},
    LogicalType::LIST(LogicalType::GEOMETRY()), Subdivide,
    [](BindScalarFunctionInput& input) -> std::unique_ptr<FunctionData> {
      GeoTypes::PropagateCRS(input);
      return nullptr;
    });
}

ScalarFunction StReduceprecisionFun::GetFunction() {
  return OfShapes(
    std::array{Shape("geom"), GeoParameter{"gridsize", LogicalType::DOUBLE}},
    ReducePrecision);
}

}  // namespace duckdb
