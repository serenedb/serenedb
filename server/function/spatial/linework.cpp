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
#include <absl/strings/match.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/shape_input.hpp"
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
#include "iresearch/utils/geo/row_writer.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/vertex_snapper.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/list_aggregate.hpp"
#include "server/function/spatial/options.hpp"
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
using irs::geo::RowWriter;
using irs::geo::ShapeLayers;
using irs::geo::ShapeWriter;
using irs::geo::Subdivider;
using irs::geo::Vertices;
using enum GeometryType;

void RequireOnlyLines(const PlaneShape& shape, std::string_view function) {
  if (shape.HasPoints() || shape.HasAreas()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(function, " takes only lines"));
  }
  shape.CheckCoordinates(function);
}

string_t WriteLines(const PlaneResult& result, ShapeWriter& writer) {
  result.WriteLines(writer, Grouping::Many);
  return writer.Finish();
}

void Node(DataChunk& args, ExpressionState&, Vector& result) {
  static constexpr std::string_view kName = "ST_Node";
  RowWriter writer{ArgumentsOf(args), result};
  Linework linework;
  PlaneShape shape{Heights::Keep};
  PlaneResult nodes;
  Evaluate<string_t, GeometryRow>(ArgumentsOf(args), args.size(), result,
                                  [&](const GeometryRow& row) {
                                    shape.Read(row);
                                    if (shape.IsEmpty()) {
                                      return writer.Same(row);
                                    }
                                    RequireOnlyLines(shape, kName);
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
  RowWriter writer{ArgumentsOf(args), result};
  LineMerger merger;
  PlaneShape shape{Heights::Keep};
  LineSet lines;
  PlaneResult merged;
  Evaluate<string_t, GeometryRow, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, bool directed) {
      shape.Read(row);
      if (shape.IsEmpty()) {
        return writer.Same(row);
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
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Polygonizer polygonizer;
  PlaneShape shape{Heights::Keep};
  LineSet lines;
  PlaneResult faces;
  Evaluate<string_t, list_entry_t>(
    {&lists, 1}, count, result,
    [&](const list_entry_t& list) -> std::optional<string_t> {
      shape.Clear();
      bool found = false;
      ForEachShape(rows, list, [&](const GeometryRow& row) {
        row.Read(shape);
        found = true;
      });
      if (!found) {
        return std::nullopt;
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
      return writer.Finish();
    });
}

class AreaBuilder {
 public:
  explicit AreaBuilder(StringHeap& heap) : _writer{heap} {}

  uint32_t Read(const GeometryRow& row, std::string_view function) {
    _shape.Read(row);
    _shape.CheckCoordinates(function);
    _lines.Clear(_shape.HasZ());
    irs::geo::AddLinesOf(_shape, 0, _lines);
    _polygonizer.Read(_lines);
    _area.Clear(_shape.HasZ());
    _polygonizer.AddArea(_area);
    return _area.Count();
  }

  std::optional<string_t> Write(Grouping group) {
    if (_shape.IsEmpty()) {
      _writer.Empty(
        {group == Grouping::Always ? MULTIPOLYGON : POLYGON, _area.Axes()});
    } else if (_area.IsEmpty()) {
      return std::nullopt;
    } else {
      _area.WritePolygons(_writer, group);
    }
    return _writer.Finish();
  }

 private:
  ShapeWriter _writer;
  Polygonizer _polygonizer;
  PlaneShape _shape{Heights::Keep};
  LineSet _lines;
  PlaneResult _area;
};

void BuildArea(DataChunk& args, ExpressionState&, Vector& result) {
  AreaBuilder area{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow>(ArgumentsOf(args), args.size(), result,
                                  [&](const GeometryRow& row) {
                                    area.Read(row, "ST_BuildArea");
                                    return area.Write(Grouping::Many);
                                  });
}

template<Grouping Group>
void AreaFromText(DataChunk& args, ExpressionState&, Vector& result) {
  constexpr std::string_view kName =
    Group == Grouping::Always ? "ST_BdMPolyFromText" : "ST_BdPolyFromText";
  ShapeInput input{result.GetType()};
  input.TakeAnySrid();
  StringHeap texts;
  AreaBuilder area{StringVector::GetStringHeap(result)};
  Evaluate<string_t, string_t>(
    ArgumentsOf(args), args.size(), result, [&](const string_t& text) {
      const auto lines = input.FromText(text, texts);
      if (!lines) {
        input.ThrowError();
      }
      const GeometryRow row{*lines};
      if (row.Shape().type != MULTILINESTRING) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG(kName, " takes a MULTILINESTRING"));
      }
      if (area.Read(row, kName) > 1 && Group != Grouping::Always) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("ST_BdPolyFromText found more than one polygon, which "
                  "ST_BdMPolyFromText returns"));
      }
      return area.Write(Group);
    });
}

struct Repair {
  RepairMethod method = RepairMethod::Linework;
  bool keeps_collapsed = false;
};

Repair RepairOf(const string_t& options) {
  static constexpr std::string_view kName = "ST_MakeValid";
  static constexpr std::array<std::string_view, 2> kOptions{"method",
                                                            "keepcollapsed"};
  Repair repair;
  ForEachOption(kName, options.AsView(), kOptions,
                [&](std::string_view name, std::string_view value) {
                  if (absl::EqualsIgnoreCase(name, kOptions[0])) {
                    repair.method = OneOf<RepairMethod>(
                      kName, name, value,
                      {{"linework", RepairMethod::Linework},
                       {"structure", RepairMethod::Structure}});
                  } else if (absl::EqualsIgnoreCase(name, kOptions[1])) {
                    repair.keeps_collapsed = OneOf<bool>(
                      kName, name, value, {{"true", true}, {"false", false}});
                  } else {
                    return false;
                  }
                  return true;
                });
  return repair;
}

void RepairShapes(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  MakeValid make_valid{writer};
  auto repair_of = OncePerValue<string_t>(RepairOf);
  Evaluate<string_t, GeometryRow, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const string_t& options) {
      const auto& repair = repair_of(options);
      return make_valid.Compute(row, repair.method, repair.keeps_collapsed);
    });
}

void SharedPaths(DataChunk& args, ExpressionState&, Vector& result) {
  static constexpr std::string_view kName = "ST_SharedPaths";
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
      RequireOnlyLines(left, kName);
      RequireOnlyLines(right, kName);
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
    _points = &points;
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
    if (_points->IsEmpty()) {
      return;
    }
    const auto edge = Box::Of(from, to);
    _points->Tree().ForEachLeaf(
      _open_nodes, [&](const Box& box) { return box.Meets(edge); },
      [&](const irs::geo::EdgeTree::Leaf& leaf) {
        for (auto at = leaf.first; at != leaf.first + leaf.edges; ++at) {
          const auto point = _points->At(at);
          if (point == from || !edge.Covers(point)) {
            continue;
          }
          const irs::geo::EdgeFoot foot{point, from, to};
          if (point == foot.At() || point == to) {
            _stops.push_back({.at = point, .part = foot.Part()});
          }
        }
      });
    irs::ordering::UnstableSort(
      std::span{_stops}, [](const Stop& left, const Stop& right) {
        return left.part != right.part ? left.part < right.part
                                       : left.at < right.at;
      });
    const auto same = [](const Stop& left, const Stop& right) {
      return left.at == right.at;
    };
    _stops.erase(std::unique(_stops.begin(), _stops.end(), same), _stops.end());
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
  const PlaneShape* _points = nullptr;
  std::vector<irs::geo::EdgeTree::Node> _open_nodes;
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
  ShapeArgument<ShapeLayers> blades;
  PlaneResult parts;
  Evaluate<string_t, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const GeometryRow& blade_row) {
      const auto refuse = [](std::string_view what) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ST_Split cannot split ", what));
      };
      shapes.Read(row);
      const auto& blade = blades.Of(blade_row);
      if (!shapes.Points().IsEmpty() || IsPointLike(row.Shape().type)) {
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

void Snap(DataChunk& args, ExpressionState&, Vector& result) {
  RowWriter writer{ArgumentsOf(args), result};
  ShapeArgument<irs::geo::VertexSnapper> snappers;
  Evaluate<string_t, GeometryRow, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const GeometryRow& reference,
        double tolerance) {
      auto& snapper = snappers.Of(reference);
      if (!snapper.HasTargets() || !(tolerance > 0)) {
        return writer.Same(row);
      }
      snapper.Snap(row, tolerance, writer);
      return writer.Finish();
    });
}

void ClipByBox(DataChunk& args, ExpressionState&, Vector& result) {
  RowWriter writer{ArgumentsOf(args), result};
  BoxClipper clipper;
  ShapeLayers shapes;
  PlaneResult clipped;
  Evaluate<string_t, GeometryRow, irs::geo::Box2d>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const irs::geo::Box2d& box) {
      shapes.Read(row);
      if (shapes.IsEmpty()) {
        return writer.Same(row);
      }
      shapes.CheckCoordinates("ST_ClipByBox2D");
      const Box window{{box.low[0], box.low[1]}, {box.high[0], box.high[1]}};
      if (absl::c_all_of(shapes.All(), [&](const PlaneShape& layer) {
            return layer.IsEmpty() || window.Covers(layer.Bounds());
          })) {
        return writer.Same(row);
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
  static constexpr std::string_view kName = "ST_Subdivide";
  auto& shapes = ListVector::GetChildMutable(result);
  ShapeWriter writer{StringVector::GetStringHeap(shapes)};
  Subdivider subdivider{kName};
  PlaneResult part;
  std::vector<string_t> parts;
  Evaluate<list_entry_t, GeometryRow, int32_t, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t most_vertices, double grid_size) {
      constexpr int32_t kFewest = 5;
      if (most_vertices < kFewest) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(kName, " makes parts of at least ", kFewest, " vertices"));
      }
      parts.clear();
      subdivider.Divide(row, most_vertices, grid_size,
                        [&](const PlaneShape& shape) {
                          part.Clear(shape.HasZ());
                          part.Add(shape, shape.Runs());
                          part.Write(writer, PartOrder::AreasLinesPoints);
                          parts.push_back(writer.Finish());
                        });
      const auto list = ListVector::Extend(result, parts.size());
      absl::c_copy(parts, FlatVector::GetDataMutableUnsafe<string_t>(shapes) +
                            list.offset);
      return list;
    });
}

void ReducePrecision(DataChunk& args, ExpressionState&, Vector& result) {
  RowWriter writer{ArgumentsOf(args), result};
  Overlay overlay{"ST_ReducePrecision"};
  PlaneShape shape{Heights::Keep};
  PlaneResult reduced;
  Evaluate<string_t, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double grid_size) {
      if (!(grid_size > 0)) {
        return writer.Same(row);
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

ScalarFunction OfShapes(std::vector<GeoParameter> parameters,
                        scalar_function_t execute) {
  return MakeGeoFunction(kAllAxes, std::move(parameters),
                         LogicalType::GEOMETRY(), execute);
}

}  // namespace

ScalarFunction StNodeFun::GetFunction() {
  return OfShapes({Geom("lines")}, Node);
}

ScalarFunction StLinemergeFun::GetFunction() {
  return OfShapes({Geom("lines"), Flag("directed", false)}, MergeLines);
}

ScalarFunction StPolygonizeFun::GetFunction() {
  return OfShapes({Geoms()}, ExecuteGeoLists<PolygonizeLists>);
}

AggregateFunction PolygonizeAggregateFun::GetFunction() {
  return GeoListAggregate<PolygonizeLists>(kAllAxes);
}

ScalarFunction StBuildareaFun::GetFunction() {
  return OfShapes({Geom()}, BuildArea);
}

ScalarFunction StBdpolyfromtextFun::GetFunction() {
  return MakeGeoFunction(kNoAxes, {Text("text"), Integer("srid")},
                         LogicalType::GEOMETRY(), AreaFromText<Grouping::Many>,
                         {.bind = BindSrid});
}

ScalarFunction StBdmpolyfromtextFun::GetFunction() {
  return MakeGeoFunction(kNoAxes, {Text("text"), Integer("srid")},
                         LogicalType::GEOMETRY(),
                         AreaFromText<Grouping::Always>, {.bind = BindSrid});
}

ScalarFunction StMakevalidFun::GetFunction() {
  return OfShapes({Geom(), Text("params", "")}, RepairShapes);
}

ScalarFunction StSharedpathsFun::GetFunction() {
  return OfShapes({Geom("lines1"), Geom("lines2")}, SharedPaths);
}

ScalarFunction StSplitFun::GetFunction() {
  return OfShapes({Geom(), Geom("blade")}, SplitShapes);
}

ScalarFunction StSnapFun::GetFunction() {
  return OfShapes({Geom(), Geom("reference"), Number("tolerance")}, Snap);
}

ScalarFunction StClipbybox2DFun::GetFunction() {
  return OfShapes({Geom(), {"box", irs::pg::BOX2D()}}, ClipByBox);
}

ScalarFunction SdbSubdivideFun::GetFunction() {
  return MakeGeoFunction(kAllAxes,
                         {Geom(), Integer("maxvertices"), Number("gridsize")},
                         LogicalType::LIST(LogicalType::GEOMETRY()), Subdivide);
}

ScalarFunction StReduceprecisionFun::GetFunction() {
  return OfShapes({Geom(), Number("gridsize")}, ReducePrecision);
}

}  // namespace duckdb
