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
#include <s2/s2edge_distances.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <optional>
#include <span>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"

namespace duckdb {
namespace {

using irs::ScratchVector;
using irs::geo::Columns;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::GeometryTree;
using irs::geo::kAxes;
using irs::geo::Point;
using irs::geo::ShapeWriter;
using irs::geo::Vertex;
using irs::geo::VertexColumns;
using irs::geo::Vertices;
using enum GeometryType;
using Values = Columns::Values;

Values Mixed(const Values& from, const Values& to, double part) noexcept {
  if (part <= 0) {
    return from;
  }
  if (part >= 1) {
    return to;
  }
  Values mixed;
  for (size_t axis = 0; axis != kAxes; ++axis) {
    mixed[axis] = from[axis] + (to[axis] - from[axis]) * part;
  }
  return mixed;
}

struct NearestEdge {
  idx_t end;
  double part;
};

struct OnPlane {
  static double Distance(const Values& from, const Values& to) noexcept {
    const auto dx = to[0] - from[0];
    const auto dy = to[1] - from[1];
    const auto length = std::sqrt(dx * dx + dy * dy);
    return std::isfinite(length) ? length : std::hypot(dx, dy);
  }

  static void Lengths(const VertexColumns& line, double* lengths) noexcept {
    for (idx_t at = 0; at + 1 < line.size; ++at) {
      lengths[at] = Distance({line.axes[0][at], line.axes[1][at]},
                             {line.axes[0][at + 1], line.axes[1][at + 1]});
    }
  }

  static Values Between(const Values& from, const Values& to,
                        double part) noexcept {
    return Mixed(from, to, part);
  }

  static std::optional<NearestEdge> Find(const Vertices& line,
                                         const Values& point) {
    std::optional<NearestEdge> found;
    auto nearest = std::numeric_limits<double>::infinity();
    for (idx_t at = 1; at < line.size(); ++at) {
      const auto from = Columns::At(line, at - 1);
      const auto to = Columns::At(line, at);
      const auto part = irs::geo::EdgeFoot{
        {point[0], point[1]},
        {from[0], from[1]},
        {to[0], to[1]}}.Part();
      const auto distance = Distance(Mixed(from, to, part), point);
      if (distance < nearest) {
        nearest = distance;
        found = {.end = at, .part = part};
      }
    }
    return found;
  }
};

struct InSpace {
  static void Lengths(const VertexColumns& line, double* lengths) noexcept {
    const auto* const zs = line.axes[2];
    for (idx_t at = 0; at + 1 < line.size; ++at) {
      const auto dx = line.axes[0][at + 1] - line.axes[0][at];
      const auto dy = line.axes[1][at + 1] - line.axes[1][at];
      const auto dz = zs ? zs[at + 1] - zs[at] : 0;
      const auto length = std::sqrt(dx * dx + dy * dy + dz * dz);
      lengths[at] = std::isfinite(length) ? length : std::hypot(dx, dy, dz);
    }
  }

  static Values Between(const Values& from, const Values& to,
                        double part) noexcept {
    return Mixed(from, to, part);
  }
};

struct OnGlobe {
  double Distance(const Values& from, const Values& to) const noexcept {
    return globe.Distance({from[0], from[1]}, {to[0], to[1]}, use_spheroid);
  }

  void Lengths(const VertexColumns& line, double* lengths) const noexcept {
    const auto edges = line.size - 1;
    if (use_spheroid) {
      globe.OfSpheroid().Lengths(line.axes[0], line.axes[1], edges, lengths);
    } else {
      globe.OfSphere().Lengths(line.axes[0], line.axes[1], edges, lengths);
    }
  }

  Values Between(const Values& from, const Values& to,
                 double part) const noexcept {
    auto mixed = Mixed(from, to, part);
    if (part <= 0 || part >= 1) {
      return mixed;
    }
    if (use_spheroid) {
      const auto& spheroid = globe.OfSpheroid();
      const auto start = spheroid.At(from[0], from[1]);
      const auto geodesic =
        spheroid.Connect(start, spheroid.At(to[0], to[1]), /*with_area=*/false);
      const auto stop =
        irs::geo::GeodesicLine{spheroid, start, geodesic.start}.At(
          geodesic.length * part);
      mixed[0] = stop.longitude;
      mixed[1] = stop.latitude;
    } else {
      const auto [x, y] = irs::geo::DegreesOf(
        S2::Interpolate(irs::geo::PointAt({from[0], from[1]}),
                        irs::geo::PointAt({to[0], to[1]}), part));
      mixed[0] = x;
      mixed[1] = y;
    }
    return mixed;
  }

  std::optional<NearestEdge> Find(const Vertices& line,
                                  const Values& point) const {
    if (line.size() < 2) {
      return std::nullopt;
    }
    const auto at = irs::geo::PointAt({point[0], point[1]});
    constexpr idx_t kAtOnce = 64;
    std::array<Point, kAtOnce> degrees;
    std::array<S2Point, kAtOnce> places;
    idx_t end = 1;
    auto nearest = S1ChordAngle::Infinity();
    S2Point from;
    std::array<S2Point, 2> ends;
    for (idx_t first = 0; first < line.size(); first += kAtOnce) {
      const auto count = std::min(kAtOnce, line.size() - first);
      for (idx_t vertex = 0; vertex != count; ++vertex) {
        degrees[vertex] = {line.X(first + vertex), line.Y(first + vertex)};
      }
      irs::geo::PointsAt({degrees.data(), count}, places.data());
      for (idx_t vertex = 0; vertex != count; ++vertex) {
        const auto& to = places[vertex];
        if (first + vertex != 0 &&
            S2::UpdateMinDistance(at, from, to, &nearest)) {
          end = first + vertex;
          ends = {from, to};
        }
        from = to;
      }
    }
    const auto foot = irs::geo::DegreesOf(S2::Project(at, ends[0], ends[1]));
    const auto start = Columns::At(line, end - 1);
    const auto length = Distance(start, Columns::At(line, end));
    const auto part =
      length > 0 ? Distance(start, {foot.x, foot.y, 0, 0}) / length : 0;
    return NearestEdge{.end = end, .part = part};
  }

  const irs::geo::Globe& globe;
  bool use_spheroid;
};

template<typename Space>
class Track {
 public:
  Track(const Space& space, const Vertices& line,
        std::span<const double> ends) noexcept
    : _space{space}, _line{line}, _ends{ends} {}

  double Length() const noexcept { return _ends.empty() ? 0 : _ends.back(); }
  std::span<const double> Ends() const noexcept { return _ends; }

  Values At(double distance) const {
    if (distance <= 0) {
      return Columns::At(_line, 0);
    }
    if (distance >= Length()) {
      return Columns::At(_line, _line.size() - 1);
    }
    const auto end =
      static_cast<idx_t>(absl::c_lower_bound(_ends, distance) - _ends.begin());
    const auto start = _ends[end - 1];
    return _space.Between(Columns::At(_line, end - 1), Columns::At(_line, end),
                          (distance - start) / (_ends[end] - start));
  }

  Values AtPart(double part) const {
    if (part > 0 && Length() == 0) {
      return Columns::At(_line, _line.size() - 1);
    }
    return At(part * Length());
  }

  void Cut(double from, double to, Columns& out) const {
    auto last = At(from);
    out.Add(last);
    for (idx_t at = 1; at + 1 < _line.size(); ++at) {
      const auto next = Columns::At(_line, at);
      if (_ends[at] > from && _ends[at] < to && next != last) {
        out.Add(next);
        last = next;
      }
    }
    if (to > from) {
      out.Add(At(to));
    }
  }

 private:
  const Space& _space;
  Vertices _line;
  std::span<const double> _ends;
};

class Tracks {
 public:
  std::span<const Vertices> Read(const GeometryRow& row) {
    _tree.Read(row);
    return _tree.RunsOf(_tree.Root());
  }

  std::optional<Vertices> ReadLine(const GeometryRow& row,
                                   std::string_view function) {
    RequireType(row, LINESTRING, function);
    const auto& line = Read(row)[0];
    return line.size() == 0 ? std::nullopt : std::optional{line};
  }

  template<typename Space>
  double Measure(const Space& space, std::span<const Vertices> lines,
                 std::string_view function) {
    _ends.clear();
    _firsts.clear();
    double total = 0;
    for (const auto& line : lines) {
      const auto first = _ends.size();
      _firsts.push_back(first);
      _ends.resize(first + line.size());
      if (line.size() == 0) {
        continue;
      }
      space.Lengths(ColumnsOf(line), _ends.data() + first + 1);
      _ends[first] = 0;
      double length = 0;
      for (auto& end : std::span{_ends}.subspan(first)) {
        length += end;
        end = length;
      }
      if (!std::isfinite(length)) {
        irs::geo::ThrowUnusable(length, function);
      }
      total += length;
    }
    _firsts.push_back(_ends.size());
    return total;
  }

  template<typename Space>
  Track<Space> Of(const Space& space, const Vertices& line,
                  size_t at) const noexcept {
    return {
      space, line,
      std::span{_ends}.subspan(_firsts[at], _firsts[at + 1] - _firsts[at])};
  }

 private:
  VertexColumns ColumnsOf(const Vertices& line) {
    VertexColumns columns{.axes = {}, .size = line.size()};
    const bool is_dense = line.Stride() == sizeof(double);
    if (!is_dense) {
      _gathered.Clear();
      _gathered.Add(line);
    }
    for (size_t axis = 0; axis != kAxes; ++axis) {
      if (line.Has(axis)) {
        columns.axes[axis] =
          is_dense ? line.Column(axis) : _gathered.Axis(axis);
      }
    }
    return columns;
  }

  GeometryTree _tree;
  Columns _gathered;
  ScratchVector<double> _ends;
  std::vector<size_t> _firsts;
};

class PointInterpolator {
 public:
  explicit PointInterpolator(std::string_view function) noexcept
    : _function{function} {}

  template<typename Space>
  Vertex At(const Space& space, const GeometryRow& row, double fraction) {
    RequireFraction(fraction, _function);
    const auto axes = row.Shape().vertex;
    const auto line = _tracks.ReadLine(row, _function);
    if (!line) {
      return {.axes = axes};
    }
    _tracks.Measure(space, {&*line, 1}, _function);
    return {.at = _tracks.Of(space, *line, 0).AtPart(fraction),
            .axes = axes,
            .empty = false};
  }

  template<typename Space>
  string_t Write(const Space& space, const GeometryRow& row, double fraction,
                 ShapeWriter& writer) {
    RequireFraction(fraction, _function);
    const auto axes = row.Shape().vertex;
    const auto line = _tracks.ReadLine(row, _function);
    if (!line) {
      return writer.Point(Vertex{.axes = axes});
    }
    _tracks.Measure(space, {&*line, 1}, _function);
    const auto track = _tracks.Of(space, *line, 0);
    const auto points = fraction > 0 ? std::floor(1 / fraction) : 1.0;
    constexpr double kMostPoints = 1e8;
    if (points > kMostPoints) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(_function, ": the fraction is too small"));
    }
    _points.Clear();
    for (double at = 1; at <= points; ++at) {
      _points.Add(track.AtPart(std::min(at * fraction, 1.0)));
    }
    writer.Begin({points > 1 ? MULTIPOINT : POINT, axes},
                 static_cast<uint32_t>(_points.size()));
    writer.Part(_points.View());
    writer.End();
    return writer.Finish();
  }

 private:
  std::string_view _function;
  Tracks _tracks;
  Columns _points;
};

template<typename Space>
void InterpolatePointIn(DataChunk& args, Vector& result,
                        std::string_view function) {
  PointInterpolator interpolator{function};
  Evaluate<Vertex, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double fraction) {
      return interpolator.At(Space{}, row, fraction);
    });
}

void PlaneInterpolatePoint(DataChunk& args, ExpressionState&, Vector& result) {
  InterpolatePointIn<OnPlane>(args, result, "ST_LineInterpolatePoint");
}

void SpaceInterpolatePoint(DataChunk& args, ExpressionState&, Vector& result) {
  InterpolatePointIn<InSpace>(args, result, "ST_3DLineInterpolatePoint");
}

void GlobeInterpolatePoint(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  const auto& globe = GlobeData::Get(state);
  PointInterpolator interpolator{"ST_LineInterpolatePoint"};
  Evaluate<Vertex, GeometryRow, double, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double fraction, bool use_spheroid) {
      return interpolator.At(OnGlobe{globe, use_spheroid}, row, fraction);
    });
}

template<typename Space>
string_t InterpolatedPoints(PointInterpolator& interpolator, const Space& space,
                            const GeometryRow& row, double fraction,
                            bool repeat, ShapeWriter& writer) {
  return repeat ? interpolator.Write(space, row, fraction, writer)
                : writer.Point(interpolator.At(space, row, fraction));
}

void PlaneInterpolatePoints(DataChunk& args, ExpressionState&, Vector& result) {
  PointInterpolator interpolator{"ST_LineInterpolatePoints"};
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, double, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double fraction, bool repeat) {
      return InterpolatedPoints(interpolator, OnPlane{}, row, fraction, repeat,
                                writer);
    });
}

void GlobeInterpolatePoints(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  const auto& globe = GlobeData::Get(state);
  PointInterpolator interpolator{"ST_LineInterpolatePoints"};
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, double, bool, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double fraction, bool use_spheroid,
        bool repeat) {
      return InterpolatedPoints(interpolator, OnGlobe{globe, use_spheroid}, row,
                                fraction, repeat, writer);
    });
}

template<typename Space>
std::optional<double> LocatePoint(Tracks& tracks, const Space& space,
                                  const GeometryRow& row,
                                  const GeometryRow& point) {
  constexpr std::string_view kName = "ST_LineLocatePoint";
  const auto line = tracks.ReadLine(row, kName);
  const auto at = RequirePoint(point, kName);
  if (!line || at.empty) {
    return std::nullopt;
  }
  const auto length = tracks.Measure(space, {&*line, 1}, kName);
  const auto found = space.Find(*line, at.at);
  if (!found || length == 0) {
    return found ? 1.0 : 0.0;
  }
  const auto ends = tracks.Of(space, *line, 0).Ends();
  const auto start = ends[found->end - 1];
  return (start + found->part * (ends[found->end] - start)) / length;
}

void PlaneLocatePoint(DataChunk& args, ExpressionState&, Vector& result) {
  Tracks tracks;
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const GeometryRow& point) {
      return LocatePoint(tracks, OnPlane{}, row, point);
    });
}

void GlobeLocatePoint(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& globe = GlobeData::Get(state);
  Tracks tracks;
  Evaluate<double, GeometryRow, GeometryRow, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const GeometryRow& point, bool use_spheroid) {
      return LocatePoint(tracks, OnGlobe{globe, use_spheroid}, row, point);
    });
}

template<typename Space>
void SubstringIn(const Space& space, DataChunk& args, Vector& result) {
  constexpr std::string_view kName = "ST_LineSubstring";
  Tracks tracks;
  Columns columns;
  std::vector<idx_t> ends_of_cuts;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, double, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double from,
        double to) -> std::optional<string_t> {
      RequireFraction(from, kName);
      RequireFraction(to, kName);
      if (from > to) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(kName,
                  ": the first fraction must not be larger than the second"));
      }
      RequireLines(row, kName);
      const auto [type, axes] = row.Shape();
      const auto lines = tracks.Read(row);
      const auto total = tracks.Measure(space, lines, kName);
      columns.Clear();
      ends_of_cuts.clear();
      bool has_point = false;
      double start = 0;
      for (size_t at = 0; at != lines.size(); ++at) {
        if (lines[at].size() == 0) {
          continue;
        }
        const auto track = tracks.Of(space, lines[at], at);
        const auto end = start + track.Length();
        if (from * total <= end && to * total >= start) {
          const auto before = columns.size();
          track.Cut(std::max(from * total - start, 0.0),
                    to * total < end ? to * total - start : track.Length(),
                    columns);
          has_point |= columns.size() - before == 1;
          ends_of_cuts.push_back(columns.size());
        }
        start = end;
      }
      if (ends_of_cuts.empty()) {
        return std::nullopt;
      }
      const auto cuts = columns.View();
      const auto write_each = [&](auto&& write) {
        idx_t first = 0;
        for (const auto end : ends_of_cuts) {
          write(Slice(cuts, first, end - first));
          first = end;
        }
      };
      const auto write_alone = [&](const Vertices& cut) {
        writer.Begin({cut.size() == 1 ? POINT : LINESTRING, axes}, 1);
        writer.Part(cut);
        writer.End();
      };
      if (type == LINESTRING) {
        write_alone(cuts);
        return writer.Finish();
      }
      writer.Begin({has_point ? GEOMETRYCOLLECTION : MULTILINESTRING, axes},
                   static_cast<uint32_t>(ends_of_cuts.size()));
      if (has_point) {
        write_each(write_alone);
      } else {
        write_each([&](const Vertices& cut) { writer.Part(cut); });
      }
      writer.End();
      return writer.Finish();
    });
}

void PlaneSubstring(DataChunk& args, ExpressionState&, Vector& result) {
  SubstringIn(OnPlane{}, args, result);
}

void GlobeSubstring(DataChunk& args, ExpressionState& state, Vector& result) {
  SubstringIn(OnGlobe{GlobeData::Get(state), /*use_spheroid=*/true}, args,
              result);
}

void OffsetPoint(Values& at, const Values& from, const Values& to,
                 double offset) noexcept {
  if (offset == 0) {
    return;
  }
  const auto length = OnPlane::Distance(from, to);
  if (length == 0) {
    at[1] += offset;
    return;
  }
  at[0] -= (to[1] - from[1]) / length * offset;
  at[1] += (to[0] - from[0]) / length * offset;
}

void RequireAxis(const GeometryRow& row, size_t axis,
                 std::string_view function) {
  if (!irs::geo::HasAxis(row.Shape().vertex, axis)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(function, ": the geometry has no ", axis == 2 ? "Z" : "M"));
  }
}

constexpr size_t kM = 3;

class MeasureLocator {
 public:
  explicit MeasureLocator(Vector& result)
    : _writer{StringVector::GetStringHeap(result)} {}

  string_t Locate(const GeometryRow& row, double measure, double offset,
                  std::string_view function) {
    RequireAxis(row, kM, function);
    _tree.Read(row);
    _points.Clear();
    ForEachLeaf(_tree, _tree.Root(), [&](const irs::geo::Member& member) {
      const auto& run = RunsOf(_tree, member)[0];
      switch (member.shape.type) {
        case POINT:
          if (Columns::At(run, 0)[kM] == measure) {
            _points.Add(run, 0);
          }
          break;
        case LINESTRING:
          LocateOnLine(run, measure, offset);
          break;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG(function, " takes only points and lines"));
      }
    });
    _writer.Begin({MULTIPOINT, row.Shape().vertex},
                  static_cast<uint32_t>(_points.size()));
    _writer.Part(_points.View());
    _writer.End();
    return _writer.Finish();
  }

 private:
  void LocateOnLine(const Vertices& line, double measure, double offset) {
    for (idx_t at = 1; at < line.size(); ++at) {
      const auto from = Columns::At(line, at - 1);
      const auto to = Columns::At(line, at);
      const auto [low, high] = std::minmax(from[kM], to[kM]);
      if (!(measure >= low && measure <= high)) {
        continue;
      }
      const auto part =
        low == high ? 0.5 : (measure - from[kM]) / (to[kM] - from[kM]);
      auto point = Mixed(from, to, part);
      point[kM] = measure;
      OffsetPoint(point, from, to, offset);
      Add(point);
    }
  }

  void Add(const Values& point) {
    if (_points.size() == 0 ||
        Columns::At(_points.View(), _points.size() - 1) != point) {
      _points.Add(point);
    }
  }

  GeometryTree _tree;
  Columns _points;
  ShapeWriter _writer;
};

void LocateAlong(DataChunk& args, ExpressionState&, Vector& result) {
  MeasureLocator locator{result};
  Evaluate<string_t, GeometryRow, double, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double measure, double offset) {
      return locator.Locate(row, measure, offset, "ST_LocateAlong");
    });
}

class RangeCutter {
 public:
  explicit RangeCutter(Vector& result)
    : _writer{StringVector::GetStringHeap(result)} {}

  string_t Cut(const GeometryRow& row, size_t axis, double from, double to,
               double offset, std::string_view function) {
    RequireAxis(row, axis, function);
    _tree.Read(row);
    _axis = axis;
    std::tie(_low, _high) = std::minmax(from, to);
    _offset = offset;
    _vertices.Clear();
    _ends.clear();
    _pieces.clear();
    ForEachLeaf(_tree, _tree.Root(), [&](const irs::geo::Member& member) {
      const auto runs = RunsOf(_tree, member);
      switch (member.shape.type) {
        case POINT:
          CutPoint(runs[0]);
          break;
        case LINESTRING:
          CutLine(runs[0]);
          break;
        default:
          CutArea(runs, function);
      }
    });
    return Write(_tree.Root().shape);
  }

 private:
  struct Piece {
    GeometryType type;
    uint32_t runs;
  };

  bool Has(const Values& vertex) const noexcept {
    return vertex[_axis] >= _low && vertex[_axis] <= _high;
  }

  idx_t RunStart() const noexcept {
    return _ends.empty() ? idx_t{0} : _ends.back();
  }

  void Add(Values vertex, const Values& from, const Values& to) {
    OffsetPoint(vertex, from, to, _offset);
    if (_vertices.size() == RunStart() ||
        Columns::At(_vertices.View(), _vertices.size() - 1) != vertex) {
      _vertices.Add(vertex);
    }
  }

  bool AddEdge(const Values& from, const Values& to) {
    const auto start = from[_axis];
    const auto end = to[_axis];
    if (!std::isfinite(start) || !std::isfinite(end) ||
        std::max(start, end) < _low || std::min(start, end) > _high) {
      return false;
    }
    const auto within = [&](const Values& vertex) {
      if (Has(vertex)) {
        return vertex;
      }
      const auto border = vertex[_axis] < _low ? _low : _high;
      auto crossing = Mixed(from, to, (border - start) / (end - start));
      crossing[_axis] = border;
      return crossing;
    };
    Add(within(from), from, to);
    Add(within(to), from, to);
    return true;
  }

  void CloseLine() {
    const auto size = _vertices.size() - RunStart();
    if (size != 0) {
      _ends.push_back(_vertices.size());
      _pieces.push_back({size > 1 ? LINESTRING : POINT, 1});
    }
  }

  void CutPoint(const Vertices& point) {
    if (const auto at = Columns::At(point, 0); Has(at)) {
      _vertices.Add(at);
      CloseLine();
    }
  }

  void CutLine(const Vertices& line) {
    for (idx_t at = 1; at < line.size(); ++at) {
      const auto from = Columns::At(line, at - 1);
      const auto to = Columns::At(line, at);
      if (!Has(from)) {
        CloseLine();
      }
      if (!AddEdge(from, to) || !Has(to)) {
        CloseLine();
      }
    }
    CloseLine();
  }

  void CutArea(std::span<const Vertices> rings, std::string_view function) {
    if (_offset != 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(function, " can't offset an area"));
    }
    uint32_t kept = 0;
    for (const auto& ring : rings) {
      if (CutRing(ring)) {
        ++kept;
      } else if (kept == 0) {
        return;
      }
    }
    if (kept != 0) {
      _pieces.push_back({POLYGON, kept});
    }
  }

  bool CutRing(const Vertices& ring) {
    constexpr idx_t kLeastVertices = 4;
    const auto start = RunStart();
    for (idx_t at = 1; at < ring.size(); ++at) {
      AddEdge(Columns::At(ring, at - 1), Columns::At(ring, at));
    }
    if (_vertices.size() != start) {
      const auto first = Columns::At(_vertices.View(), start);
      if (Columns::At(_vertices.View(), _vertices.size() - 1) != first) {
        _vertices.Add(first);
      }
    }
    if (_vertices.size() - start < kLeastVertices) {
      _vertices.Resize(start);
      return false;
    }
    _ends.push_back(_vertices.size());
    return true;
  }

  GeometryType TypeFor(GeometryType whole) const noexcept {
    switch (whole) {
      case POINT:
      case MULTIPOINT:
        return MULTIPOINT;
      case POLYGON:
      case MULTIPOLYGON:
        return MULTIPOLYGON;
      case GEOMETRYCOLLECTION:
        return GEOMETRYCOLLECTION;
      default:
        return absl::c_all_of(
                 _pieces,
                 [](const Piece& piece) { return piece.type == LINESTRING; })
                 ? MULTILINESTRING
                 : GEOMETRYCOLLECTION;
    }
  }

  string_t Write(const GeometryShape& whole) {
    const auto type = TypeFor(whole.type);
    const auto vertices = _vertices.View();
    _writer.Begin({type, whole.vertex}, static_cast<uint32_t>(_pieces.size()));
    if (type == MULTIPOINT) {
      _writer.Part(vertices);
      _writer.End();
      return _writer.Finish();
    }
    size_t run = 0;
    idx_t start = 0;
    for (const auto& piece : _pieces) {
      if (type != MULTILINESTRING) {
        _writer.Begin({piece.type, whole.vertex}, piece.runs);
      }
      for (uint32_t of_piece = 0; of_piece != piece.runs; ++of_piece) {
        const auto end = _ends[run++];
        _writer.Part(Slice(vertices, start, end - start));
        start = end;
      }
      if (type != MULTILINESTRING) {
        _writer.End();
      }
    }
    _writer.End();
    return _writer.Finish();
  }

  GeometryTree _tree;
  ShapeWriter _writer;
  Columns _vertices;
  std::vector<idx_t> _ends;
  std::vector<Piece> _pieces;
  size_t _axis = 0;
  double _low = 0;
  double _high = 0;
  double _offset = 0;
};

void LocateBetween(DataChunk& args, ExpressionState&, Vector& result) {
  constexpr std::string_view kName = "ST_LocateBetween";
  MeasureLocator locator{result};
  RangeCutter cutter{result};
  Evaluate<string_t, GeometryRow, double, double, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double from, double to, double offset) {
      return from == to ? locator.Locate(row, from, offset, kName)
                        : cutter.Cut(row, kM, from, to, offset, kName);
    });
}

void LocateBetweenElevations(DataChunk& args, ExpressionState&,
                             Vector& result) {
  RangeCutter cutter{result};
  Evaluate<string_t, GeometryRow, double, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double from, double to) {
      return cutter.Cut(row, 2, from, to, 0, "ST_LocateBetweenElevations");
    });
}

void InterpolateMeasure(DataChunk& args, ExpressionState&, Vector& result) {
  constexpr std::string_view kName = "ST_InterpolatePoint";
  GeometryTree tree;
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row,
        const GeometryRow& point) -> std::optional<double> {
      RequireType(row, LINESTRING, kName);
      RequireAxis(row, kM, kName);
      const auto at = RequirePoint(point, kName);
      if (at.empty) {
        return std::nullopt;
      }
      tree.Read(row);
      const auto& line = tree.RunsOf(tree.Root())[0];
      const auto found = OnPlane::Find(line, at.at);
      if (!found) {
        return line.size() == 0 ? std::nullopt : std::optional{line.At(kM, 0)};
      }
      const auto [end, part] = *found;
      const auto from = line.At(kM, end - 1);
      return from + (line.At(kM, end) - from) * part;
    });
}

void AddMeasure(DataChunk& args, ExpressionState&, Vector& result) {
  constexpr std::string_view kName = "ST_AddMeasure";
  constexpr OnPlane kPlane;
  Tracks tracks;
  Columns columns;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, double, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double from, double to) {
      RequireLines(row, kName);
      const auto [type, axes] = row.Shape();
      const auto lines = tracks.Read(row);
      const auto total = tracks.Measure(kPlane, lines, kName);
      writer.Begin({type, HasZ(axes) ? VertexType::XYZM : VertexType::XYM},
                   static_cast<uint32_t>(lines.size()));
      double start = 0;
      for (size_t at = 0; at != lines.size(); ++at) {
        const auto& line = lines[at];
        const auto track = tracks.Of(kPlane, line, at);
        columns.Clear();
        columns.Add(line);
        for (idx_t vertex = 0; vertex != line.size(); ++vertex) {
          const auto part =
            total > 0
              ? (start + track.Ends()[vertex]) / total
              : static_cast<double>(vertex) /
                  static_cast<double>(std::max<idx_t>(line.size(), 2) - 1);
          columns.Axis(kM)[vertex] = from + (to - from) * part;
        }
        writer.Part(columns.View());
        start += track.Length();
      }
      writer.End();
      return writer.Finish();
    });
}

ScalarFunction OfPlane(std::vector<GeoParameter> more, LogicalType result,
                       scalar_function_t execute,
                       GeometryAxes reads = kAllAxes) {
  more.insert(more.begin(), Geom("line"));
  return MakeGeoFunction(reads, std::move(more), std::move(result), execute);
}

ScalarFunction OfGlobe(std::vector<GeoParameter> more, LogicalType result,
                       scalar_function_t execute,
                       GeometryAxes reads = kAllAxes) {
  more.insert(more.begin(), Geog("line"));
  return MakeGeoFunction(reads, std::move(more), std::move(result), execute,
                         {.bind = GlobeData::Bind});
}

GeoParameter Offset() { return Number("leftrightoffset", 0); }

GeoParameter Repeat() { return Flag("repeat", true); }

}  // namespace

ScalarFunctionSet StLineinterpolatepointFun::GetFunctions() {
  return Overloads({
    OfPlane({Number("fraction")}, LogicalType::GEOMETRY(),
            PlaneInterpolatePoint),
    OfGlobe({Number("fraction"), UseSpheroid()}, LogicalType::GEOGRAPHY(),
            GlobeInterpolatePoint),
  });
}

ScalarFunction St3dlineinterpolatepointFun::GetFunction() {
  return OfPlane({Number("fraction")}, LogicalType::GEOMETRY(),
                 SpaceInterpolatePoint);
}

ScalarFunctionSet StLineinterpolatepointsFun::GetFunctions() {
  return Overloads({
    OfPlane({Number("fraction"), Repeat()}, LogicalType::GEOMETRY(),
            PlaneInterpolatePoints),
    OfGlobe({Number("fraction"), UseSpheroid(), Repeat()},
            LogicalType::GEOGRAPHY(), GlobeInterpolatePoints),
  });
}

ScalarFunctionSet StLinelocatepointFun::GetFunctions() {
  return Overloads({
    OfPlane({Geom("point")}, LogicalType::DOUBLE, PlaneLocatePoint, kPlaneAxes),
    OfGlobe({Geog("point"), UseSpheroid()}, LogicalType::DOUBLE,
            GlobeLocatePoint, kPlaneAxes),
  });
}

ScalarFunctionSet StLinesubstringFun::GetFunctions() {
  return Overloads({
    OfPlane({Number("start"), Number("end")}, LogicalType::GEOMETRY(),
            PlaneSubstring),
    OfGlobe({Number("start"), Number("end")}, LogicalType::GEOGRAPHY(),
            GlobeSubstring),
  });
}

ScalarFunction StLocatealongFun::GetFunction() {
  return OfPlane({Number("measure"), Offset()}, LogicalType::GEOMETRY(),
                 LocateAlong);
}

ScalarFunction StLocatebetweenFun::GetFunction() {
  return OfPlane({Number("frommeasure"), Number("tomeasure"), Offset()},
                 LogicalType::GEOMETRY(), LocateBetween);
}

ScalarFunction StLocatebetweenelevationsFun::GetFunction() {
  return OfPlane({Number("elevation_start"), Number("elevation_end")},
                 LogicalType::GEOMETRY(), LocateBetweenElevations);
}

ScalarFunction StInterpolatepointFun::GetFunction() {
  return OfPlane({Geom("point")}, LogicalType::DOUBLE, InterpolateMeasure,
                 GeometryAxes::Of(VertexType::XYM));
}

ScalarFunction StAddmeasureFun::GetFunction() {
  return OfPlane({Number("measure_start"), Number("measure_end")},
                 LogicalType::GEOMETRY(), AddMeasure, kSpaceAxes);
}

}  // namespace duckdb
