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
#include <optional>
#include <span>
#include <string_view>
#include <tuple>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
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
using irs::geo::ShapeWriter;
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

struct Nearest {
  double part;
  double distance;
};

struct OnPlane {
  static double Distance(const Values& from, const Values& to) noexcept {
    const auto dx = to[0] - from[0];
    const auto dy = to[1] - from[1];
    const auto length = std::sqrt(dx * dx + dy * dy);
    return std::isfinite(length) ? length : std::hypot(dx, dy);
  }

  static Values Between(const Values& from, const Values& to,
                        double part) noexcept {
    return Mixed(from, to, part);
  }

  static Nearest Project(const Values& from, const Values& to,
                         const Values& point) noexcept {
    const auto part = irs::geo::EdgeFoot{
      {point[0], point[1]},
      {from[0], from[1]},
      {to[0], to[1]}}.Part();
    return {part, Distance(Mixed(from, to, part), point)};
  }
};

struct InSpace {
  static double Distance(const Values& from, const Values& to) noexcept {
    const auto dx = to[0] - from[0];
    const auto dy = to[1] - from[1];
    const auto dz = to[2] - from[2];
    const auto length = std::sqrt(dx * dx + dy * dy + dz * dz);
    return std::isfinite(length) ? length : std::hypot(dx, dy, dz);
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

  Nearest Project(const Values& from, const Values& to,
                  const Values& point) const {
    const auto start = irs::geo::PointAt({from[0], from[1]});
    const auto end = irs::geo::PointAt({to[0], to[1]});
    const auto at = irs::geo::PointAt({point[0], point[1]});
    const auto foot = irs::geo::DegreesOf(S2::Project(at, start, end));
    const auto length = Distance(from, to);
    const Values stop{foot.x, foot.y, 0, 0};
    return {length > 0 ? Distance(from, stop) / length : 0,
            S2::GetDistance(at, start, end).radians()};
  }

  const irs::geo::Globe& globe;
  bool use_spheroid;
};

template<typename Space>
class Track {
 public:
  Track(const Space& space, std::vector<double>& ends) noexcept
    : _space{space}, _ends{ends} {}

  void Follow(const Vertices& line, std::string_view function) {
    _line = line;
    _ends.clear();
    double length = 0;
    for (idx_t at = 0; at != line.size(); ++at) {
      if (at != 0) {
        length +=
          _space.Distance(Columns::At(line, at - 1), Columns::At(line, at));
      }
      _ends.push_back(length);
    }
    if (!std::isfinite(length)) {
      irs::geo::ThrowUnusable(length, function);
    }
  }

  double Length() const noexcept { return _ends.empty() ? 0 : _ends.back(); }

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
  std::vector<double>& _ends;
  Vertices _line{{}, 0, 0};
};

double RequireFraction(double fraction, std::string_view function) {
  if (!(fraction >= 0 && fraction <= 1)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(function, ": a fraction is between 0 and 1"));
  }
  return fraction;
}

struct LineReader {
  std::optional<Vertices> Read(const GeometryRow& row,
                               std::string_view function) {
    if (row.Shape().type != LINESTRING) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(function, " takes only lines"));
    }
    tree.Read(row);
    const auto& line = tree.RunsOf(tree.Root())[0];
    return line.size() == 0 ? std::nullopt : std::optional{line};
  }

  GeometryTree tree;
  std::vector<double> ends;
};

class PointInterpolator {
 public:
  explicit PointInterpolator(Vector& result)
    : _writer{StringVector::GetStringHeap(result)} {}

  template<typename Space>
  string_t Write(const Space& space, const GeometryRow& row, double fraction,
                 bool repeat, std::string_view function) {
    RequireFraction(fraction, function);
    const auto vertex = row.Shape().vertex;
    const auto line = _reader.Read(row, function);
    if (!line) {
      _writer.Empty({POINT, vertex});
      return _writer.Finish();
    }
    Track track{space, _reader.ends};
    track.Follow(*line, function);
    _points.Clear();
    const auto points = repeat && fraction > 0 ? std::floor(1 / fraction) : 1.0;
    constexpr double kMostPoints = 1e8;
    if (points > kMostPoints) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(function, ": the fraction is too small"));
    }
    for (double at = 1; at <= points; ++at) {
      _points.Add(track.AtPart(std::min(at * fraction, 1.0)));
    }
    _writer.Begin({points > 1 ? MULTIPOINT : POINT, vertex},
                  static_cast<uint32_t>(_points.size()));
    _writer.Part(_points.View());
    _writer.End();
    return _writer.Finish();
  }

 private:
  LineReader _reader;
  Columns _points;
  ShapeWriter _writer;
};

template<typename Space>
void InterpolatePointIn(DataChunk& args, Vector& result,
                        std::string_view function) {
  PointInterpolator interpolator{result};
  Evaluate<string_t, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double fraction) {
      return interpolator.Write(Space{}, row, fraction, /*repeat=*/false,
                                function);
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
  PointInterpolator interpolator{result};
  Evaluate<string_t, GeometryRow, double, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double fraction, bool use_spheroid) {
      return interpolator.Write(OnGlobe{globe, use_spheroid}, row, fraction,
                                /*repeat=*/false, "ST_LineInterpolatePoint");
    });
}

void PlaneInterpolatePoints(DataChunk& args, ExpressionState&, Vector& result) {
  PointInterpolator interpolator{result};
  Evaluate<string_t, GeometryRow, double, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double fraction, bool repeat) {
      return interpolator.Write(OnPlane{}, row, fraction, repeat,
                                "ST_LineInterpolatePoints");
    });
}

void GlobeInterpolatePoints(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  const auto& globe = GlobeData::Get(state);
  PointInterpolator interpolator{result};
  Evaluate<string_t, GeometryRow, double, bool, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double fraction, bool use_spheroid,
        bool repeat) {
      return interpolator.Write(OnGlobe{globe, use_spheroid}, row, fraction,
                                repeat, "ST_LineInterpolatePoints");
    });
}

template<typename Space>
struct Located {
  static std::optional<std::pair<idx_t, double>> Find(const Space& space,
                                                      const Vertices& line,
                                                      const Values& point) {
    std::optional<std::pair<idx_t, double>> found;
    auto nearest = std::numeric_limits<double>::infinity();
    for (idx_t at = 1; at < line.size(); ++at) {
      const auto [part, distance] =
        space.Project(Columns::At(line, at - 1), Columns::At(line, at), point);
      if (distance < nearest) {
        nearest = distance;
        found.emplace(at, part);
      }
    }
    return found;
  }
};

std::optional<Values> RequirePoint(const GeometryRow& row,
                                   std::string_view function) {
  if (!row.IsPoint()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(function, ": the second argument must be a point"));
  }
  const auto point = PointOf(row);
  return point.empty ? std::nullopt : std::optional{point.at};
}

template<typename Space>
std::optional<double> LocatePoint(LineReader& reader, const Space& space,
                                  const GeometryRow& row,
                                  const GeometryRow& point) {
  constexpr std::string_view kName = "ST_LineLocatePoint";
  const auto line = reader.Read(row, kName);
  const auto at = RequirePoint(point, kName);
  if (!line || !at) {
    return std::nullopt;
  }
  Track track{space, reader.ends};
  track.Follow(*line, kName);
  const auto found = Located<Space>::Find(space, *line, *at);
  if (!found || track.Length() == 0) {
    return found ? 1.0 : 0.0;
  }
  const auto [end, part] = *found;
  const auto& ends = reader.ends;
  return (ends[end - 1] + part * (ends[end] - ends[end - 1])) / track.Length();
}

void PlaneLocatePoint(DataChunk& args, ExpressionState&, Vector& result) {
  LineReader reader;
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const GeometryRow& point) {
      return LocatePoint(reader, OnPlane{}, row, point);
    });
}

void GlobeLocatePoint(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& globe = GlobeData::Get(state);
  LineReader reader;
  Evaluate<double, GeometryRow, GeometryRow, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const GeometryRow& point, bool use_spheroid) {
      return LocatePoint(reader, OnGlobe{globe, use_spheroid}, row, point);
    });
}

template<typename Space>
void SubstringIn(const Space& space, DataChunk& args, Vector& result) {
  constexpr std::string_view kName = "ST_LineSubstring";
  GeometryTree tree;
  Columns columns;
  std::vector<double> ends;
  std::vector<idx_t> ends_of_cuts;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Track track{space, ends};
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
      const auto [type, axes] = row.Shape();
      if (type != LINESTRING && type != MULTILINESTRING) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG(kName, " takes only lines"));
      }
      tree.Read(row);
      const auto lines = tree.RunsOf(tree.Root());
      double total = 0;
      for (const auto& line : lines) {
        track.Follow(line, kName);
        total += track.Length();
      }
      columns.Clear();
      ends_of_cuts.clear();
      bool has_point = false;
      double start = 0;
      for (const auto& line : lines) {
        if (line.size() == 0) {
          continue;
        }
        track.Follow(line, kName);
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
      if (row.Shape().type != LINESTRING) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG(kName, " takes only lines"));
      }
      RequireAxis(row, kM, kName);
      const auto at = RequirePoint(point, kName);
      if (!at) {
        return std::nullopt;
      }
      tree.Read(row);
      const auto& line = tree.RunsOf(tree.Root())[0];
      const auto found = Located<OnPlane>::Find(OnPlane{}, line, *at);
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
  GeometryTree tree;
  Columns columns;
  std::vector<double> ends;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  constexpr OnPlane kPlane;
  Track track{kPlane, ends};
  Evaluate<string_t, GeometryRow, double, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double from, double to) {
      const auto [type, axes] = row.Shape();
      if (type != LINESTRING && type != MULTILINESTRING) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG(kName, " takes only lines"));
      }
      tree.Read(row);
      const auto lines = tree.RunsOf(tree.Root());
      double total = 0;
      for (const auto& line : lines) {
        track.Follow(line, kName);
        total += track.Length();
      }
      writer.Begin({type, HasZ(axes) ? VertexType::XYZM : VertexType::XYM},
                   static_cast<uint32_t>(lines.size()));
      double start = 0;
      for (const auto& line : lines) {
        track.Follow(line, kName);
        columns.Clear();
        columns.Add(line);
        for (idx_t at = 0; at != line.size(); ++at) {
          const auto part =
            total > 0
              ? (start + ends[at]) / total
              : static_cast<double>(at) /
                  static_cast<double>(std::max<idx_t>(line.size(), 2) - 1);
          columns.Axis(kM)[at] = from + (to - from) * part;
        }
        writer.Part(columns.View());
        start += track.Length();
      }
      writer.End();
      return writer.Finish();
    });
}

using More = std::vector<GeoParameter>;

ScalarFunction OfPlane(const More& more, const LogicalType& result,
                       scalar_function_t execute) {
  More parameters{{"line", LogicalType::GEOMETRY()}};
  parameters.append_range(more);
  return MakeGeoFunction(parameters, result, execute, GeoTypes::PropagateCRS);
}

ScalarFunction OfGlobe(const More& more, const LogicalType& result,
                       scalar_function_t execute) {
  More parameters{{"line", LogicalType::GEOGRAPHY()}};
  parameters.append_range(more);
  return MakeGeoFunction(parameters, result, execute, GlobeData::Bind);
}

GeoParameter OfDouble(std::string_view name) {
  return {name, LogicalType::DOUBLE};
}

GeoParameter Offset() {
  return {"leftrightoffset", LogicalType::DOUBLE, Value::DOUBLE(0)};
}

GeoParameter Repeat() {
  return {"repeat", LogicalType::BOOLEAN, Value::BOOLEAN(true)};
}

}  // namespace

ScalarFunctionSet StLineinterpolatepointFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(OfPlane({OfDouble("fraction")}, LogicalType::GEOMETRY(),
                          PlaneInterpolatePoint));
  set.AddFunction(OfGlobe({OfDouble("fraction"), UseSpheroid()},
                          LogicalType::GEOGRAPHY(), GlobeInterpolatePoint));
  return set;
}

ScalarFunction St3dlineinterpolatepointFun::GetFunction() {
  return OfPlane({OfDouble("fraction")}, LogicalType::GEOMETRY(),
                 SpaceInterpolatePoint);
}

ScalarFunctionSet StLineinterpolatepointsFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(OfPlane({OfDouble("fraction"), Repeat()},
                          LogicalType::GEOMETRY(), PlaneInterpolatePoints));
  set.AddFunction(OfGlobe({OfDouble("fraction"), UseSpheroid(), Repeat()},
                          LogicalType::GEOGRAPHY(), GlobeInterpolatePoints));
  return set;
}

ScalarFunctionSet StLinelocatepointFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(OfPlane({{"point", LogicalType::GEOMETRY()}},
                          LogicalType::DOUBLE, PlaneLocatePoint));
  set.AddFunction(OfGlobe({{"point", LogicalType::GEOGRAPHY()}, UseSpheroid()},
                          LogicalType::DOUBLE, GlobeLocatePoint));
  return set;
}

ScalarFunctionSet StLinesubstringFun::GetFunctions() {
  const More range{OfDouble("start"), OfDouble("end")};
  ScalarFunctionSet set;
  set.AddFunction(OfPlane(range, LogicalType::GEOMETRY(), PlaneSubstring));
  set.AddFunction(OfGlobe(range, LogicalType::GEOGRAPHY(), GlobeSubstring));
  return set;
}

ScalarFunction StLocatealongFun::GetFunction() {
  return OfPlane({OfDouble("measure"), Offset()}, LogicalType::GEOMETRY(),
                 LocateAlong);
}

ScalarFunction StLocatebetweenFun::GetFunction() {
  return OfPlane({OfDouble("frommeasure"), OfDouble("tomeasure"), Offset()},
                 LogicalType::GEOMETRY(), LocateBetween);
}

ScalarFunction StLocatebetweenelevationsFun::GetFunction() {
  return OfPlane({OfDouble("elevation_start"), OfDouble("elevation_end")},
                 LogicalType::GEOMETRY(), LocateBetweenElevations);
}

ScalarFunction StInterpolatepointFun::GetFunction() {
  return OfPlane({{"point", LogicalType::GEOMETRY()}}, LogicalType::DOUBLE,
                 InterpolateMeasure);
}

ScalarFunction StAddmeasureFun::GetFunction() {
  return OfPlane({OfDouble("measure_start"), OfDouble("measure_end")},
                 LogicalType::GEOMETRY(), AddMeasure);
}

}  // namespace duckdb
