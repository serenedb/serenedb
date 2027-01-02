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

#include "iresearch/utils/geo/globe_buffer.hpp"

#include <s2/s2edge_distances.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <limits>
#include <numbers>
#include <numeric>
#include <utility>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/globe_window.hpp"

namespace irs::geo {
namespace {

using duckdb::GeometryType;
using duckdb::VertexType;

constexpr double kPieceMetres = 100'000;

template<typename Sink, typename Move>
class MovingSink {
 public:
  MovingSink(Sink& sink, std::vector<Point>& places, double longest,
             Move move) noexcept
    : _sink{sink}, _places{places}, _longest{longest}, _move{std::move(move)} {}

  void Begin(duckdb::GeometryShape shape, uint32_t parts) {
    _sink.Begin(shape, parts);
  }

  void Part(const Vertices& vertices) {
    _places.clear();
    for (duckdb::idx_t at = 0; at != vertices.size(); ++at) {
      const Point to{vertices.X(at), vertices.Y(at)};
      if (at != 0) {
        const auto from = _places.back();
        const auto pieces =
          std::ceil(std::hypot(to.x - from.x, to.y - from.y) / _longest);
        for (double piece = 1; piece < pieces; ++piece) {
          _places.push_back({std::lerp(from.x, to.x, piece / pieces),
                             std::lerp(from.y, to.y, piece / pieces)});
        }
      }
      _places.push_back(to);
    }
    _move(_places);
    _sink.Part(VerticesOf(_places));
  }

  void End() { _sink.End(); }

 private:
  Sink& _sink;
  std::vector<Point>& _places;
  double _longest;
  Move _move;
};

template<typename Change>
void InBatches(std::vector<Point>& places, Change&& change) {
  constexpr size_t kBatch = 256;
  std::array<double, kBatch> xs;
  std::array<double, kBatch> ys;
  for (size_t from = 0; from < places.size(); from += kBatch) {
    const auto count = std::min(kBatch, places.size() - from);
    for (size_t at = 0; at != count; ++at) {
      xs[at] = places[from + at].x;
      ys[at] = places[from + at].y;
    }
    change(xs.data(), ys.data(), count);
    for (size_t at = 0; at != count; ++at) {
      places[from + at] = {xs[at], ys[at]};
    }
  }
}

}  // namespace

GlobeBuffer::Plane::Plane(const Spheroid& spheroid, const Point& center)
  : _projection{Projection::Make({
      .kind = ProjectionSpec::Kind::LambertAzimuthal,
      .datum = {.radius = spheroid.EquatorialRadius(),
                .flattening = spheroid.Flattening()},
      .radius = spheroid.EquatorialRadius(),
      .flattening = spheroid.Flattening(),
      .longitude = center.x,
      .latitude = center.y,
    })} {}

void GlobeBuffer::Plane::Draw(std::vector<Point>& places) const {
  InBatches(places, [&](double* xs, double* ys, size_t count) {
    _projection->FromLonLat(xs, ys, nullptr, count);
  });
}

void GlobeBuffer::Plane::Lift(std::vector<Point>& places) const {
  InBatches(places, [&](double* xs, double* ys, size_t count) {
    _projection->ToLonLat(xs, ys, nullptr, count);
  });
}

double GlobeBuffer::Straight(double reach) const noexcept {
  constexpr double kLeastGap = 1e-3;
  constexpr double kGapPerRadius = 1e-4;
  const auto gap = std::max(kLeastGap, std::abs(_radius) * kGapPerRadius);
  const auto globe = _spheroid->MeanRadius();
  const auto length = globe * std::sqrt(8 * gap / std::max(reach, gap));
  return std::min(length, kPieceMetres) / globe;
}

void GlobeBuffer::Split(const Run& run, double step) {
  for (auto at = run.first; at != run.first + run.size; ++at) {
    if (at != run.first) {
      const auto& from = _shape.At(at - 1);
      const auto& to = _shape.At(at);
      const auto pieces = std::ceil(from.Angle(to) / step);
      for (double piece = 1; piece < pieces; ++piece) {
        _line.push_back(DegreesOf(S2::Interpolate(from, to, piece / pieces)));
      }
    }
    _line.push_back(_shape.DegreesAt(at));
  }
}

void GlobeBuffer::Compute(const PlaneShape& shape, double radius,
                          const BufferStyle& style) {
  _buffer.Compute(shape, radius, style, _result);
}

template<typename Sink, typename Then>
void GlobeBuffer::AroundPoint(const Point& center, Sink& sink, Then then) {
  const Point origin{0, 0};
  _plane.Clear();
  _plane.Begin({GeometryType::POINT, VertexType::XY}, 1);
  _plane.Part(VerticesOf(std::span{&origin, 1}));
  Compute(_plane, _radius, _style);
  const auto from = _spheroid->At(center.x, center.y);
  constexpr auto kWhole = std::numeric_limits<double>::infinity();
  MovingSink onto{sink, _places, kWhole, [&](std::vector<Point>& places) {
                    for (auto& at : places) {
                      const auto length = std::hypot(at.x, at.y);
                      const GeodesicLine line{
                        *_spheroid, from, {at.x / length, at.y / length}};
                      const auto stop = line.At(length);
                      at = {stop.longitude, stop.latitude};
                    }
                    then(places);
                  }};
  _result.Write(onto, PartOrder::AreasLinesPoints);
}

void GlobeBuffer::DrawRun(const Plane& plane, const Run& run, double step) {
  _line.clear();
  if (run.role == Role::Point) {
    for (auto at = run.first; at != run.first + run.size; ++at) {
      _line.push_back(_shape.DegreesAt(at));
    }
  } else {
    Split(run, step);
  }
  plane.Draw(_line);
}

void GlobeBuffer::Small(const Point& center, double reach,
                        ShapeWriter& writer) {
  const Plane plane{*_spheroid, center};
  const auto step = Straight(reach);
  _plane.Clear();
  _shape.ForEachPart([&](std::span<const Run> runs) {
    const auto role = runs[0].role;
    _plane.Begin(
      {role == Role::Shell  ? GeometryType::POLYGON
       : role == Role::Line ? GeometryType::LINESTRING
                            : GeometryType::MULTIPOINT,
       VertexType::XY},
      role == Role::Point ? runs[0].size : static_cast<uint32_t>(runs.size()));
    for (const auto& run : runs) {
      DrawRun(plane, run, step);
      _plane.Part(VerticesOf(_line));
    }
  });
  Compute(_plane, InPlane(_radius), _style);
  WriteLifted(plane, step, writer);
}

double GlobeBuffer::InPlane(double radius) const noexcept {
  const auto globe = 2 * _spheroid->MeanRadius();
  return globe * std::sin(radius / globe);
}

void GlobeBuffer::WriteLifted(const Plane& plane, double step,
                              ShapeWriter& writer) {
  MovingSink sink{writer, _places, step * _spheroid->MeanRadius(),
                  [&](std::vector<Point>& places) { plane.Lift(places); }};
  _result.Write(sink, PartOrder::AreasLinesPoints);
}

void GlobeBuffer::AddArea(const Plane& plane, std::span<const Run> rings,
                          PlaneShape& into) {
  into.Begin({GeometryType::POLYGON, VertexType::XY},
             static_cast<uint32_t>(rings.size()));
  const auto step = Straight(kPieceMetres);
  for (const auto& ring : rings) {
    DrawRun(plane, ring, step);
    into.Part(VerticesOf(_line));
  }
}

void GlobeBuffer::AddPiece(const Plane& plane, std::span<const Point> line,
                           const BufferStyle& style, PlaneShape& into) {
  const Plane local{*_spheroid, line[line.size() / 2]};
  _places.assign(line.begin(), line.end());
  local.Draw(_places);
  _plane.Clear();
  _plane.Begin({GeometryType::LINESTRING, VertexType::XY}, 1);
  _plane.Part(VerticesOf(_places));
  const auto radius = InPlane(_radius);
  Compute(_plane, style.side == BufferSide::Both ? std::abs(radius) : radius,
          style);
  MovingSink sink{into, _places,
                  Straight(kPieceMetres) * _spheroid->MeanRadius(),
                  [&](std::vector<Point>& places) {
                    local.Lift(places);
                    plane.Draw(places);
                  }};
  _result.Write(sink, PartOrder::AreasLinesPoints);
}

void GlobeBuffer::AddBand(const Plane& plane, const Run& run,
                          PlaneShape& into) {
  _line.clear();
  Split(run, Straight(kPieceMetres));
  constexpr size_t kSmallestRing = 4;
  const bool closes = run.IsRing() || (run.size >= kSmallestRing &&
                                       _line.front() == _line.back());
  if (closes) {
    _line.push_back(_line[1]);
  }
  auto inner = _style;
  if (run.IsRing()) {
    inner.side = BufferSide::Both;
  }
  const bool is_flat = _style.cap == EndCap::Flat && !closes;
  inner.cap =
    _style.join == LineJoin::Round && !is_flat ? EndCap::Round : EndCap::Flat;
  const auto longest = 2 * kPieceMetres / _spheroid->MeanRadius();
  const auto last = _line.size() - 1;
  for (size_t from = 0; from < last;) {
    auto to = from + 1;
    auto length = PointAt(_line[from]).Angle(PointAt(_line[to]));
    while (to != last) {
      length += PointAt(_line[to]).Angle(PointAt(_line[to + 1]));
      if (length > longest) {
        break;
      }
      ++to;
    }
    const auto start = from == 0 ? from : from - 1;
    const auto end = to == last ? to : to + 1;
    const bool is_end = !closes && (from == 0 || to == last);
    auto style = inner;
    if (is_end) {
      style.cap = _style.cap;
    }
    AddPiece(plane, std::span{_line}.subspan(start, end + 1 - start), style,
             into);
    from = to;
  }
}

void GlobeBuffer::Large(const Point& center, ShapeWriter& writer) {
  const Plane plane{*_spheroid, center};
  _bodies.Clear();
  _bands.Clear();
  _cuts.Clear();
  const bool shrinks = _radius < 0;
  _shape.ForEachPart([&](std::span<const Run> runs) {
    const auto& first = runs[0];
    const bool is_area = first.role == Role::Shell;
    if (is_area) {
      AddArea(plane, runs, shrinks ? _bodies : _bands);
    } else if (!Grows(first.role)) {
      return;
    }
    if (first.role == Role::Point) {
      for (auto at = first.first; at != first.first + first.size; ++at) {
        AroundPoint(_shape.DegreesAt(at), _bands,
                    [&](std::vector<Point>& places) { plane.Draw(places); });
      }
    } else if (_radius != 0) {
      for (const auto& run : runs) {
        AddBand(plane, run, is_area && shrinks ? _cuts : _bands);
      }
    }
  });
  if (!_bodies.IsEmpty()) {
    const auto unite = [&](PlaneShape& shape) {
      Compute(shape, 0, _style);
      shape.Clear();
      _result.Write(shape, PartOrder::AreasLinesPoints);
    };
    unite(_cuts);
    unite(_bodies);
    _overlay.ComputePair(OverlayKind::Difference, _bodies, _cuts, -1, _result);
    _result.Write(_bands, PartOrder::AreasLinesPoints);
  }
  Compute(_bands, 0, _style);
  WriteLifted(plane, Straight(kPieceMetres), writer);
}

bool GlobeBuffer::Grows(Role role) const noexcept {
  return role == Role::Shell || _radius > 0 ||
         (role == Role::Line && _radius < 0 && _style.side != BufferSide::Both);
}

duckdb::string_t GlobeBuffer::Compute(const GeometryRow& row, double radius,
                                      const BufferStyle& style,
                                      const Spheroid& spheroid,
                                      ShapeWriter& writer) {
  _spheroid = &spheroid;
  _radius = radius;
  _style = style;
  _shape.Read(row);
  const auto quarter = std::numbers::pi / 2 * spheroid.MeanRadius();
  if (std::abs(radius) > quarter) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(_function,
                            " takes at most a quarter of the way around the "
                            "globe, ",
                            std::floor(quarter / 1000), " km"));
  }
  _result.Clear(/*has_z=*/false);
  if (!_shape.IsEmpty() &&
      (_shape.HasAreas() || radius > 0 || style.side != BufferSide::Both)) {
    if (_shape.IsPoint()) {
      AroundPoint(_shape.DegreesAt(0), writer, [](std::vector<Point>&) {});
    } else {
      const auto cap = GlobeCap::Around(_shape);
      const auto reach = cap.radius * spheroid.MeanRadius();
      if (reach <= kPieceMetres) {
        Small(DegreesOf(cap.center), reach, writer);
      } else {
        if (_shape.Contains(-cap.center)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG(_function, " doesn't take a geography around the globe"));
        }
        Large(DegreesOf(cap.center), writer);
      }
    }
  }
  if (_result.IsEmpty()) {
    writer.Empty({GeometryType::POLYGON, VertexType::XY});
  }
  return writer.Finish();
}

}  // namespace irs::geo
