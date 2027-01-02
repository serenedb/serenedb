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

#include "iresearch/utils/geo/vertex_snapper.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <optional>
#include <span>
#include <utility>

#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {
namespace {

constexpr double kRounding = 1 + 1e-12;

Point PlaceOf(const Columns::Values& vertex) noexcept {
  return {vertex[0], vertex[1]};
}

bool IsWithin(const Box& box, const Point& point, double reach) noexcept {
  return box.SquaredDistance({point, point}) <= reach * reach * kRounding;
}

}  // namespace

struct VertexSnapper::TargetSink {
  void Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
    into._targets_have_z = duckdb::HasZ(shape.vertex);
  }
  void Part(const Vertices& vertices) {
    for (duckdb::idx_t at = 0; at != vertices.size(); ++at) {
      if (!vertices.IsEmpty(at) &&
          into._known.insert({vertices.X(at), vertices.Y(at)}).second) {
        into._targets.push_back(Columns::At(vertices, at));
      }
    }
  }
  void End() noexcept {}

  VertexSnapper& into;
};

struct VertexSnapper::PartSink {
  void Begin(duckdb::GeometryShape shape, uint32_t parts) {
    is_point = duckdb::IsPointLike(shape.type);
    writer.Begin(shape, parts);
  }
  void Part(const Vertices& vertices) {
    if (vertices.size() == 0 || vertices.IsEmpty(0)) {
      writer.Part(vertices);
    } else if (is_point) {
      snapper.SnapPoints(vertices, writer);
    } else {
      snapper.SnapLine(vertices, writer);
    }
  }
  void End() { writer.End(); }

  VertexSnapper& snapper;
  ShapeWriter& writer;
  bool is_point = false;
};

void VertexSnapper::Read(const GeometryRow& reference) {
  _known.clear();
  _targets.clear();
  _by_east.clear();
  reference.Read(TargetSink{*this});
}

void VertexSnapper::Snap(const GeometryRow& row, double tolerance,
                         ShapeWriter& writer) {
  _tolerance = tolerance > 0 ? tolerance : 0;
  row.Read(PartSink{*this, writer});
}

void VertexSnapper::MoveTo(const Columns::Values& target,
                           Columns::Values& vertex) const noexcept {
  vertex[0] = target[0];
  vertex[1] = target[1];
  if (_targets_have_z) {
    vertex[2] = target[2];
  }
}

void VertexSnapper::SnapPoints(const Vertices& points, ShapeWriter& writer) {
  if (_by_east.empty()) {
    _by_east.reserve(_targets.size());
    for (uint32_t target = 0; target != _targets.size(); ++target) {
      if (const auto x = _targets[target][0]; !std::isnan(x)) {
        _by_east.push_back({x, target});
      }
    }
    ordering::UnstableSort(std::span{_by_east}, [](const ByEast& left,
                                                   const ByEast& right) {
      return left.x != right.x ? left.x < right.x : left.target < right.target;
    });
  }
  const auto reach = _tolerance * kRounding;
  const auto squared = _tolerance * _tolerance;
  _snapped.Clear();
  for (duckdb::idx_t at = 0; at != points.size(); ++at) {
    auto vertex = Columns::At(points, at);
    for (size_t next = 0; next != _targets.size();) {
      const auto place = PlaceOf(vertex);
      auto nearest = _targets.size();
      for (auto near = absl::c_lower_bound(_by_east, place.x,
                                           [&](const ByEast& target, double x) {
                                             return x - target.x > reach;
                                           });
           near != _by_east.end() && near->x - place.x <= reach; ++near) {
        if (near->target >= next && near->target < nearest &&
            SquaredGap(PlaceOf(_targets[near->target]), place) < squared) {
          nearest = near->target;
        }
      }
      if (nearest == _targets.size()) {
        break;
      }
      MoveTo(_targets[nearest], vertex);
      next = nearest + 1;
    }
    _snapped.Add(vertex);
  }
  writer.Part(_snapped.View());
}

void VertexSnapper::SnapLine(const Vertices& line, ShapeWriter& writer) {
  _box = Box::Nothing();
  for (duckdb::idx_t at = 0; at != line.size(); ++at) {
    _box.Add(Point{line.X(at), line.Y(at)});
  }
  if (absl::c_none_of(_targets, [&](const Columns::Values& target) {
        return MayReach(PlaceOf(target));
      })) {
    writer.Part(line);
    return;
  }
  Cut(line);
  for (const auto& target : _targets) {
    MoveNearestVertex(target);
  }
  for (const auto& target : _targets) {
    BendNearestEdge(target);
  }
  _snapped.Clear();
  _snapped.Add(At({}));
  for (const auto& piece : _pieces) {
    for (const auto& vertex : std::span{piece.vertices}.subspan(1)) {
      _snapped.Add(vertex);
    }
  }
  writer.Part(_snapped.View());
}

void VertexSnapper::Cut(const Vertices& line) {
  constexpr size_t kFewest = 32;
  const auto edges = std::max<size_t>(line.size(), 2) - 1;
  _piece_size =
    std::max(kFewest, static_cast<size_t>(std::sqrt(double(edges))));
  _pieces.resize((edges + _piece_size - 1) / _piece_size);
  size_t first = 0;
  for (auto& piece : _pieces) {
    piece.vertices.clear();
    piece.box = Box::Nothing();
    const auto last = std::min<size_t>(first + _piece_size, line.size() - 1);
    for (auto at = first; at <= last; ++at) {
      piece.Add(Columns::At(line, at));
    }
    first = last;
  }
  _on_line = PlaceOf(At({}));
  _is_closed = line.size() > 1 && PlaceOf(At(LastVertex())) == _on_line;
}

bool VertexSnapper::MayReach(const Point& target) const noexcept {
  return IsWithin(_box, target, _tolerance);
}

double VertexSnapper::ReachOf(const Point& target) const noexcept {
  return std::min(_tolerance, GapBetween(target, _on_line));
}

void VertexSnapper::MoveNearestVertex(const Columns::Values& target) {
  const auto place = PlaceOf(target);
  if (!MayReach(place)) {
    return;
  }
  const auto reach = ReachOf(place);
  auto least = _tolerance * _tolerance;
  std::optional<Place> nearest;
  for (size_t piece = 0; piece != _pieces.size(); ++piece) {
    if (!IsWithin(_pieces[piece].box, place, reach)) {
      continue;
    }
    const auto& vertices = _pieces[piece].vertices;
    const bool ends_ring = _is_closed && piece + 1 == _pieces.size();
    for (size_t at = 0; at != vertices.size() - ends_ring; ++at) {
      const auto gap = SquaredGap(place, PlaceOf(vertices[at]));
      if (gap == 0) {
        return;
      }
      if (gap < least) {
        least = gap;
        nearest = {piece, at};
      }
    }
  }
  if (!nearest) {
    return;
  }
  auto vertex = At(*nearest);
  MoveTo(target, vertex);
  Replace(*nearest, vertex);
}

void VertexSnapper::Replace(const Place& place, const Columns::Values& vertex) {
  const auto put = [&](const Place& own) {
    auto& piece = _pieces[own.piece];
    piece.vertices[own.at] = vertex;
    piece.box.Add(PlaceOf(vertex));
  };
  put(place);
  const auto last = LastVertex();
  if (place.at == 0 && place.piece != 0) {
    put({place.piece - 1, _pieces[place.piece - 1].vertices.size() - 1});
  } else if (place.at + 1 == _pieces[place.piece].vertices.size() &&
             place.piece != last.piece) {
    put({place.piece + 1, 0});
  }
  if (_is_closed && place == Place{}) {
    put(last);
  }
  _on_line = PlaceOf(vertex);
  _box.Add(_on_line);
}

void VertexSnapper::BendNearestEdge(const Columns::Values& target) {
  const auto place = PlaceOf(target);
  if (!MayReach(place)) {
    return;
  }
  const auto reach = ReachOf(place);
  auto least = _tolerance;
  std::optional<Place> nearest;
  for (size_t piece = 0; piece != _pieces.size(); ++piece) {
    if (!IsWithin(_pieces[piece].box, place, reach)) {
      continue;
    }
    const auto& vertices = _pieces[piece].vertices;
    for (size_t at = 0; at + 1 < vertices.size(); ++at) {
      const auto from = PlaceOf(vertices[at]);
      const auto to = PlaceOf(vertices[at + 1]);
      if (from == place || to == place) {
        return;
      }
      if (const auto gap = EdgeFoot{place, from, to}.Gap(); gap < least) {
        least = gap;
        nearest = {piece, at};
      }
    }
  }
  if (nearest) {
    Insert(target, *nearest);
  }
}

void VertexSnapper::Insert(const Columns::Values& target, const Place& edge) {
  const auto place = PlaceOf(target);
  const auto next = [](const Place& vertex) {
    return Place{vertex.piece, vertex.at + 1};
  };
  const auto& from = At(edge);
  const auto& to = At(next(edge));
  const auto part = EdgeFoot{place, PlaceOf(from), PlaceOf(to)}.Part();
  auto added = from;
  for (const auto axis : {2, 3}) {
    added[axis] = std::lerp(from[axis], to[axis], part);
  }
  MoveTo(target, added);
  if (part > 0 && part < 1) {
    Put(next(edge), added);
    return;
  }
  const auto last = LastVertex();
  const Place last_edge{last.piece, last.at - 1};
  const bool is_start = part == 0 && edge == Place{};
  const bool is_end = part > 0 && edge == last_edge;
  if ((is_start || is_end) && !_is_closed) {
    Put(is_start ? Place{} : next(last), added);
    return;
  }
  const auto before = [&] -> Place {
    if (part > 0) {
      return edge;
    }
    if (is_start) {
      return last_edge;
    }
    return edge.at != 0 ? Place{edge.piece, edge.at - 1}
                        : Place{edge.piece - 1,
                                _pieces[edge.piece - 1].vertices.size() - 2};
  }();
  const auto after = [&] -> Place {
    if (part == 0) {
      return edge;
    }
    if (is_end) {
      return {};
    }
    return edge.at + 2 != _pieces[edge.piece].vertices.size()
             ? next(edge)
             : Place{edge.piece + 1, 0};
  }();
  const auto corner = PlaceOf(At(after));
  const bool comes_after =
    EdgeFoot{corner, PlaceOf(At(before)), place}.Gap() <=
    EdgeFoot{corner, place, PlaceOf(At(next(after)))}.Gap();
  if (!is_start && !is_end) {
    Put(next(comes_after ? after : before), added);
  } else if (comes_after) {
    Put(next(last), added);
    _pieces.front().vertices.front() = added;
    _pieces.front().box.Add(place);
  } else {
    _pieces.back().vertices.back() = added;
    _pieces.back().box.Add(place);
    Put({}, added);
  }
}

void VertexSnapper::Put(const Place& place, const Columns::Values& vertex) {
  auto& piece = _pieces[place.piece];
  piece.vertices.insert(piece.vertices.begin() + place.at, vertex);
  _on_line = PlaceOf(vertex);
  piece.box.Add(_on_line);
  _box.Add(_on_line);
  if (piece.vertices.size() <= 2 * _piece_size) {
    return;
  }
  Piece first;
  Piece second;
  for (size_t at = 0; at != piece.vertices.size(); ++at) {
    if (at <= _piece_size) {
      first.Add(piece.vertices[at]);
    }
    if (at >= _piece_size) {
      second.Add(piece.vertices[at]);
    }
  }
  piece = std::move(first);
  _pieces.insert(_pieces.begin() + place.piece + 1, std::move(second));
}

}  // namespace irs::geo
