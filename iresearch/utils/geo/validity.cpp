////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2021 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/validity.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <utility>

namespace irs::geo {
namespace {

template<typename OnElement>
class Elements {
 public:
  Elements(PlaneShape& shape, OnElement& on_element)
    : _shape{shape}, _on_element{on_element} {}

  void Begin(duckdb::GeometryShape shape, uint32_t parts) {
    if (shape.type == duckdb::GeometryType::GEOMETRYCOLLECTION) {
      return;
    }
    if (_open++ == 0) {
      _shape.Clear();
    }
    _shape.Begin(shape, parts);
  }

  void Part(const Vertices& vertices) { _shape.Part(vertices); }

  void End() {
    if (_open != 0 && --_open == 0 && !_done && !_shape.IsEmpty()) {
      _done = !_on_element(std::as_const(_shape));
    }
  }

 private:
  PlaneShape& _shape;
  OnElement& _on_element;
  uint32_t _open = 0;
  bool _done = false;
};

template<typename OnElement>
void ForEachElement(const GeometryRow& row, OnElement&& on_element) {
  PlaneShape shape;
  Elements elements{shape, on_element};
  row.Read(elements);
}

struct Corner {
  Point before;
  Point after;
};

Corner CornerAt(const PlaneShape& shape, const Run& run, uint32_t edge,
                const Point& at) noexcept {
  const auto last = run.first + run.size - 1;
  if (at == shape.At(edge)) {
    return {shape.At(edge == run.first ? last - 1 : edge - 1),
            shape.At(edge + 1)};
  }
  if (at == shape.At(edge + 1)) {
    return {shape.At(edge),
            shape.At(edge + 1 == last ? run.first + 1 : edge + 2)};
  }
  return {shape.At(edge), shape.At(edge + 1)};
}

bool AreNeighbours(const Run& run, uint32_t left, uint32_t right) noexcept {
  const auto [first, second] = std::minmax(left, right);
  return second == first + 1 ||
         (first == run.first && second + 2 == run.first + run.size);
}

bool IsInRing(const PlaneShape& shape, const Run& inner, const Run& outer,
              Location location) {
  if (location != Location::Boundary) {
    return location == Location::Interior;
  }
  const auto at = shape.At(inner.first);
  for (auto edge = outer.first; edge != outer.first + outer.size - 1; ++edge) {
    const auto from = shape.At(edge);
    const auto to = shape.At(edge + 1);
    if (Side(from, to, at) != 0 || !Box::Of(from, to).Covers(at)) {
      continue;
    }
    auto [before, after] = CornerAt(shape, outer, edge, at);
    const auto ring = static_cast<uint32_t>(&outer - shape.Runs().data());
    if (shape.IsCounterClockwise(ring)) {
      std::swap(before, after);
    }
    return IsOnRight(at, before, after, shape.At(inner.first + 1));
  }
  return false;
}

Location LocateInRing(const PlaneShape& shape, const Run& ring,
                      const Point& point) noexcept {
  const auto crossings = CrossPath(
    {shape.Xs() + ring.first, shape.Ys() + ring.first, ring.size}, point);
  if (crossings.on_edge) {
    return Location::Boundary;
  }
  return crossings.odd ? Location::Interior : Location::Exterior;
}

class NotFiniteFinder {
 public:
  explicit NotFiniteFinder(Point& at) noexcept : _at{at} {}

  void Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
    _is_point = shape.type == duckdb::GeometryType::POINT ||
                shape.type == duckdb::GeometryType::MULTIPOINT;
  }
  void Part(const Vertices& vertices) noexcept {
    for (duckdb::idx_t at = 0; !_found && at != vertices.size(); ++at) {
      const Point point{vertices.X(at), vertices.Y(at)};
      if (!point.IsFinite() && !(_is_point && vertices.IsEmpty(at))) {
        _at = point;
        _found = true;
      }
    }
  }
  void End() noexcept {}

 private:
  Point& _at;
  bool _is_point = false;
  bool _found = false;
};

}  // namespace

std::optional<FlawAt> Validity::CheckVertices(const PlaneShape& shape) const {
  const bool is_finite = shape.IsFinite();
  for (const auto& run : shape.Runs()) {
    if (!is_finite) {
      for (auto at = run.first; at != run.first + run.size; ++at) {
        if (const auto point = shape.At(at); !point.IsFinite()) {
          return FlawAt{Flaw::NotFinite, point};
        }
      }
    }
    const bool is_short =
      run.IsRing()
        ? run.size < 4
        : run.role == Role::Line &&
            shape.At(run.first) == shape.At(run.first + 1) && run.size == 2;
    if (is_short) {
      return FlawAt{Flaw::TooFewPoints, shape.At(run.first)};
    }
  }
  return std::nullopt;
}

std::optional<Flaw> Validity::Meet(const PlaneShape& shape, const EdgeAt& left,
                                   const EdgeAt& right, Point& at) {
  const auto to = shape.At(left.edge + 1);
  const auto other_to = shape.At(right.edge + 1);
  const auto meeting =
    MeetingOf(shape.At(left.edge), to, shape.At(right.edge), other_to);
  if (meeting.count == 0) {
    return std::nullopt;
  }
  at = meeting.points[0];
  if (meeting.proper || meeting.count == 2) {
    return Flaw::SelfIntersection;
  }
  const bool is_same = left.run == right.run;
  if (is_same && !_allows_inverted) {
    return Flaw::RingSelfIntersection;
  }
  if (at == to || at == other_to) {
    return std::nullopt;
  }
  const auto& run = shape.Runs()[left.run];
  const auto& other = shape.Runs()[right.run];
  const auto own = CornerAt(shape, run, left.edge, at);
  const auto others = CornerAt(shape, other, right.edge, at);
  if (CrossAt(at, own.before, own.after, others.before, others.after)) {
    return Flaw::SelfIntersection;
  }
  if (is_same) {
    const bool area_on_right =
      (run.role == Role::Shell) != shape.IsCounterClockwise(left.run);
    if (IsOnRight(at, own.before, own.after, others.before) == area_on_right) {
      _inner_touch = at;
    }
  } else if (run.element == other.element) {
    _touches.push_back({run.element, at, left.run});
    _touches.push_back({run.element, at, right.run});
  }
  return std::nullopt;
}

std::optional<FlawAt> Validity::CheckEdges(const PlaneShape& shape) {
  std::optional<FirstFlaw> first;
  const auto add = [&](const FirstFlaw& found) {
    if (!first || std::tie(found.edge, found.other) <
                    std::tie(first->edge, first->other)) {
      first = found;
    }
    return _needs_place;
  };
  for (const auto& run : shape.Runs()) {
    const auto last = run.first + run.size - 1;
    for (auto edge = run.first; edge != last; ++edge) {
      const auto next = edge + 1 == last ? run.first : edge + 1;
      const auto from = shape.At(edge);
      const auto at = shape.At(next);
      const auto to = shape.At(next + 1);
      const bool turns_back =
        (from.x - at.x) * (to.x - at.x) + (from.y - at.y) * (to.y - at.y) > 0;
      if (turns_back && Side(from, at, to) == 0 &&
          !add({{Flaw::SelfIntersection, at},
                std::min(edge, next),
                std::max(edge, next)})) {
        return first->flaw;
      }
    }
  }
  _pairs.Fill(shape.Xs(), shape.Ys(), shape.VertexCount());
  _pairs.ForEach(shape.Tree(), 0, [&](const EdgeAt& left, const EdgeAt& right) {
    if (left.run == right.run &&
        AreNeighbours(shape.Runs()[left.run], left.edge, right.edge)) {
      return true;
    }
    Point at;
    const auto flaw = Meet(shape, left, right, at);
    return !flaw || add({{*flaw, at},
                         std::min(left.edge, right.edge),
                         std::max(left.edge, right.edge)});
  });
  return first ? std::optional{first->flaw} : std::nullopt;
}

std::optional<FlawAt> Validity::CheckHoles(const PlaneShape& shape) {
  std::optional<FlawAt> flaw;
  ForEachPolygon(shape.Runs(), [&](std::span<const Run> rings) {
    const auto& shell = rings[0];
    AreaLocator locator;
    for (const auto& hole : rings.subspan(1)) {
      const auto at = shape.At(hole.first);
      if (!shell.box.Covers(hole.box) ||
          !IsInRing(
            shape, hole, shell,
            locator
              .Locate(rings.first(1), shape.Xs(), shape.Ys(), shell.box, at)
              .Merged())) {
        flaw = {Flaw::HoleOutsideShell, at};
        return false;
      }
    }
    return true;
  });
  if (flaw) {
    return flaw;
  }
  ForEachPolygon(shape.Runs(), [&](std::span<const Run> rings) {
    if (rings.size() < 3) {
      return true;
    }
    _tree.Clear();
    for (uint32_t at = 1; at != rings.size(); ++at) {
      _tree.Add(at, rings[at].box);
    }
    _tree.Finish();
    std::optional<uint32_t> nested;
    const auto check = [&](uint32_t inner, uint32_t outer) {
      if ((!nested || inner < *nested) &&
          rings[outer].box.Covers(rings[inner].box) &&
          IsInRing(
            shape, rings[inner], rings[outer],
            LocateInRing(shape, rings[outer], shape.At(rings[inner].first)))) {
        nested = inner;
      }
    };
    EdgeTree::Join(
      _tree, _tree, _open,
      [](const Box& left, const Box& right) { return left.Meets(right); },
      [&](const EdgeTree::Leaf& left, const EdgeTree::Leaf& right) {
        if (left.run != right.run) {
          check(left.run, right.run);
          check(right.run, left.run);
        }
        return !nested || _needs_place;
      });
    if (nested) {
      flaw = {Flaw::NestedHoles, shape.At(rings[*nested].first)};
    }
    return !flaw;
  });
  return flaw;
}

std::optional<FlawAt> Validity::CheckShells(const PlaneShape& shape) {
  std::vector<std::span<const Run>> polygons;
  ForEachPolygon(shape.Runs(), [&](std::span<const Run> rings) {
    polygons.push_back(rings);
    return true;
  });
  if (polygons.size() < 2) {
    return std::nullopt;
  }
  _tree.Clear();
  for (uint32_t at = 0; at != polygons.size(); ++at) {
    _tree.Add(at, polygons[at][0].box);
  }
  _tree.Finish();
  std::vector<AreaLocator> locators(polygons.size());
  std::optional<uint32_t> nested;
  Point place;
  const auto check = [&](uint32_t inner, uint32_t outer) {
    const auto& shell = polygons[inner][0];
    const auto rings = polygons[outer];
    if ((nested && inner >= *nested) || !rings[0].box.Covers(shell.box)) {
      return;
    }
    for (const auto vertex : {shell.first, shell.first + 1}) {
      const auto at = shape.At(vertex);
      const auto location =
        locators[outer]
          .Locate(rings, shape.Xs(), shape.Ys(), rings[0].box, at)
          .Merged();
      if (location == Location::Exterior) {
        return;
      }
      if (location == Location::Interior) {
        nested = inner;
        place = at;
        return;
      }
    }
    const auto at = shape.At(shell.first);
    const auto holds = [&](const Run& ring) {
      return ring.box.Covers(shell.box) &&
             IsInRing(shape, shell, ring, LocateInRing(shape, ring, at));
    };
    if (holds(rings[0]) && absl::c_none_of(rings.subspan(1), holds)) {
      nested = inner;
      place = at;
    }
  };
  EdgeTree::Join(
    _tree, _tree, _open,
    [](const Box& left, const Box& right) { return left.Meets(right); },
    [&](const EdgeTree::Leaf& left, const EdgeTree::Leaf& right) {
      if (left.run != right.run) {
        check(left.run, right.run);
        check(right.run, left.run);
      }
      return !nested || _needs_place;
    });
  return nested ? std::optional{FlawAt{Flaw::NestedShells, place}}
                : std::nullopt;
}

std::optional<FlawAt> Validity::CheckInterior() {
  if (_inner_touch) {
    return FlawAt{Flaw::DisconnectedInterior, *_inner_touch};
  }
  absl::c_sort(_touches);
  _touches.erase(std::unique(_touches.begin(), _touches.end()), _touches.end());
  containers::FlatHashMap<uint32_t, uint32_t> nodes;
  _joined.clear();
  const auto add = [&] {
    _joined.push_back(static_cast<uint32_t>(_joined.size()));
    return _joined.back();
  };
  const auto root_of = [&](uint32_t node) {
    while (_joined[node] != node) {
      node = _joined[node] = _joined[_joined[node]];
    }
    return node;
  };
  uint32_t place = 0;
  for (size_t at = 0; at != _touches.size(); ++at) {
    const auto& touch = _touches[at];
    if (at == 0 || _touches[at - 1].element != touch.element ||
        _touches[at - 1].at != touch.at) {
      place = add();
    }
    const auto [ring, added] = nodes.try_emplace(touch.run, 0);
    if (added) {
      ring->second = add();
    }
    const auto left = root_of(ring->second);
    const auto right = root_of(place);
    if (left == right) {
      return FlawAt{Flaw::DisconnectedInterior, touch.at};
    }
    _joined[left] = right;
  }
  return std::nullopt;
}

std::optional<FlawAt> Validity::Check(const PlaneShape& shape) {
  if (auto flaw = CheckVertices(shape); flaw || !shape.HasAreas()) {
    return flaw;
  }
  _touches.clear();
  _inner_touch.reset();
  if (auto flaw = CheckEdges(shape)) {
    return flaw;
  }
  if (auto flaw = CheckHoles(shape)) {
    return flaw;
  }
  if (auto flaw = CheckShells(shape)) {
    return flaw;
  }
  return CheckInterior();
}

bool Validity::IsValid(const GeometryRow& row, bool allows_inverted) {
  _allows_inverted = allows_inverted;
  _needs_place = false;
  bool is_valid = true;
  ForEachElement(row, [&](const PlaneShape& shape) {
    is_valid = !Check(shape);
    return is_valid;
  });
  return is_valid;
}

bool IsSmallRingValid(const Vertices& ring) noexcept {
  SDB_ASSERT(ring.size() <= kFewVertices);
  const auto at = [&](duckdb::idx_t vertex) {
    return Point{ring.X(vertex), ring.Y(vertex)};
  };
  const auto edges = ring.size() - 1;
  if (ring.size() < 4 || at(0) != at(edges)) {
    return false;
  }
  for (duckdb::idx_t edge = 0; edge != edges; ++edge) {
    const auto from = at(edge);
    const auto to = at(edge + 1);
    const auto next = at(edge + 1 == edges ? 1 : edge + 2);
    if (Side(from, to, next) == 0 && !((to.x - from.x) * (next.x - to.x) +
                                         (to.y - from.y) * (next.y - to.y) >
                                       0)) {
      return false;
    }
    const auto last = edge == 0 ? edges - 1 : edges;
    for (auto other = edge + 2; other < last; ++other) {
      if (EdgesMeet(from, to, at(other), at(other + 1))) {
        return false;
      }
    }
  }
  return true;
}

bool Validity::IsValidRing(const Vertices& ring) {
  if (ring.size() <= kFewVertices) {
    return IsSmallRingValid(ring);
  }
  _allows_inverted = false;
  _needs_place = false;
  PlaneShape shape;
  shape.Begin({duckdb::GeometryType::POLYGON, duckdb::VertexType::XY}, 1);
  shape.Part(ring);
  shape.End();
  return !Check(shape);
}

std::optional<FlawAt> Validity::FindFlaw(const GeometryRow& row,
                                         bool allows_inverted) {
  _allows_inverted = allows_inverted;
  _needs_place = true;
  std::optional<FlawAt> flaw;
  ForEachElement(row, [&](const PlaneShape& shape) {
    flaw = Check(shape);
    return !flaw;
  });
  if (flaw && flaw->flaw == Flaw::NotFinite) {
    row.Read(NotFiniteFinder{flaw->at});
  }
  return flaw;
}

bool Validity::IsSimple(const PlaneShape& shape) {
  if (shape.HasPoints()) {
    _points.clear();
    for (uint32_t at = 0; at != shape.VertexCount(); ++at) {
      _points.push_back(shape.At(at));
    }
    absl::c_sort(_points, [](const Point& left, const Point& right) {
      return left < right;
    });
    return absl::c_adjacent_find(_points) == _points.end();
  }
  bool is_simple = true;
  _pairs.Fill(shape.Xs(), shape.Ys(), shape.VertexCount());
  _pairs.ForEach(shape.Tree(), 0, [&](const EdgeAt& left, const EdgeAt& right) {
    const bool is_same = left.run == right.run;
    if (!is_same && shape.HasAreas()) {
      return true;
    }
    const auto from = shape.At(left.edge);
    const auto to = shape.At(left.edge + 1);
    const auto other_from = shape.At(right.edge);
    const auto other_to = shape.At(right.edge + 1);
    const auto meeting = MeetingOf(from, to, other_from, other_to);
    if (meeting.count == 0) {
      return true;
    }
    const auto& at = meeting.points[0];
    const auto is_end = [&](const EdgeAt& edge, const Point& start) {
      const auto& run = shape.Runs()[edge.run];
      return at == start ? edge.edge == run.first
                         : at == shape.At(edge.edge + 1) &&
                             edge.edge + 2 == run.first + run.size;
    };
    const auto is_closed = [&](const EdgeAt& edge) {
      const auto& run = shape.Runs()[edge.run];
      return shape.At(run.first) == shape.At(run.first + run.size - 1);
    };
    const bool touches_ends =
      (at == from || at == to) && (at == other_from || at == other_to);
    const auto gap =
      left.edge < right.edge ? right.edge - left.edge : left.edge - right.edge;
    is_simple = !meeting.proper && meeting.count == 1 && touches_ends &&
                ((is_same && gap <= 1) ||
                 (is_end(left, from) && is_end(right, other_from) &&
                  (is_same || (!is_closed(left) && !is_closed(right)))));
    return is_simple;
  });
  return is_simple;
}

bool Validity::IsSimple(const GeometryRow& row) {
  bool is_simple = true;
  ForEachElement(row, [&](const PlaneShape& shape) {
    is_simple = IsSimple(shape);
    return is_simple;
  });
  return is_simple;
}

}  // namespace irs::geo
