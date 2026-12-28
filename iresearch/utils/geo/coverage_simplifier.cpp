////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2022-2023 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/coverage_simplifier.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cmath>

namespace irs::geo {

void CoverageSimplifier::FindNodes() {
  constexpr uint32_t kManyRings = 3;
  constexpr uint32_t kManyBorders = 3;
  const auto& shape = _coverage->Shape();
  const auto points = _coverage->Points().size();
  std::vector<uint32_t> rings(points, 0);
  for (const auto& run : shape.Runs()) {
    for (auto vertex = run.first; vertex + 1 != run.first + run.size;
         ++vertex) {
      ++rings[_coverage->IdOf(vertex)];
    }
  }
  _is_border.assign(shape.VertexCount(), 0);
  std::vector<uint32_t> borders(points, 0);
  const auto sides = _coverage->Sides();
  for (size_t at = 0; at != sides.size();) {
    auto end = at;
    while (end != sides.size() && sides[end].Key() == sides[at].Key()) {
      ++end;
    }
    if ((end - at) % 2 != 0) {
      ++borders[sides[at].from];
      ++borders[sides[at].to];
      for (auto side = at; side != end; ++side) {
        _is_border[sides[side].vertex] = 1;
      }
    }
    at = end;
  }
  _is_node.resize(points);
  for (size_t at = 0; at != points; ++at) {
    _is_node[at] = rings[at] >= kManyRings || borders[at] >= kManyBorders;
  }
  for (const auto& run : shape.Runs()) {
    auto before = _is_border[run.first + run.size - 2];
    for (auto vertex = run.first; vertex + 1 != run.first + run.size;
         ++vertex) {
      if (_is_border[vertex] != before) {
        _is_node[_coverage->IdOf(vertex)] = 1;
      }
      before = _is_border[vertex];
    }
  }
}

uint32_t CoverageSimplifier::LargestShell(uint32_t row) const {
  const auto runs = _coverage->RunsOf(row);
  const auto first = _coverage->FirstRun(row);
  const auto& shape = _coverage->Shape();
  uint32_t largest = 0;
  double most = -1;
  ForEachPolygon(runs, [&](std::span<const Run> polygon) {
    double area = 0;
    for (const auto& run : polygon) {
      double ring = 0;
      const auto start = shape.At(run.first);
      for (auto vertex = run.first + 1; vertex + 1 < run.first + run.size;
           ++vertex) {
        const auto from = shape.At(vertex);
        const auto to = shape.At(vertex + 1);
        ring += (from.x - start.x) * (to.y - start.y) -
                (to.x - start.x) * (from.y - start.y);
      }
      area += run.role == Role::Hole ? -std::abs(ring) : std::abs(ring);
    }
    if (area > most) {
      most = area;
      largest = first + static_cast<uint32_t>(polygon.data() - runs.data());
    }
    return true;
  });
  return largest;
}

uint64_t CoverageSimplifier::KeyOf(std::span<const uint32_t> ids) {
  const auto key = [](uint32_t end, uint32_t next) {
    return (uint64_t{end} << 32) | next;
  };
  if (ids.front() != ids.back()) {
    return ids.front() < ids.back() ? key(ids.front(), ids[1])
                                    : key(ids.back(), ids[ids.size() - 2]);
  }
  const auto count = ids.size() - 1;
  const auto most =
    static_cast<size_t>(absl::c_max_element(ids.first(count)) - ids.begin());
  return key(ids[most],
             std::min(ids[most + 1], ids[(most + count - 1) % count]));
}

void CoverageSimplifier::AddUse(std::span<const uint32_t> ids, bool is_free,
                                bool is_primary) {
  const auto [found, is_new] =
    _edge_of.try_emplace(KeyOf(ids), static_cast<uint32_t>(_edges.size()));
  if (is_new) {
    const auto size = static_cast<uint32_t>(ids.size());
    _edges.push_back({
      .first = static_cast<uint32_t>(_ids.size()),
      .size = size,
      .left = size,
      .is_free = is_free,
      .is_loop = ids.front() == ids.back(),
      .is_primary = is_primary,
    });
    _ids.insert(_ids.end(), ids.begin(), ids.end());
  }
  auto& edge = _edges[found->second];
  edge.is_primary |= is_primary;
  ++edge.rings;
  _uses.push_back({found->second, _ids[edge.first] == ids[0] &&
                                    _ids[edge.first + 1] == ids[1]});
}

void CoverageSimplifier::CutRing(uint32_t run, bool is_primary) {
  const auto& ring = _coverage->Shape().Runs()[run];
  const auto count = ring.size - 1;
  _ring.clear();
  for (uint32_t at = 0; at != count; ++at) {
    _ring.push_back(_coverage->IdOf(ring.first + at));
  }
  const auto start = static_cast<uint32_t>(
    absl::c_find_if(_ring, [&](uint32_t id) { return _is_node[id] != 0; }) -
    _ring.begin());
  if (start == count) {
    _ring.push_back(_ring.front());
    AddUse(_ring, /*is_free=*/true, is_primary);
    return;
  }
  _chain.assign(1, _ring[start]);
  for (uint32_t step = 1; step <= count; ++step) {
    const auto id = _ring[(start + step) % count];
    _chain.push_back(id);
    if (_is_node[id] != 0) {
      const bool is_loop = step == count && _chain.size() == count + 1;
      AddUse(_chain, /*is_free=*/false, !is_loop || is_primary);
      _chain.assign(1, id);
    }
  }
}

double CoverageSimplifier::AreaOf(const Edge& edge) const noexcept {
  const auto start = At(edge.first);
  double area = 0;
  for (auto place = edge.first + 1; place < edge.Last(); ++place) {
    const auto from = At(place);
    const auto to = At(place + 1);
    area += (from.x - start.x) * (to.y - start.y) -
            (to.x - start.x) * (from.y - start.y);
  }
  return std::abs(area) / 2;
}

void CoverageSimplifier::Link(const Edge& edge) noexcept {
  const auto last = edge.is_loop ? edge.Last() - 1 : edge.Last();
  for (auto place = edge.first; place <= last; ++place) {
    _before[place] = place == edge.first ? last : place - 1;
    _after[place] = place == last ? edge.first : place + 1;
  }
}

void CoverageSimplifier::Offer(const Edge& edge, uint32_t place, double most) {
  if (!edge.is_free && (place == edge.first || place == edge.Last())) {
    return;
  }
  const auto before = _before[place];
  const auto after = _after[place];
  const auto from = At(before);
  const auto at = At(place);
  const auto to = At(after);
  const auto area = std::abs((at.x - from.x) * (to.y - from.y) -
                             (at.y - from.y) * (to.x - from.x)) /
                    2;
  if (area <= most) {
    _queue.push_back({area, place, before, after});
    absl::c_push_heap(_queue);
  }
}

bool CoverageSimplifier::CanDrop(const Corner& corner) {
  const std::array ids{_ids[corner.before], _ids[corner.place],
                       _ids[corner.after]};
  if (_flat.contains(Coverage::KeyOf(ids[0], ids[2]))) {
    return false;
  }
  const auto from = At(corner.before);
  const auto at = At(corner.place);
  const auto to = At(corner.after);
  auto box = Box::Of(from, to);
  box.Add(at);
  bool holds = false;
  _tree.ForEachLeaf(
    _open, [&](const Box& other) { return !holds && box.Meets(other); },
    [&](const EdgeTree::Leaf& leaf) {
      if (_dropped[leaf.run] != 0 ||
          absl::c_linear_search(ids, _ids[leaf.run])) {
        return;
      }
      const auto point = At(leaf.run);
      const auto [least, most] = std::minmax(
        {Side(from, at, point), Side(at, to, point), Side(to, from, point)});
      holds = holds || least * most >= 0;
    });
  return !holds;
}

void CoverageSimplifier::CountFlat(const Edge& edge) {
  if (!edge.is_loop && edge.left == 2) {
    ++_flat[Coverage::KeyOf(_ids[edge.first], _ids[edge.Last()])];
  }
}

void CoverageSimplifier::Reduce(uint32_t at, double tolerance) {
  constexpr uint32_t kSmallestRing = 4;
  constexpr uint32_t kSmallestLine = 2;
  auto& edge = _edges[at];
  const auto most = tolerance * tolerance;
  const auto vertices = edge.is_loop ? edge.size - 1 : edge.size;
  const auto fewest = edge.is_loop ? kSmallestRing : kSmallestLine;
  _queue.clear();
  for (auto place = edge.first; place != edge.first + vertices; ++place) {
    Offer(edge, place, most);
  }
  for (auto left = vertices; left > fewest && !_queue.empty();) {
    absl::c_pop_heap(_queue);
    const auto corner = _queue.back();
    _queue.pop_back();
    if (_before[corner.place] != corner.before ||
        _after[corner.place] != corner.after || !CanDrop(corner)) {
      continue;
    }
    _dropped[corner.place] = 1;
    _after[corner.before] = corner.after;
    _before[corner.after] = corner.before;
    --left;
    edge.left = left;
    Offer(edge, corner.before, most);
    Offer(edge, corner.after, most);
  }
  if (edge.left != edge.size) {
    CountFlat(edge);
  }
}

void CoverageSimplifier::Simplify(const Coverage& coverage, double inner,
                                  double outer) {
  _coverage = &coverage;
  _ids.clear();
  _edges.clear();
  _uses.clear();
  _first_uses.clear();
  _edge_of.clear();
  _flat.clear();
  FindNodes();
  for (uint32_t row = 0; row != coverage.Rows(); ++row) {
    const auto largest = LargestShell(row);
    for (uint32_t at = 0; at != coverage.RunsOf(row).size(); ++at) {
      const auto run = coverage.FirstRun(row) + at;
      _first_uses.push_back(static_cast<uint32_t>(_uses.size()));
      CutRing(run, run == largest);
    }
  }
  _first_uses.push_back(static_cast<uint32_t>(_uses.size()));
  _before.resize(_ids.size());
  _after.resize(_ids.size());
  _dropped.assign(_ids.size(), 0);
  const auto tolerance_of = [&](const Edge& edge) {
    return edge.rings == 2 ? inner : outer;
  };
  _tree.Clear();
  for (auto& edge : _edges) {
    const auto tolerance = tolerance_of(edge);
    edge.is_removed = edge.is_loop && !edge.is_primary && tolerance > 0 &&
                      AreaOf(edge) < tolerance * tolerance;
    if (edge.is_removed) {
      continue;
    }
    Link(edge);
    CountFlat(edge);
    const auto end = edge.is_loop ? edge.Last() : edge.Last() + 1;
    for (auto place = edge.first; place != end; ++place) {
      _tree.Add(place, Box::Of(At(place), At(place)));
    }
  }
  _tree.Finish();
  for (uint32_t at = 0; at != _edges.size(); ++at) {
    const auto tolerance = tolerance_of(_edges[at]);
    if (!_edges[at].is_removed && tolerance > 0) {
      Reduce(at, tolerance);
    }
  }
}

void CoverageSimplifier::AddRow(uint32_t row, PlaneResult& result) const {
  auto& rings = result.Rings();
  const auto points = _coverage->Points();
  const auto zs = _coverage->Zs();
  const auto add_ring = [&](uint32_t run) {
    const auto first = _first_uses[run];
    const auto end = _first_uses[run + 1];
    if (end == first + 1 && _edges[_uses[first].edge].is_removed) {
      return false;
    }
    const auto add = [&](uint32_t place) {
      if (_dropped[place] == 0) {
        rings.AddUnlessRepeated(points[_ids[place]], zs[_ids[place]]);
      }
    };
    for (auto use = first; use != end; ++use) {
      const auto& edge = _edges[_uses[use].edge];
      for (uint32_t at = 0; at != edge.size; ++at) {
        const auto place =
          _uses[use].is_forward ? edge.first + at : edge.Last() - at;
        if (!edge.is_free || place != edge.Last()) {
          add(place);
        }
      }
    }
    const auto start = rings.VertexCount() - rings.OpenSize();
    rings.AddUnlessRepeated(rings.At(start), rings.ZAt(start));
    rings.Close({.is_ring = true,
                 .is_hole = _coverage->Shape().Runs()[run].role == Role::Hole});
    return true;
  };
  const auto runs = _coverage->RunsOf(row);
  ForEachPolygon(runs, [&](std::span<const Run> polygon) {
    const auto shell = _coverage->FirstRun(row) +
                       static_cast<uint32_t>(polygon.data() - runs.data());
    if (!add_ring(shell)) {
      return true;
    }
    uint32_t count = 1;
    for (uint32_t at = 1; at != polygon.size(); ++at) {
      count += add_ring(shell + at);
    }
    result.ClosePolygon(count);
    return true;
  });
}

}  // namespace irs::geo
