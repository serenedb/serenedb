////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2016 Vivid Solutions
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/simplify.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cmath>

#pragma clang fp contract(off)

namespace irs::geo {
namespace {

struct Farthest {
  uint32_t vertex;
  double gap;
};

struct SquaredGaps {
  static double Of(double x, double y, double dx, double dy,
                   double length) noexcept {
    const auto across = x * dy - y * dx;
    return across * across / length;
  }
  static double ToEnd(double squared) noexcept { return squared; }
};

struct Gaps {
  static double Of(double x, double y, double dx, double dy,
                   double length) noexcept {
    return std::abs((x * dy - y * dx) / length) * std::sqrt(length);
  }
  static double ToEnd(double squared) noexcept { return std::sqrt(squared); }
};

template<typename Measure>
Farthest FarthestOf(const double* __restrict xs, const double* __restrict ys,
                    uint32_t from, uint32_t to) noexcept {
  const auto from_x = xs[from];
  const auto from_y = ys[from];
  const auto to_x = xs[to];
  const auto to_y = ys[to];
  const auto dx = to_x - from_x;
  const auto dy = to_y - from_y;
  const auto length = dx * dx + dy * dy;
  const auto gap_of = [&](uint32_t at) {
    const auto x = xs[at] - from_x;
    const auto y = ys[at] - from_y;
    const auto end_x = xs[at] - to_x;
    const auto end_y = ys[at] - to_y;
    const auto along = x * dx + y * dy;
    const auto beyond = along >= length
                          ? Measure::ToEnd(end_x * end_x + end_y * end_y)
                          : Measure::Of(x, y, dx, dy, length);
    return along > 0 ? beyond : Measure::ToEnd(x * x + y * y);
  };
  double most = -1;
  for (auto at = from + 1; at != to; ++at) {
    const auto gap = gap_of(at);
    most = gap > most ? gap : most;
  }
  for (auto at = from + 1; at != to; ++at) {
    if (gap_of(at) == most) {
      return {at, most};
    }
  }
  return {from + 1, most};
}

}  // namespace

void KeepFarVertices(const double* xs, const double* ys, uint32_t count,
                     double tolerance, uint32_t least,
                     std::vector<uint8_t>& kept) {
  struct Section {
    uint32_t from;
    uint32_t to;
  };
  kept.assign(count, 0);
  if (count == 0) {
    return;
  }
  kept.front() = 1;
  kept.back() = 1;
  const auto squared = tolerance * tolerance;
  uint32_t total = 2;
  std::vector<Section> open{{0, count - 1}};
  while (!open.empty()) {
    const auto [from, to] = open.back();
    open.pop_back();
    if (to - from < 2) {
      continue;
    }
    const auto farthest = FarthestOf<SquaredGaps>(xs, ys, from, to);
    if (farthest.gap > squared || total < least) {
      kept[farthest.vertex] = 1;
      ++total;
      open.push_back({farthest.vertex, to});
      open.push_back({from, farthest.vertex});
    }
  }
}

std::span<const double> EffectiveAreas::Compute(const double* xs,
                                                const double* ys,
                                                const double* zs,
                                                uint32_t count, uint32_t least,
                                                double enough) {
  _areas.assign(count, kKept);
  _queue.clear();
  _before.resize(count);
  _after.resize(count);
  double reached = 0;
  const auto triangle = [&](uint32_t vertex) -> Triangle {
    const auto before = _before[vertex];
    const auto after = _after[vertex];
    const auto x = xs[vertex] - xs[before];
    const auto y = ys[vertex] - ys[before];
    const auto to_x = xs[after] - xs[vertex];
    const auto to_y = ys[after] - ys[vertex];
    const auto flat = x * to_y - y * to_x;
    if (!zs) {
      return {std::max(std::abs(flat) / 2, reached), vertex, before, after};
    }
    const auto z = zs[vertex] - zs[before];
    const auto to_z = zs[after] - zs[vertex];
    const auto over_x = y * to_z - z * to_y;
    const auto over_y = z * to_x - x * to_z;
    const auto area =
      std::sqrt(over_x * over_x + over_y * over_y + flat * flat) / 2;
    return {std::max(area, reached), vertex, before, after};
  };
  for (uint32_t vertex = 1; vertex + 1 < count; ++vertex) {
    _before[vertex] = vertex - 1;
    _after[vertex] = vertex + 1;
    _queue.push_back(triangle(vertex));
  }
  absl::c_make_heap(_queue);
  const auto offer = [&](uint32_t vertex) {
    if (vertex != 0 && vertex + 1 != count) {
      _queue.push_back(triangle(vertex));
      absl::c_push_heap(_queue);
    }
  };
  for (auto left = count; left > least && !_queue.empty();) {
    absl::c_pop_heap(_queue);
    const auto [area, vertex, before, after] = _queue.back();
    _queue.pop_back();
    if (_areas[vertex] != kKept || _before[vertex] != before ||
        _after[vertex] != after) {
      continue;
    }
    reached = area;
    if (reached >= enough) {
      break;
    }
    _areas[vertex] = reached;
    --left;
    _after[before] = after;
    _before[after] = before;
    offer(before);
    offer(after);
  }
  return _areas;
}

bool TopologySimplifier::MeetsInside(const Point& from, const Point& to,
                                     const Point& other_from,
                                     const Point& other_to) noexcept {
  if ((from == other_from && to == other_to) ||
      (from == other_to && to == other_from)) {
    return true;
  }
  const auto meeting = MeetingOf(from, to, other_from, other_to);
  for (uint32_t at = 0; at != meeting.count; ++at) {
    const auto& point = meeting.points[at];
    if ((point != from && point != to) ||
        (point != other_from && point != other_to)) {
      return true;
    }
  }
  return false;
}

std::optional<Point> TopologySimplifier::Next(const Path& own, uint32_t vertex,
                                              bool forward) const noexcept {
  const auto at = At(vertex);
  const auto start = forward ? own.first : own.Last();
  const auto end = forward ? own.Last() : own.first;
  for (uint32_t step = 0; step != own.size; ++step) {
    if (vertex != end) {
      vertex = forward ? vertex + 1 : vertex - 1;
    } else if (At(start) == At(end)) {
      vertex = start;
    } else {
      return std::nullopt;
    }
    if (_kept[vertex] != 0 && At(vertex) != at) {
      return At(vertex);
    }
  }
  return std::nullopt;
}

bool TopologySimplifier::SwitchesSide(const Path& own, uint32_t from,
                                      uint32_t to, const Point& start,
                                      const Point& end) const noexcept {
  if (At(from) == At(to)) {
    return false;
  }
  for (const bool at_from : {true, false}) {
    const auto corner = at_from ? from : to;
    const auto at = At(corner);
    if (at != start && at != end) {
      continue;
    }
    const auto toward = at == start ? end : start;
    const auto replaced = Next(own, corner, /*forward=*/at_from);
    const auto stays = Next(own, corner, /*forward=*/!at_from);
    if (replaced && stays &&
        IsOnRight(at, *stays, *replaced, toward) !=
          IsOnRight(at, *stays, At(at_from ? to : from), toward)) {
      return true;
    }
  }
  return false;
}

bool TopologySimplifier::Crosses(uint32_t path, uint32_t from, uint32_t to,
                                 bool replaces_own) {
  const auto start = At(from);
  const auto end = At(to);
  const auto box = Box::Of(start, end);
  const Box reach{{box.low.x - _tolerance, box.low.y - _tolerance},
                  {box.high.x + _tolerance, box.high.y + _tolerance}};
  const auto& own = _paths[path];
  const auto meets = [&](uint32_t run, const Point& other_start,
                         const Point& other_end) {
    return box.Meets(Box::Of(other_start, other_end)) &&
           (MeetsInside(start, end, other_start, other_end) ||
            (run != path && own.is_ring && _paths[run].is_ring &&
             SwitchesSide(own, from, to, other_start, other_end)));
  };
  bool crosses = false;
  uint32_t last = kNone;
  _tree.ForEachLeaf(
    _open_nodes,
    [&](const Box& other) { return !crosses && reach.Meets(other); },
    [&](const EdgeTree::Leaf& leaf) {
      for (auto edge = leaf.first; edge != leaf.first + leaf.edges; ++edge) {
        const auto flat = _flat_of[edge];
        if (flat == kNone) {
          const bool is_replaced =
            replaces_own && leaf.run == path && edge >= from && edge < to;
          crosses = crosses ||
                    (!is_replaced && meets(leaf.run, At(edge), At(edge + 1)));
          continue;
        }
        if (flat == last) {
          continue;
        }
        last = flat;
        const auto& other = _flat[flat];
        crosses = crosses || meets(leaf.run, At(other.from), At(other.to));
      }
    });
  return crosses;
}

Crossings TopologySimplifier::Pocket::Locate(
  const Point& point) const noexcept {
  const auto in_section = Cross(section, point);
  const auto in_lid = Cross(lid, point);
  return {.odd = in_section.odd != in_lid.odd,
          .on_edge = in_section.on_edge || in_lid.on_edge};
}

double TopologySimplifier::Pocket::GapTo(const Point& point) const noexcept {
  auto least = std::numeric_limits<double>::infinity();
  for (const auto* edges : {&section, &lid}) {
    for (uint32_t edge = 0; edge != edges->count; ++edge) {
      least =
        std::min(least, GapToEdge(point, edges->From(edge), edges->To(edge)));
    }
  }
  return least;
}

bool TopologySimplifier::Holds(const Pocket& pocket, uint32_t path) const {
  const auto& other = _paths[path];
  auto vertex = _places[path];
  do {
    if (_kept[vertex] != 0) {
      const auto at = At(vertex);
      if (!pocket.box.Covers(at)) {
        return false;
      }
      if (const auto place = pocket.Locate(at); !place.on_edge) {
        return place.odd;
      }
    }
    vertex = vertex == other.Last() ? other.first : vertex + 1;
  } while (vertex != _places[path]);
  bool holds = false;
  double most = 0;
  auto from = kNone;
  for (vertex = other.first; vertex <= other.Last(); ++vertex) {
    if (_kept[vertex] == 0) {
      continue;
    }
    if (from != kNone) {
      const auto start = At(from);
      const auto end = At(vertex);
      const Point middle{std::midpoint(start.x, end.x),
                         std::midpoint(start.y, end.y)};
      if (const auto gap = pocket.GapTo(middle); gap > most) {
        most = gap;
        holds = pocket.Locate(middle).odd;
      }
    }
    from = vertex;
  }
  return holds;
}

bool TopologySimplifier::HoldsAnother(uint32_t path, const Pocket& pocket) {
  bool holds = false;
  _boxes.ForEachLeaf(
    _open_nodes,
    [&](const Box& other) { return !holds && pocket.box.Meets(other); },
    [&](const EdgeTree::Leaf& leaf) {
      holds = holds || (leaf.run != path && Holds(pocket, leaf.run));
    });
  return holds;
}

void TopologySimplifier::SimplifyPath(uint32_t path) {
  const auto& own = _paths[path];
  const bool is_closed = At(own.first) == At(own.Last());
  const uint32_t least = is_closed ? 4 : 2;
  auto& size = _sizes[path];
  _open.assign(1, {0, own.size - 1, 0});
  while (!_open.empty()) {
    auto section = _open.back();
    _open.pop_back();
    ++section.depth;
    const auto from = own.first + section.from;
    const auto to = own.first + section.to;
    if (section.from + 1 == section.to) {
      size += size == 0 ? 2 : 1;
      continue;
    }
    const auto farthest = FarthestOf<Gaps>(_xs, _ys, from, to);
    const bool has_enough = size >= least || section.depth + 1 >= least;
    bool drops = has_enough && farthest.gap <= _tolerance;
    if (drops) {
      Pocket pocket{
        .section = {_xs + from, _ys + from, _xs + from + 1, _ys + from + 1,
                    to - from},
        .lid = {_xs + to, _ys + to, _xs + from, _ys + from, 1},
        .box = Box::Nothing(),
      };
      for (auto at = from; at <= to; ++at) {
        pocket.box.Add(At(at));
      }
      drops = !Crosses(path, from, to, /*replaces_own=*/true) &&
              !HoldsAnother(path, pocket);
    }
    if (drops) {
      const auto flat = static_cast<uint32_t>(_flat.size());
      _flat.push_back({from, to, 0});
      for (auto edge = from; edge != to; ++edge) {
        _flat_of[edge] = flat;
        _kept[edge] = edge == from;
      }
      size += size == 0 ? 2 : 1;
      continue;
    }
    const auto middle = farthest.vertex - own.first;
    _open.push_back({middle, section.to, section.depth});
    _open.push_back({section.from, middle, section.depth});
  }
  _places[path] = own.first;
  if (own.is_ring && is_closed && size > least) {
    DropRingStart(path);
  }
}

void TopologySimplifier::DropRingStart(uint32_t path) {
  const auto& own = _paths[path];
  auto next = own.first + 1;
  while (_kept[next] == 0) {
    ++next;
  }
  auto before = own.Last() - 1;
  while (_kept[before] == 0) {
    --before;
  }
  const auto from = At(before);
  const auto to = At(next);
  const auto at = At(own.first);
  if (GapToEdge(at, from, to) > _tolerance) {
    return;
  }
  if (Side(from, to, at) != 0) {
    const std::array xs{from.x, at.x, to.x, from.x};
    const std::array ys{from.y, at.y, to.y, from.y};
    Pocket pocket{
      .section = {xs.data(), ys.data(), &xs[1], &ys[1], 2},
      .lid = {&xs[2], &ys[2], &xs[3], &ys[3], 1},
      .box = Box::Of(from, to),
    };
    pocket.box.Add(at);
    if (Crosses(path, before, next, /*replaces_own=*/false) ||
        HoldsAnother(path, pocket)) {
      return;
    }
  }
  const auto flat = static_cast<uint32_t>(_flat.size());
  _flat.push_back({before, next, 0});
  std::fill(_flat_of.begin() + own.first, _flat_of.begin() + next, flat);
  std::fill(_flat_of.begin() + before, _flat_of.begin() + own.Last(), flat);
  _kept[own.first] = 0;
  _kept[own.Last()] = 0;
  _places[path] = before;
}

void TopologySimplifier::Simplify(const double* xs, const double* ys,
                                  std::span<const Path> paths,
                                  double tolerance) {
  _xs = xs;
  _ys = ys;
  _paths = paths;
  _tolerance = tolerance;
  const auto vertices = paths.empty() ? 0 : paths.back().Last() + 1;
  _kept.assign(vertices, 1);
  _flat.clear();
  _flat_of.assign(vertices, kNone);
  _sizes.assign(paths.size(), 0);
  _places.clear();
  _tree.Clear();
  _boxes.Clear();
  for (uint32_t at = 0; at != paths.size(); ++at) {
    const auto& path = paths[at];
    _tree.Add(at, path.first, path.size, /*connected=*/true, xs, ys);
    auto box = Box::Nothing();
    for (auto vertex = path.first; vertex <= path.Last(); ++vertex) {
      box.Add(At(vertex));
    }
    _boxes.Add(at, box);
    _places.push_back(path.first + 1);
  }
  _tree.Finish();
  _boxes.Finish();
  for (uint32_t at = 0; at != paths.size(); ++at) {
    SimplifyPath(at);
  }
}

}  // namespace irs::geo
