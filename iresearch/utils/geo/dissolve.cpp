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

#include "iresearch/utils/geo/dissolve.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <tuple>

#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs::geo {
namespace {

constexpr uint32_t kBatch = 4096;
constexpr size_t kBatchItems = 128;
constexpr double kMostOverlap = 2;
constexpr size_t kMostPairs = 16;

}  // namespace

void Dissolver::AddItems(const PlaneShape& areas, std::vector<Item>& items) {
  const auto runs = areas.Runs();
  for (uint32_t at = 0; at != runs.size(); ++at) {
    const auto& run = runs[at];
    if (run.role == Role::Shell) {
      items.push_back({.box = run.box,
                       .first_vertex = run.first,
                       .first_run = at,
                       .runs = 0,
                       .vertices = 0});
    }
    ++items.back().runs;
    items.back().vertices += run.size;
  }
}

void Dissolver::Order(const double* xs, const double* ys, uint32_t vertices) {
  const auto by = [&](double Point::* major, double Point::* minor) {
    return [xs, ys, major, minor](const Item& left, const Item& right) {
      const auto center = [](const Box& box, double Point::* axis) {
        return box.low.*axis + box.high.*axis;
      };
      const auto order = std::tuple{center(left.box, major),
                                    center(left.box, minor), left.vertices} <=>
                         std::tuple{center(right.box, major),
                                    center(right.box, minor), right.vertices};
      if (order != 0) {
        return order < 0;
      }
      for (const auto* axis : {xs, ys}) {
        const auto* from = axis + left.first_vertex;
        const auto* to = axis + right.first_vertex;
        const auto same = std::lexicographical_compare_three_way(
          from, from + left.vertices, to, to + right.vertices);
        if (same != 0) {
          return same < 0;
        }
      }
      return false;
    };
  };
  const auto strips = static_cast<size_t>(std::ceil(
    std::sqrt(std::max({1.0, static_cast<double>(_items.size()) / kBatchItems,
                        static_cast<double>(vertices) / kBatch}))));
  if (strips > 1) {
    absl::c_sort(_items, by(&Point::x, &Point::y));
  }
  const auto strip = (_items.size() + strips - 1) / strips;
  for (size_t at = 0; at < _items.size(); at += strip) {
    std::sort(_items.begin() + at,
              _items.begin() + std::min(at + strip, _items.size()),
              by(&Point::y, &Point::x));
  }
}

double Dissolver::OverlapOf(const Box& left, const Box& right) noexcept {
  const auto width =
    std::min(left.high.x, right.high.x) - std::max(left.low.x, right.low.x);
  const auto height =
    std::min(left.high.y, right.high.y) - std::max(left.low.y, right.low.y);
  if (!(width > 0 && height > 0)) {
    return 0;
  }
  const auto area = [](const Box& box) {
    return (box.high.x - box.low.x) * (box.high.y - box.low.y);
  };
  return width * height / std::min(area(left), area(right));
}

size_t Dissolver::BatchOf(std::span<const Item> items) noexcept {
  const auto most = std::min(items.size(), kBatchItems);
  auto vertices = items.front().vertices;
  double overlap = 0;
  for (size_t size = 1; size != most; ++size) {
    const auto& item = items[size];
    vertices += item.vertices;
    for (const auto& other : items.first(size)) {
      overlap += OverlapOf(item.box, other.box);
    }
    if (size >= 2 && (vertices > kBatch || overlap > kMostOverlap * size)) {
      return size;
    }
  }
  return most;
}

bool Dissolver::IsLoose() {
  _tree.Clear();
  for (uint32_t at = 0; at != _items.size(); ++at) {
    _tree.Add(at, _items[at].box);
  }
  _tree.Finish();
  const auto most_pairs = kMostPairs * _items.size();
  const auto most_overlap = kMostOverlap * _items.size();
  size_t pairs = 0;
  double overlap = 0;
  EdgeTree::Join(
    _tree, _tree, _open_pairs,
    [](const Box& left, const Box& right) { return left.Meets(right); },
    [&](const EdgeTree::Leaf& left, const EdgeTree::Leaf& right) {
      if (left.run != right.run) {
        ++pairs;
        overlap += OverlapOf(_items[left.run].box, _items[right.run].box);
      }
      return pairs <= most_pairs && overlap <= most_overlap;
    });
  return pairs <= most_pairs && overlap <= most_overlap;
}

void Dissolver::Add(const PlaneShape& areas, const Item& item) {
  for (auto at = item.first_run; at != item.first_run + item.runs; ++at) {
    const auto& run = areas.Runs()[at];
    if (run.size < 4) {
      continue;
    }
    const bool is_hole = run.role == Role::Hole;
    _lines.Add(areas.Xs() + run.first, areas.Ys() + run.first,
               areas.Zs() ? areas.Zs() + run.first : nullptr, run.size);
    const bool area_on_right =
      (_rule == FillRule::Covered || _rule == FillRule::Grown) &&
      areas.IsCounterClockwise(at) == is_hole;
    _lines.Close({
      .area_on_right = area_on_right ? 1 : -1,
      .is_ring = true,
      .is_hole = is_hole,
    });
  }
}

bool Dissolver::UniteItems(const PlaneShape& areas, std::span<const Item> items,
                           double grid_size, PlaneResult& result) {
  if (items.size() == 1 && grid_size <= 0) {
    const auto& item = items.front();
    result.Clear(areas.HasZ());
    result.Add(areas, areas.Runs().subspan(item.first_run, item.runs));
    return true;
  }
  _lines.Clear(areas.HasZ());
  for (const auto& item : items) {
    Add(areas, item);
  }
  return ComputeRobustly(areas.Bounds(), grid_size, result);
}

bool Dissolver::Fill(const PlaneShape& ring, PlaneResult& result) {
  _rule = FillRule::NonZero;
  _first_conflict.reset();
  _items.clear();
  AddItems(ring, _items);
  _lines.Clear(ring.HasZ());
  for (const auto& item : _items) {
    Add(ring, item);
  }
  return ComputeRobustly(ring.Bounds(), 0, result);
}

bool Dissolver::Fill(const LineSet& rings, FillRule rule, const Noding& noding,
                     PlaneResult& result) {
  _rule = rule;
  _lines = rings;
  return Compute(noding, result);
}

bool Dissolver::ComputeRobustly(const Box& bounds, double grid_size,
                                PlaneResult& result) {
  return TryNodings(grid_size, bounds, [&](const Noding& noding) {
    if (Compute(noding, result)) {
      return true;
    }
    if (!_first_conflict) {
      _first_conflict = _conflict;
    }
    return false;
  });
}

void Dissolver::AddResult(const PlaneResult& result, PlaneShape& next) {
  const auto runs = static_cast<uint32_t>(next.Runs().size());
  const auto vertices = next.VertexCount();
  result.Write(next, PartOrder::AreasLinesPoints);
  Item item{.box = Box::Nothing(),
            .first_vertex = vertices,
            .first_run = runs,
            .runs = static_cast<uint32_t>(next.Runs().size()) - runs,
            .vertices = next.VertexCount() - vertices};
  for (const auto& run : next.Runs().subspan(runs)) {
    item.box.Add(run.box);
  }
  if (item.runs != 0) {
    _next_items.push_back(item);
  }
}

bool Dissolver::UniteLevels(const PlaneShape* from, size_t level,
                            double grid_size, PlaneResult& result) {
  _rule = FillRule::Covered;
  for (;; ++level) {
    Order(from->Xs(), from->Ys(), from->VertexCount());
    const std::span<const Item> items{_items};
    if (items.size() <= 1 ||
        ((level != 0 || from->VertexCount() <= kBatch) && IsLoose())) {
      return UniteItems(*from, items, grid_size, result);
    }
    auto& next = _levels[level % 2];
    next.Clear();
    _next_items.clear();
    for (size_t first = 0; first != items.size();) {
      const auto size = BatchOf(items.subspan(first));
      if (!UniteItems(*from, items.subspan(first, size), grid_size, result)) {
        return false;
      }
      first += size;
      AddResult(result, next);
    }
    std::swap(_items, _next_items);
    from = &next;
  }
}

bool Dissolver::Unite(const PlaneShape& areas, double grid_size,
                      PlaneResult& result) {
  _first_conflict.reset();
  _items.clear();
  AddItems(areas, _items);
  return UniteLevels(&areas, 0, grid_size, result);
}

void Dissolver::UniteCurves(const LineSet& curves,
                            std::span<const uint32_t> elements, bool are_apart,
                            PlaneResult& result) {
  _first_conflict.reset();
  _items.clear();
  uint32_t first = 0;
  auto bounds = Box::Nothing();
  for (const auto end : elements) {
    if (end == first) {
      continue;
    }
    const auto& line = curves.Lines()[first];
    Item item{.box = Box::Nothing(),
              .first_vertex = line.first,
              .first_run = first,
              .runs = end - first,
              .vertices = curves.Lines()[end - 1].Last() + 1 - line.first};
    for (auto at = line.first; at != line.first + item.vertices; ++at) {
      item.box.Add(curves.At(at));
    }
    bounds.Add(item.box);
    _items.push_back(item);
    first = end;
  }
  const auto unite = [&](std::span<const Item> items) {
    _rule = FillRule::Positive;
    _lines.Clear(curves.HasZ());
    for (const auto& item : items) {
      for (auto at = item.first_run; at != item.first_run + item.runs; ++at) {
        const auto& line = curves.Lines()[at];
        _lines.Add(curves.Xs() + line.first, curves.Ys() + line.first,
                   curves.Zs() ? curves.Zs() + line.first : nullptr, line.size);
        _lines.Close(line.source);
      }
    }
    const bool is_united = ComputeRobustly(bounds, 0, result);
    SDB_ENSURE(is_united, kNotNoded);
  };
  if (_items.size() == 1 ||
      (!are_apart && curves.VertexCount() <= kBatch && IsLoose())) {
    unite(_items);
    return;
  }
  Order(curves.Xs(), curves.Ys(), curves.VertexCount());
  auto& next = _levels[1];
  next.Clear();
  _next_items.clear();
  const std::span<const Item> items{_items};
  for (size_t at = 0; at != items.size();) {
    const auto size = are_apart ? 1 : BatchOf(items.subspan(at));
    unite(items.subspan(at, size));
    at += size;
    AddResult(result, next);
  }
  std::swap(_items, _next_items);
  const bool is_united = UniteLevels(&next, 2, 0, result);
  SDB_ENSURE(is_united, kNotNoded);
}

void Dissolver::KeepBeside(const PlaneShape& areas, std::span<const Point> line,
                           PlaneResult& result) {
  _rule = FillRule::Grown;
  _first_conflict.reset();
  _items.clear();
  AddItems(areas, _items);
  _lines.Clear(/*has_z=*/false);
  for (const auto& item : _items) {
    Add(areas, item);
  }
  for (const auto& point : line) {
    _lines.Add(point, 0);
  }
  _lines.Close({.grows_right = true});
  const bool is_cut = TryNodings(0, areas.Bounds(), [&](const Noding& noding) {
    return noding.kind != Noding::Kind::Exact && Compute(noding, result);
  });
  SDB_ENSURE(is_cut, kNotNoded);
}

bool Dissolver::SetDepths(uint32_t outer, int32_t outside) {
  const auto conflict = [&](uint32_t half) {
    _conflict = _pieces.At(_graph.OriginOf(half));
    return false;
  };
  const auto set = [&](uint32_t half, int32_t right) {
    _depths[half] = right;
    _depths[LineGraph::Twin(half)] = right - AreaOnRight(half);
    _open.push_back(half);
    _open.push_back(LineGraph::Twin(half));
  };
  _open.clear();
  set(outer, outside);
  while (!_open.empty()) {
    const auto start = _open.back();
    _open.pop_back();
    if (_rule == FillRule::Covered &&
        std::min(RightDepth(start), LeftDepth(start)) < 0) {
      return conflict(start);
    }
    auto depth = LeftDepth(start);
    for (auto half = _graph.NextAround(start); half != start;
         half = _graph.NextAround(half)) {
      if (_depths[half] == kUnknown) {
        set(half, depth);
      } else if (_depths[half] != depth) {
        return conflict(half);
      }
      depth = LeftDepth(half);
    }
    if (depth != RightDepth(start)) {
      return conflict(start);
    }
  }
  return true;
}

void Dissolver::FindGrown() {
  const auto grows = [&](uint32_t half) {
    const auto& claim = _graph.EdgeOf(half).claims[0];
    return LineGraph::IsForward(half) ? claim.grows_right : claim.grows_left;
  };
  for (uint32_t half = 0; half != _graph.HalfCount(); ++half) {
    const auto twin = LineGraph::Twin(half);
    _faces.Unite(twin, _graph.NextAround(half));
    if (!grows(half) && !grows(twin) && RightDepth(half) > 0 &&
        RightDepth(twin) > 0) {
      _faces.Unite(half, twin);
    }
  }
  _is_grown.assign(_graph.HalfCount(), 0);
  for (uint32_t half = 0; half != _graph.HalfCount(); ++half) {
    if (grows(half)) {
      _is_grown[_faces.Find(half)] = 1;
    }
  }
}

bool Dissolver::Compute(const Noding& noding, PlaneResult& result) {
  _conflict.reset();
  if (!_noder.Split(_lines, noding, _pieces) ||
      !_graph.Build(_pieces, /*drops_inner=*/true)) {
    return false;
  }
  _parts.Find(_graph);
  _depths.assign(_graph.HalfCount(), kUnknown);
  const bool grows = _rule == FillRule::Grown;
  _faces.Reset(grows ? _graph.HalfCount() : 0);
  for (const auto& part : _parts.All()) {
    const auto around = _parts.Around(part);
    const bool is_outside = around == LineGraph::kNone;
    if (!SetDepths(part.outer, is_outside ? 0 : RightDepth(around))) {
      return false;
    }
    if (grows && !is_outside) {
      _faces.Unite(part.outer, around);
    }
  }
  if (grows) {
    FindGrown();
  }
  const auto is_in = [&](uint32_t half) {
    const auto depth = RightDepth(half);
    switch (_rule) {
      case FillRule::NonZero:
        return depth != 0;
      case FillRule::Odd:
        return depth % 2 != 0;
      case FillRule::Grown:
        return depth > 0 && _is_grown[_faces.Find(half)] != 0;
      default:
        return depth > 0;
    }
  };
  _in_area.resize(_graph.HalfCount());
  for (uint32_t half = 0; half != _graph.HalfCount(); ++half) {
    _in_area[half] = is_in(half) && !is_in(LineGraph::Twin(half));
  }
  if (!_rings.Build(_graph, _in_area)) {
    return false;
  }
  result.Clear(_lines.HasZ());
  _rings.AddTo(result);
  return true;
}

}  // namespace irs::geo
