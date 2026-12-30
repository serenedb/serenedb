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
#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <limits>
#include <memory>
#include <optional>
#include <tuple>
#include <utility>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/validity.hpp"

namespace irs::geo {
namespace {

constexpr uint32_t kBatch = 4096;
constexpr size_t kBatchItems = 128;
constexpr double kMostOverlap = 2;
constexpr size_t kMostPairs = 16;

}  // namespace

void Dissolver::AddItems(const PlaneShape& areas,
                         std::vector<AreaItem>& items) {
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
    return [xs, ys, major, minor](const AreaItem& left, const AreaItem& right) {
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

uint32_t Dissolver::CountVertices(std::span<const AreaItem> items) noexcept {
  uint32_t vertices = 0;
  for (const auto& item : items) {
    vertices += item.vertices;
  }
  return vertices;
}

size_t Dissolver::BatchOf(std::span<const AreaItem> items) noexcept {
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

bool Dissolver::IsLoose(std::span<const AreaItem> items) {
  _tree.Clear();
  for (uint32_t at = 0; at != items.size(); ++at) {
    _tree.Add(at, items[at].box);
  }
  _tree.Finish();
  const auto most_pairs = kMostPairs * items.size();
  const auto most_overlap = kMostOverlap * items.size();
  size_t pairs = 0;
  double overlap = 0;
  EdgeTree::Join(
    _tree, _tree, _open_pairs,
    [](const Box& left, const Box& right) { return left.Meets(right); },
    [&](const EdgeTree::Leaf& left, const EdgeTree::Leaf& right) {
      if (left.run != right.run) {
        ++pairs;
        overlap += OverlapOf(items[left.run].box, items[right.run].box);
      }
      return pairs <= most_pairs && overlap <= most_overlap;
    });
  return pairs <= most_pairs && overlap <= most_overlap;
}

void Dissolver::SortByGroup() {
  constexpr auto kNone = std::numeric_limits<uint32_t>::max();
  const auto count = static_cast<uint32_t>(_items.size());
  _group_of.assign(count, kNone);
  _group_ends.clear();
  for (uint32_t at = 0; at != count; ++at) {
    auto& group = _group_of[_groups.GroupOf(at)];
    if (group == kNone) {
      group = static_cast<uint32_t>(_group_ends.size());
      _group_ends.push_back(0);
    }
    ++_group_ends[group];
  }
  uint32_t first = 0;
  for (auto& end : _group_ends) {
    first += std::exchange(end, first);
  }
  _next_items.resize(count);
  for (uint32_t at = 0; at != count; ++at) {
    _next_items[_group_ends[_group_of[_groups.GroupOf(at)]]++] = _items[at];
  }
  std::swap(_items, _next_items);
}

void Dissolver::Add(const PlaneShape& areas, const AreaItem& item) {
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
      areas.TurnsCounterClockwise(run) == is_hole;
    _lines.Close({
      .area_on_right = area_on_right ? 1 : -1,
      .is_ring = true,
      .is_hole = is_hole,
    });
  }
}

bool Dissolver::UniteItems(const PlaneShape& areas,
                           std::span<const AreaItem> items, double grid_size,
                           PlaneResult& result) {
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
      _coarsest = std::max(_coarsest, noding.size);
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
  AreaItem item{.box = Box::Nothing(),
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

bool Dissolver::AddAlone(const PlaneShape& areas, const AreaItem& item,
                         PlaneResult& result) {
  if (item.runs == 1 && item.vertices <= kFewVertices) {
    const auto* xs = areas.Xs() + item.first_vertex;
    const auto* ys = areas.Ys() + item.first_vertex;
    if (IsSmallRingValid({xs, ys, item.vertices})) {
      auto& rings = result.Rings();
      rings.Add(xs, ys, areas.Zs() ? areas.Zs() + item.first_vertex : nullptr,
                item.vertices);
      if (areas.TurnsCounterClockwise(areas.Runs()[item.first_run])) {
        rings.ReverseOpen();
      }
      rings.Close({.is_ring = true});
      result.ClosePolygon(1);
      return true;
    }
  }
  _lines.Clear(areas.HasZ());
  Add(areas, item);
  if (!ComputeRobustly(areas.Bounds(), 0, _part)) {
    return false;
  }
  result.AddPolygons(_part);
  return true;
}

void Dissolver::PlanJobs(size_t level) {
  _jobs.clear();
  const std::span<const AreaItem> items{_items};
  const auto groups = static_cast<uint32_t>(_group_ends.size());
  uint32_t vertices = kBatch;
  uint32_t first = 0;
  for (uint32_t at = 0; at != groups; ++at) {
    const auto end = _group_ends[at];
    const auto group = items.subspan(first, end - first);
    const auto size = CountVertices(group);
    if (group.size() == 1 || size <= kBatch || (level != 0 && IsLoose(group))) {
      if (vertices >= kBatch) {
        _jobs.push_back(
          {.first_item = first, .first_group = at, .finishes = true});
        vertices = 0;
      }
      _jobs.back().end_item = end;
      _jobs.back().end_group = at + 1;
      vertices += size;
    } else {
      vertices = kBatch;
      while (first != end) {
        const auto batch =
          static_cast<uint32_t>(BatchOf(items.subspan(first, end - first)));
        _jobs.push_back({.first_item = first,
                         .end_item = first + batch,
                         .first_group = at,
                         .end_group = at + 1,
                         .finishes = false});
        first += batch;
      }
    }
    first = end;
  }
}

bool Dissolver::Run(const PlaneShape& from, const Dissolver& plan,
                    const Job& job, size_t level, double grid_size,
                    PlaneResult& result) {
  _first_conflict.reset();
  _coarsest = 0;
  _rule = FillRule::Covered;
  const std::span<const AreaItem> items{plan._items};
  if (!job.finishes) {
    return UniteItems(
      from, items.subspan(job.first_item, job.end_item - job.first_item),
      grid_size, result);
  }
  result.Clear(from.HasZ());
  auto first = job.first_item;
  for (auto at = job.first_group; at != job.end_group; ++at) {
    const auto group = items.subspan(first, plan._group_ends[at] - first);
    first = plan._group_ends[at];
    if (group.size() == 1 && grid_size <= 0) {
      if (level != 0) {
        result.Add(from,
                   from.Runs().subspan(group[0].first_run, group[0].runs));
      } else if (!AddAlone(from, group[0], result)) {
        return false;
      }
      continue;
    }
    _items.assign(group.begin(), group.end());
    if (!UniteTogether(&from, grid_size, _part)) {
      return false;
    }
    result.AddPolygons(_part);
  }
  return true;
}

bool Dissolver::RunJobs(const PlaneShape& from, size_t level, double grid_size,
                        Parallel parallel) {
  constexpr uint32_t kManyVertices = 16 * kBatch;
  const auto jobs = _jobs.size();
  _results.resize(std::max(_results.size(), jobs));
  if (jobs == 1 || from.VertexCount() < kManyVertices) {
    if (!_worker) {
      _worker = std::make_unique<Dissolver>();
    }
    for (size_t at = 0; at != jobs; ++at) {
      if (!_worker->Run(from, *this, _jobs[at], level, grid_size,
                        _results[at])) {
        _first_conflict = _worker->_first_conflict;
        return false;
      }
      _coarsest = std::max(_coarsest, _worker->_coarsest);
    }
    return true;
  }
  std::vector<std::optional<Point>> conflicts(jobs);
  std::vector<double> coarsest(jobs);
  std::atomic<size_t> next = 0;
  std::atomic<size_t> end = jobs;
  parallel(jobs, [&](size_t) {
    if (next >= end) {
      return;
    }
    absl::Cleanup stop = [&] { end = 0; };
    Dissolver worker;
    for (size_t at; (at = next++) < end;) {
      if (!worker.Run(from, *this, _jobs[at], level, grid_size, _results[at])) {
        conflicts[at] = worker._first_conflict;
        auto first = end.load();
        while (at < first && !end.compare_exchange_weak(first, at)) {
        }
      }
      coarsest[at] = worker._coarsest;
    }
    std::move(stop).Cancel();
  });
  if (end == jobs) {
    _coarsest = std::max(_coarsest, *absl::c_max_element(coarsest));
    return true;
  }
  _first_conflict = conflicts[end];
  return false;
}

void Dissolver::CollectResults(PlaneShape& next) {
  next.Clear();
  _next_items.clear();
  uint32_t ends = 0;
  for (size_t at = 0; at != _jobs.size(); ++at) {
    const auto& job = _jobs[at];
    if (job.finishes) {
      _united.AddPolygons(_results[at]);
      continue;
    }
    AddResult(_results[at], next);
    const auto size = static_cast<uint32_t>(_next_items.size());
    const bool is_last = at + 1 == _jobs.size() || _jobs[at + 1].finishes ||
                         _jobs[at + 1].first_group != job.first_group;
    if (is_last && size != (ends == 0 ? 0 : _group_ends[ends - 1])) {
      _group_ends[ends++] = size;
    }
  }
  _group_ends.resize(ends);
  std::swap(_items, _next_items);
}

bool Dissolver::UniteTogether(const PlaneShape* from, double grid_size,
                              PlaneResult& result) {
  while (_items.size() > 1 && !IsLoose(_items)) {
    auto& next = _levels[from == _levels.data() ? 1 : 0];
    next.Clear();
    _next_items.clear();
    for (std::span<const AreaItem> rest{_items}; !rest.empty();) {
      const auto batch = BatchOf(rest);
      if (!UniteItems(*from, rest.first(batch), grid_size, result)) {
        return false;
      }
      AddResult(result, next);
      rest = rest.subspan(batch);
    }
    std::swap(_items, _next_items);
    from = &next;
  }
  return UniteItems(*from, _items, grid_size, result);
}

bool Dissolver::Unite(const PlaneShape& areas, double grid_size,
                      PlaneResult& result, Parallel parallel) {
  _first_conflict.reset();
  _items.clear();
  AddItems(areas, _items);
  if (_items.size() <= 1) {
    _rule = FillRule::Covered;
    return UniteItems(areas, _items, grid_size, result);
  }
  _groups.OrderAlongCurve(areas, _items, parallel);
  const auto snapping = SmallestSnapping(areas.Bounds());
  constexpr double kMargin = 4;
  if (grid_size <= 0 &&
      _groups.Find(areas, _items, kMargin * snapping, parallel)) {
    SortByGroup();
    const bool are_apart = _group_ends.size() > 1;
    if (!UniteGroups(areas, grid_size, parallel, result)) {
      return false;
    }
    if (!are_apart || _coarsest <= snapping) {
      return true;
    }
    _items.clear();
    AddItems(areas, _items);
    _groups.OrderAlongCurve(areas, _items, parallel);
  }
  _group_ends.assign(1, static_cast<uint32_t>(_items.size()));
  return UniteGroups(areas, grid_size, parallel, result);
}

bool Dissolver::UniteGroups(const PlaneShape& areas, double grid_size,
                            Parallel parallel, PlaneResult& result) {
  _coarsest = 0;
  _united.Clear(areas.HasZ());
  const PlaneShape* from = &areas;
  for (size_t level = 0; !_items.empty(); ++level) {
    PlanJobs(level);
    if (!RunJobs(*from, level, grid_size, parallel)) {
      return false;
    }
    auto& next = _levels[level % 2];
    CollectResults(next);
    from = &next;
  }
  std::swap(result, _united);
  return true;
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
    AreaItem item{.box = Box::Nothing(),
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
  const auto unite = [&](std::span<const AreaItem> items) {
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
      (!are_apart && curves.VertexCount() <= kBatch && IsLoose(_items))) {
    unite(_items);
    return;
  }
  Order(curves.Xs(), curves.Ys(), curves.VertexCount());
  auto& next = _levels[1];
  next.Clear();
  _next_items.clear();
  const std::span<const AreaItem> items{_items};
  for (size_t at = 0; at != items.size();) {
    const auto size = are_apart ? 1 : BatchOf(items.subspan(at));
    unite(items.subspan(at, size));
    at += size;
    AddResult(result, next);
  }
  std::swap(_items, _next_items);
  _rule = FillRule::Covered;
  const bool is_united = UniteTogether(&next, 0, result);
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
