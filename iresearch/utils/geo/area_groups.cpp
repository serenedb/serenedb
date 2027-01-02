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

#include "iresearch/utils/geo/area_groups.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <compare>
#include <optional>
#include <tuple>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {
namespace {

constexpr size_t kItemsPerTask = 1024;
constexpr uint32_t kFewVertices = 64;
constexpr size_t kMostPairsPerVertex = 32;

FloatBox<2> RoundedOut(const Box& box) noexcept {
  return {.low = {RoundedDown(box.low.x), RoundedDown(box.low.y)},
          .high = {RoundedUp(box.high.x), RoundedUp(box.high.y)}};
}

bool ComesBefore(const double* xs, const double* ys, const AreaItem& left,
                 const AreaItem& right) noexcept {
  const auto by_box = [](const AreaItem& item) {
    return std::tuple{item.box.low.x, item.box.low.y, item.box.high.x,
                      item.box.high.y, item.vertices};
  };
  const auto order = by_box(left) <=> by_box(right);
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
}

}  // namespace

void AreaGroups::OrderAlongCurve(const double* xs, const double* ys,
                                 std::vector<AreaItem>& items,
                                 Parallel parallel) {
  const auto count = items.size();
  _boxes.resize(count);
  _places.resize(count);
  ForEachRange(parallel, count, kItemsPerTask, [&](size_t begin, size_t end) {
    for (auto at = begin; at != end; ++at) {
      _boxes[at] = RoundedOut(items[at].box);
      _places[at].block = 0;
      _places[at].at = static_cast<uint32_t>(at);
    }
  });
  const std::array<const FloatBox<2>*, 1> boxes{_boxes.data()};
  OrderByPlace(std::span{_places}, BoxBlocks<2>{boxes},
               duckdb::Allocator::DefaultAllocator(), parallel);
  const auto item_of = [&](const BoxPlace& place) -> const AreaItem& {
    return items[place.at];
  };
  for (size_t first = 0; first != count;) {
    auto end = first + 1;
    while (end != count && _places[end].code == _places[first].code) {
      ++end;
    }
    if (end - first > 1) {
      ordering::UnstableSort(std::span{_places}.subspan(first, end - first),
                             [&](const BoxPlace& left, const BoxPlace& right) {
                               return ComesBefore(xs, ys, item_of(left),
                                                  item_of(right));
                             });
    }
    first = end;
  }
  _ordered.resize(count);
  ForEachRange(parallel, count, kItemsPerTask, [&](size_t begin, size_t end) {
    for (auto at = begin; at != end; ++at) {
      _ordered[at] = item_of(_places[at]);
    }
  });
  std::swap(items, _ordered);
}

bool AreaGroups::Find(const PlaneShape& areas, std::span<const AreaItem> items,
                      double margin, Parallel parallel) {
  const auto count = static_cast<uint32_t>(items.size());
  _areas = &areas;
  _items = items;
  _margin = margin;
  _groups.Reset(count);
  _boxes.resize(count);
  _indexes.clear();
  _indexes.resize(count);
  ForEachRange(parallel, count, kItemsPerTask, [&](size_t begin, size_t end) {
    for (auto at = begin; at != end; ++at) {
      _boxes[at] = RoundedOut(items[at].box.Grown(margin));
      if (items[at].vertices > kFewVertices) {
        _indexes[at] = IndexOf(items[at]);
      }
    }
  });
  const BoxTree<2> tree{count, [&](uint32_t at) { return _boxes[at]; },
                        duckdb::Allocator::DefaultAllocator(), parallel};
  const auto most_pairs = kMostPairsPerVertex * areas.VertexCount();
  std::atomic<size_t> pairs_met = 0;
  ForEachRange(parallel, count, kItemsPerTask, [&](size_t begin, size_t end) {
    BoxWalk<2> walk;
    Open open;
    std::vector<uint32_t> rows(end - begin);
    absl::c_iota(rows, static_cast<uint32_t>(begin));
    std::array<ShapePair, 1024> pairs;
    walk.Begin(tree, _boxes.data(), rows);
    while (pairs_met.load(std::memory_order_relaxed) <= most_pairs) {
      const auto found = walk.Next(pairs, [](uint32_t) { return false; });
      if (found == 0) {
        break;
      }
      pairs_met.fetch_add(found, std::memory_order_relaxed);
      UniteMeeting(std::span{pairs}.first(found), open);
    }
  });
  return pairs_met <= most_pairs;
}

std::unique_ptr<const AreaGroups::Index> AreaGroups::IndexOf(
  const AreaItem& item) const {
  const auto runs = RunsOf(item);
  auto index = std::make_unique<Index>(
    EdgeTree{}, Stripes{runs, _areas->Xs(), _areas->Ys(), item.box});
  for (uint32_t at = 0; at != runs.size(); ++at) {
    index->tree.Add(at, runs[at].first, runs[at].size, /*connected=*/true,
                    _areas->Xs(), _areas->Ys());
  }
  index->tree.Finish();
  return index;
}

void AreaGroups::UniteMeeting(std::span<const ShapePair> pairs, Open& open) {
  for (const auto [item, other] : pairs) {
    if (item < other && _groups.Find(item) != _groups.Find(other) &&
        _items[item].box.Grown(_margin).Meets(_items[other].box) &&
        Meet(item, other, open)) {
      _groups.UniteShared(item, other);
    }
  }
}

template<typename OnEdge>
bool AreaGroups::AnyEdge(uint32_t first, uint32_t edges, const Box& box,
                         OnEdge&& on_edge) const {
  for (auto at = first; at != first + edges; ++at) {
    const auto from = _areas->At(at);
    const auto to = _areas->At(at + 1);
    if (Box::Of(from, to).Meets(box) && on_edge(from, to)) {
      return true;
    }
  }
  return false;
}

template<typename OnEdge>
bool AreaGroups::AnyEdgeOf(uint32_t item, const Box& box,
                           std::vector<EdgeTree::Node>& open,
                           OnEdge&& on_edge) const {
  if (const auto* const index = _indexes[item].get()) {
    return index->tree.AnyLeaf(
      open, [&](const Box& part) { return part.Meets(box); },
      [&](const EdgeTree::Leaf& leaf) {
        return AnyEdge(leaf.first, leaf.edges, box, on_edge);
      });
  }
  return absl::c_any_of(RunsOf(_items[item]), [&](const Run& run) {
    return run.box.Meets(box) && AnyEdge(run.first, run.size - 1, box, on_edge);
  });
}

bool AreaGroups::AreNear(const Point& from, const Point& to,
                         const Point& other_from,
                         const Point& other_to) const noexcept {
  const auto is_near = [&](const Point& point, const Point& start,
                           const Point& end) {
    return EdgeFoot{point, start, end}.Gap() <= _margin;
  };
  return EdgesMeet(from, to, other_from, other_to) ||
         is_near(from, other_from, other_to) ||
         is_near(to, other_from, other_to) || is_near(other_from, from, to) ||
         is_near(other_to, from, to);
}

bool AreaGroups::Meet(uint32_t one, uint32_t other, Open& open) const {
  const auto [small, large] = _items[one].vertices < _items[other].vertices
                                ? std::pair{one, other}
                                : std::pair{other, one};
  bool meet = false;
  if (_indexes[small]) {
    const auto reach = _items[large].box.Grown(_margin);
    EdgeTree::Join(
      _indexes[small]->tree, _indexes[large]->tree, open.pairs,
      [&](const Box& left, const Box& right) {
        return left.Grown(_margin).Meets(right);
      },
      [&](const EdgeTree::Leaf& left, const EdgeTree::Leaf& right) {
        meet =
          AnyEdge(left.first, left.edges, reach,
                  [&](const Point& from, const Point& to) {
                    return AnyEdge(right.first, right.edges,
                                   Box::Of(from, to).Grown(_margin),
                                   [&](const Point& start, const Point& end) {
                                     return AreNear(from, to, start, end);
                                   });
                  });
        return !meet;
      });
  } else {
    meet = AnyEdgeOf(large, _items[small].box.Grown(_margin), open.nodes,
                     [&](const Point& from, const Point& to) {
                       return AnyEdgeOf(
                         small, Box::Of(from, to).Grown(_margin), open.nodes,
                         [&](const Point& start, const Point& end) {
                           return AreNear(from, to, start, end);
                         });
                     });
  }
  return meet || Covers(large, small) || Covers(small, large);
}

bool AreaGroups::Covers(uint32_t item, uint32_t other) const noexcept {
  const auto point = _areas->At(_items[other].first_vertex);
  if (!_items[item].box.Covers(point)) {
    return false;
  }
  if (const auto* const index = _indexes[item].get()) {
    return index->stripes
             .Locate(_areas->Xs(), _areas->Ys(), point, std::nullopt)
             .Merged() != Location::Exterior;
  }
  bool inside = false;
  for (const auto& run : RunsOf(_items[item])) {
    const auto crossings = CrossPath(
      {_areas->Xs() + run.first, _areas->Ys() + run.first, run.size}, point);
    SDB_ASSERT(!crossings.on_edge);
    inside ^= crossings.odd;
  }
  return inside;
}

}  // namespace irs::geo
