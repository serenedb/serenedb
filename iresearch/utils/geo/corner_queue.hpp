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

#pragma once

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <optional>
#include <vector>

#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

struct Corner {
  double area;
  uint32_t vertex;
  uint32_t before;
  uint32_t after;
};

class CornerQueue {
 public:
  void Reset(uint32_t vertices) {
    _before.resize(vertices);
    _after.resize(vertices);
    _dropped.assign(vertices, 0);
    _queue.clear();
  }

  void Clear() noexcept { _queue.clear(); }

  void Link(uint32_t before, uint32_t after) noexcept {
    _after[before] = after;
    _before[after] = before;
  }

  uint32_t Before(uint32_t vertex) const noexcept { return _before[vertex]; }
  uint32_t After(uint32_t vertex) const noexcept { return _after[vertex]; }
  bool IsDropped(uint32_t vertex) const noexcept {
    return _dropped[vertex] != 0;
  }

  void Collect(double area, uint32_t vertex) {
    _queue.push_back({area, vertex, _before[vertex], _after[vertex]});
  }
  void Order() { absl::c_make_heap(_queue, IsLater); }

  void Offer(double area, uint32_t vertex) {
    Collect(area, vertex);
    absl::c_push_heap(_queue, IsLater);
  }

  std::optional<Corner> Next() {
    while (!_queue.empty()) {
      absl::c_pop_heap(_queue, IsLater);
      const auto corner = _queue.back();
      _queue.pop_back();
      if (_dropped[corner.vertex] == 0 &&
          _before[corner.vertex] == corner.before &&
          _after[corner.vertex] == corner.after) {
        return corner;
      }
    }
    return std::nullopt;
  }

  void Drop(const Corner& corner) noexcept {
    _dropped[corner.vertex] = 1;
    Link(corner.before, corner.after);
  }

 private:
  static bool IsLater(const Corner& left, const Corner& right) noexcept {
    return left.area != right.area ? left.area > right.area
                                   : left.vertex > right.vertex;
  }

  ScratchVector<uint32_t> _before;
  ScratchVector<uint32_t> _after;
  std::vector<uint8_t> _dropped;
  std::vector<Corner> _queue;
};

struct Triangle {
  Triangle(const Point& from, const Point& at, const Point& to) noexcept
    : from{from},
      at{at},
      to{to},
      box{Box::Of(from, to)},
      turn{Side(from, at, to)} {
    box.Add(at);
  }

  double Area() const noexcept {
    return std::abs((at.x - from.x) * (to.y - from.y) -
                    (at.y - from.y) * (to.x - from.x)) /
           2;
  }

  bool MayHold(const Box& other) const noexcept {
    return box.Meets(other) && (turn == 0 || !(IsBeside(other, from, at) ||
                                               IsBeside(other, at, to) ||
                                               IsBeside(other, to, from)));
  }

  bool Holds(const Point& point) const noexcept {
    const auto [least, most] = std::minmax(
      {Side(from, at, point), Side(at, to, point), Side(to, from, point)});
    return least * most >= 0;
  }

  template<typename PointAt, typename IsIgnored>
  bool HoldsAny(const EdgeTree& corners, std::vector<EdgeTree::Node>& open,
                PointAt&& point_at, IsIgnored&& is_ignored) const {
    return corners.AnyLeaf(
      open, [&](const Box& other) { return MayHold(other); },
      [&](const EdgeTree::Leaf& leaf) {
        for (auto vertex = leaf.first; vertex != leaf.first + leaf.edges;
             ++vertex) {
          const auto point = point_at(vertex);
          if (MayHold(Box::Of(point, point)) && !is_ignored(vertex) &&
              Holds(point)) {
            return true;
          }
        }
        return false;
      });
  }

  Point from;
  Point at;
  Point to;
  Box box;
  int turn;

  bool IsBeside(const Box& other, const Point& start,
                const Point& end) const noexcept {
    const auto dx = turn * (end.x - start.x);
    const auto dy = turn * (end.y - start.y);
    const auto right = (dx > 0 ? other.high.y : other.low.y) - start.y;
    const auto top = (dy > 0 ? other.low.x : other.high.x) - start.x;
    constexpr double kSlack = 1e-14;
    const auto across = dx * right;
    const auto along = dy * top;
    return across - along < -kSlack * (std::abs(across) + std::abs(along));
  }
};

}  // namespace irs::geo
