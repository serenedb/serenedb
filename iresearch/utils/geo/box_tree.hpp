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

#include <absl/base/optimization.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <vector>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/float_box.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

struct ShapePair {
  uint32_t row;
  uint32_t entry;
};

template<size_t Axes>
class BoxTree {
 public:
  using Box = FloatBox<Axes>;

  static constexpr uint32_t kFanout = 16;
  static constexpr size_t kMostLevels = 8;

  struct Node {
    uint32_t MeetingWith(const Box& box) const noexcept {
      using Lanes = simd::Vec<float, kFanout>;
      auto meets = simd::Load<Lanes>(low[0].data()) <= box.high[0];
      meets &= simd::Load<Lanes>(high[0].data()) >= box.low[0];
      for (size_t axis = 1; axis != Axes; ++axis) {
        meets &= simd::Load<Lanes>(low[axis].data()) <= box.high[axis];
        meets &= simd::Load<Lanes>(high[axis].data()) >= box.low[axis];
      }
      return simd::MoveMask(meets);
    }

    std::array<float, kFanout> SquaredGapsTo(const Box& box) const noexcept {
      using Lanes = simd::Vec<float, kFanout>;
      constexpr auto kInfinity = std::numeric_limits<float>::infinity();
      constexpr auto kLargest = std::numeric_limits<float>::max();
      Lanes sum{};
      for (size_t axis = 0; axis != Axes; ++axis) {
        const auto below = box.low[axis] - simd::Load<Lanes>(high[axis].data());
        const auto above = simd::Load<Lanes>(low[axis].data()) - box.high[axis];
        auto gap = below > above ? below : above;
        gap = gap > 0 ? gap : Lanes{};
        sum += gap * gap;
      }
      const auto first = simd::Load<Lanes>(low[0].data());
      sum = sum < kLargest ? sum : Lanes{} + kLargest;
      sum = first < kInfinity ? sum : Lanes{} + kInfinity;
      return std::bit_cast<std::array<float, kFanout>>(sum);
    }

    Box Bounds() const noexcept {
      auto bounds = Box::Nothing();
      for (size_t axis = 0; axis != Axes; ++axis) {
        auto lowest = bounds.low[axis];
        auto highest = bounds.high[axis];
        for (uint32_t child = 0; child != kFanout; ++child) {
          lowest = low[axis][child] < lowest ? low[axis][child] : lowest;
          highest = high[axis][child] > highest ? high[axis][child] : highest;
        }
        bounds.low[axis] = lowest;
        bounds.high[axis] = highest;
      }
      return bounds;
    }

    std::array<std::array<float, kFanout>, Axes> low;
    std::array<std::array<float, kFanout>, Axes> high;
  };

  template<typename BoxAt>
  BoxTree(uint32_t entries, BoxAt&& box_at, duckdb::Allocator& allocator,
          Parallel parallel) {
    SDB_ASSERT(entries != 0);
    std::vector<uint32_t> sizes;
    size_t nodes = 0;
    for (auto size = entries; sizes.empty() || size != 1;) {
      size = (size - 1) / kFanout + 1;
      sizes.push_back(size);
      nodes += size;
    }
    _memory = allocator.Allocate(nodes * sizeof(Node));
    auto* level = reinterpret_cast<Node*>(_memory.get());
    Fill(level, sizes[0], entries, box_at, parallel);
    _levels.push_back(level);
    for (size_t above = 1; above != sizes.size(); ++above) {
      const auto* const below = level;
      level += sizes[above - 1];
      Fill(
        level, sizes[above], sizes[above - 1],
        [&](uint32_t node) { return below[node].Bounds(); }, parallel);
      _levels.push_back(level);
    }
    SDB_ASSERT(_levels.size() <= kMostLevels);
    _bounds = level->Bounds();
  }

  const Box& Bounds() const noexcept { return _bounds; }
  size_t Levels() const noexcept { return _levels.size(); }
  const Node* Level(size_t level) const noexcept { return _levels[level]; }
  Box BoxOf(uint32_t entry) const noexcept {
    const auto& node = _levels[0][entry / kFanout];
    const auto child = entry % kFanout;
    Box box;
    for (size_t axis = 0; axis != Axes; ++axis) {
      box.low[axis] = node.low[axis][child];
      box.high[axis] = node.high[axis][child];
    }
    return box;
  }

 private:
  template<typename BoxAt>
  static void Fill(Node* nodes, uint32_t count, uint32_t children,
                   BoxAt&& box_at, Parallel parallel) {
    constexpr uint32_t kNodesPerTask = 1024;
    parallel((count - 1) / kNodesPerTask + 1, [&](size_t task) {
      const auto begin = static_cast<uint32_t>(task) * kNodesPerTask;
      const auto end = std::min(count, begin + kNodesPerTask);
      for (auto at = begin; at != end; ++at) {
        const auto first = at * kFanout;
        const auto size = std::min(kFanout, children - first);
        auto& node = nodes[at];
        for (uint32_t child = 0; child != size; ++child) {
          const Box box = box_at(first + child);
          for (size_t axis = 0; axis != Axes; ++axis) {
            node.low[axis][child] = box.low[axis];
            node.high[axis][child] = box.high[axis];
          }
        }
        for (size_t axis = 0; axis != Axes; ++axis) {
          std::fill(node.low[axis].begin() + size, node.low[axis].end(), kNone);
          std::fill(node.high[axis].begin() + size, node.high[axis].end(),
                    kNone);
        }
      }
    });
  }

  static constexpr auto kNone = std::numeric_limits<float>::quiet_NaN();

  duckdb::AllocatedData _memory;
  std::vector<const Node*> _levels;
  Box _bounds;
};

template<size_t Axes>
class BoxWalk {
 public:
  using Tree = BoxTree<Axes>;
  using Box = typename Tree::Box;

  void Begin(const Tree& tree, const Box* boxes,
             std::span<const uint32_t> rows) {
    _tree = &tree;
    _boxes = boxes;
    _level = tree.Levels() - 1;
    auto& open = _open[_level];
    auto* const pairs = RoomFor(open.pairs, rows.size());
    for (size_t at = 0; at != rows.size(); ++at) {
      pairs[at] = {rows[at], 0};
    }
    open.next = 0;
    open.end = rows.size();
  }

  template<typename IsSkipped>
  size_t Next(std::span<ShapePair> pairs, IsSkipped&& is_skipped) {
    SDB_ASSERT(pairs.size() >= Tree::kFanout);
    size_t found = 0;
    while (true) {
      auto& open = _open[_level];
      if (open.next == open.end) {
        if (_level + 1 == _tree->Levels()) {
          return found;
        }
        ++_level;
        continue;
      }
      if (_level == 0) {
        while (open.next != open.end) {
          if (pairs.size() - found < Tree::kFanout) {
            return found;
          }
          found = Expand(open, pairs.data(), found, is_skipped);
        }
        continue;
      }
      constexpr size_t kPairsAtOnce = 128;
      const auto end = std::min(open.end, open.next + kPairsAtOnce);
      auto& below = _open[_level - 1];
      auto* const children = RoomFor(below.pairs, kPairsAtOnce * Tree::kFanout);
      below.next = 0;
      below.end = 0;
      while (open.next != end) {
        below.end = Expand(open, children, below.end, is_skipped);
      }
      --_level;
    }
  }

 private:
  struct Open {
    ScratchVector<ShapePair> pairs;
    size_t next = 0;
    size_t end = 0;
  };

  template<typename IsSkipped>
  IRS_FORCE_INLINE size_t Expand(Open& open, ShapePair* out, size_t count,
                                 IsSkipped& is_skipped) {
    constexpr size_t kAhead = 8;
    const auto* const nodes = _tree->Level(_level);
    if (open.next + kAhead < open.end) {
      const auto* const node = reinterpret_cast<const char*>(
        &nodes[open.pairs[open.next + kAhead].entry]);
      for (size_t at = 0; at < sizeof(typename Tree::Node);
           at += ABSL_CACHELINE_SIZE) {
        __builtin_prefetch(node + at);
      }
    }
    const auto [row, node] = open.pairs[open.next++];
    if (is_skipped(row)) {
      return count;
    }
    const auto first = node * Tree::kFanout;
    for (auto meets = nodes[node].MeetingWith(_boxes[row]); meets != 0;
         meets &= meets - 1) {
      out[count++] = {row,
                      first + static_cast<uint32_t>(std::countr_zero(meets))};
    }
    return count;
  }

  const Tree* _tree = nullptr;
  const Box* _boxes = nullptr;
  size_t _level = 0;
  std::array<Open, Tree::kMostLevels> _open;
};

}  // namespace irs::geo
