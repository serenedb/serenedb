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

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

struct EdgeTreeParts {
  static constexpr uint32_t kFanout = 8;

  struct Leaf {
    uint32_t first;
    uint32_t run;
    uint32_t edges;
    bool connected;
  };

  struct Node {
    bool operator==(const Node&) const = default;

    uint32_t level;
    uint32_t at;
  };

  struct Pair {
    Node left;
    Node right;
  };
};

template<uint32_t AtOnce = EdgeTreeParts::kFanout, typename OnLeaf>
bool AnyLeafOf(uint32_t run, uint32_t first, uint32_t size, bool connected,
               OnLeaf&& on_leaf) {
  const auto edges = connected ? size - 1 : size;
  for (uint32_t edge = 0; edge < edges; edge += AtOnce) {
    if (on_leaf(EdgeTreeParts::Leaf{
          .first = first + edge,
          .run = run,
          .edges = std::min(AtOnce, edges - edge),
          .connected = connected,
        })) {
      return true;
    }
  }
  return false;
}

template<typename BoxType>
class EdgeTreeOf : public EdgeTreeParts {
 public:
  void Clear() noexcept {
    _leaves.clear();
    _boxes.clear();
    _levels.clear();
    _runs = 0;
    _is_scattered = false;
  }

  template<typename BoxOfVertices>
  void AddRun(uint32_t run, uint32_t first, uint32_t size, bool connected,
              BoxOfVertices&& box_of) {
    const auto first_leaf = _leaves.size();
    AnyLeafOf(run, first, size, connected, [&](const Leaf& leaf) {
      _leaves.push_back(leaf);
      _boxes.push_back(
        box_of(leaf.first, leaf.first + leaf.edges + (connected ? 1 : 0)));
      return false;
    });
    ++_runs;
    if (!connected) {
      SplitScattered(first_leaf, box_of);
    }
  }

  template<typename OrderOf>
  void FinishBy(OrderOf&& order_of) {
    if (_runs > kFanout || _is_scattered) {
      OrderLeaves(order_of(std::span<const BoxType>{_boxes}));
    }
    _levels.assign(1, 0);
    auto first = uint32_t{0};
    auto count = static_cast<uint32_t>(_boxes.size());
    while (count > 1) {
      _levels.push_back(first + count);
      for (uint32_t at = 0; at < count; at += kFanout) {
        auto box = BoxType::Nothing();
        for (auto child = at; child != std::min(at + kFanout, count); ++child) {
          box.Add(_boxes[first + child]);
        }
        _boxes.push_back(box);
      }
      first += count;
      count = static_cast<uint32_t>(_boxes.size()) - first;
    }
  }

  bool IsEmpty() const noexcept { return _leaves.empty(); }

  Node Root() const noexcept {
    return {static_cast<uint32_t>(_levels.size()) - 1, 0};
  }

  const BoxType& BoxOf(const Node& node) const noexcept {
    return _boxes[_levels[node.level] + node.at];
  }

  const Leaf& LeafOf(const Node& node) const noexcept {
    SDB_ASSERT(node.level == 0);
    return _leaves[node.at];
  }

  template<typename OnChild>
  void ForEachChild(const Node& node, OnChild&& on_child) const {
    SDB_ASSERT(node.level != 0);
    const auto level = node.level - 1;
    const auto end = _levels[node.level] - _levels[level];
    const auto first = node.at * kFanout;
    for (auto at = first; at != std::min(first + kFanout, end); ++at) {
      on_child(Node{level, at});
    }
  }

  template<typename Open, typename Meets, typename OnLeaf>
  bool AnyLeaf(Open& open, Meets&& meets, OnLeaf&& on_leaf) const {
    if (IsEmpty() || !meets(BoxOf(Root()))) {
      return false;
    }
    if (Root().level == 0) {
      return on_leaf(LeafOf(Root()));
    }
    open.assign(1, Root());
    while (!open.empty()) {
      const auto node = open.back();
      open.pop_back();
      if (node.level == 0) {
        if (on_leaf(LeafOf(node))) {
          return true;
        }
        continue;
      }
      ForEachChild(node, [&](const Node& child) {
        if (meets(BoxOf(child))) {
          open.push_back(child);
        }
      });
    }
    return false;
  }

  template<typename Meets, typename OnLeaf>
  void ForEachLeaf(std::vector<Node>& open, Meets&& meets,
                   OnLeaf&& on_leaf) const {
    AnyLeaf(open, meets, [&](const Leaf& leaf) {
      on_leaf(leaf);
      return false;
    });
  }

  template<typename Meets, typename OnLeaves>
  static void Join(const EdgeTreeOf& left, const EdgeTreeOf& right,
                   std::vector<Pair>& open, Meets&& meets,
                   OnLeaves&& on_leaves) {
    const bool same = &left == &right;
    const auto push = [&](const Node& left_node, const Node& right_node) {
      if (meets(left.BoxOf(left_node), right.BoxOf(right_node))) {
        open.emplace_back(left_node, right_node);
      }
    };
    open.clear();
    if (left.IsEmpty() || right.IsEmpty()) {
      return;
    }
    push(left.Root(), right.Root());
    while (!open.empty()) {
      const auto pair = open.back();
      open.pop_back();
      if (pair.left.level == 0 && pair.right.level == 0) {
        if (!on_leaves(left.LeafOf(pair.left), right.LeafOf(pair.right))) {
          return;
        }
      } else if (same && pair.left == pair.right) {
        left.ForEachChild(pair.left, [&](const Node& child) {
          left.ForEachChild(pair.right, [&](const Node& other) {
            if (child.at <= other.at) {
              push(child, other);
            }
          });
        });
      } else if (pair.left.level >= pair.right.level) {
        left.ForEachChild(pair.left,
                          [&](const Node& child) { push(child, pair.right); });
      } else {
        right.ForEachChild(pair.right,
                           [&](const Node& child) { push(pair.left, child); });
      }
    }
  }

 protected:
  void AddLeaf(const Leaf& leaf, const BoxType& box) {
    _leaves.push_back(leaf);
    _boxes.push_back(box);
    ++_runs;
  }

 private:
  template<typename BoxOfVertices>
  void SplitScattered(size_t first_leaf, BoxOfVertices&& box_of) {
    constexpr size_t kFewest = 8;
    constexpr double kMostScattered = 4;
    const auto leaves = _leaves.size() - first_leaf;
    if (leaves < kFewest) {
      return;
    }
    auto bounds = BoxType::Nothing();
    double reach = 0;
    for (auto at = first_leaf; at != _boxes.size(); ++at) {
      bounds.Add(_boxes[at]);
      reach += _boxes[at].Reach();
    }
    if (reach <= kMostScattered * std::sqrt(leaves) * bounds.Reach()) {
      return;
    }
    const auto run = _leaves[first_leaf].run;
    const auto first = _leaves[first_leaf].first;
    const auto end = _leaves.back().first + _leaves.back().edges;
    _leaves.resize(first_leaf);
    _boxes.resize(first_leaf);
    for (auto vertex = first; vertex != end; ++vertex) {
      _leaves.push_back(
        {.first = vertex, .run = run, .edges = 1, .connected = false});
      _boxes.push_back(box_of(vertex, vertex + 1));
    }
    _is_scattered = true;
  }

  void OrderLeaves(std::span<const uint32_t> order) {
    std::vector<Leaf> leaves;
    std::vector<BoxType> boxes;
    leaves.reserve(order.size());
    boxes.reserve(order.size());
    for (const auto leaf : order) {
      leaves.push_back(_leaves[leaf]);
      boxes.push_back(_boxes[leaf]);
    }
    _leaves.swap(leaves);
    _boxes.swap(boxes);
  }

  std::vector<Leaf> _leaves;
  std::vector<BoxType> _boxes;
  std::vector<uint32_t> _levels;
  uint32_t _runs = 0;
  bool _is_scattered = false;
};

class EdgeTree : public EdgeTreeOf<Box> {
 public:
  void Add(uint32_t run, uint32_t first, uint32_t size, bool connected,
           const double* xs, const double* ys);
  void Add(uint32_t run, const Box& box) {
    AddLeaf({.first = run, .run = run, .edges = 1, .connected = false}, box);
  }
  void Finish();
};

struct EdgeAt {
  uint32_t edge;
  uint32_t run;
};

class EdgePairs {
 public:
  void Fill(const double* xs, const double* ys, uint32_t vertices);

  Box BoxOf(uint32_t edge) const noexcept {
    return {{_low_xs[edge], _low_ys[edge]}, {_high_xs[edge], _high_ys[edge]}};
  }

  template<typename OnPair>
  void ForEach(const EdgeTree& tree, double margin, OnPair&& on_pair) {
    EdgeTree::Join(
      tree, tree, _open,
      [&](const Box& left, const Box& right) {
        return left.low.x - margin <= right.high.x &&
               left.high.x + margin >= right.low.x &&
               left.low.y - margin <= right.high.y &&
               left.high.y + margin >= right.low.y;
      },
      [&](const EdgeTree::Leaf& left, const EdgeTree::Leaf& right) {
        const auto* __restrict low_xs = _low_xs.data() + right.first;
        const auto* __restrict low_ys = _low_ys.data() + right.first;
        const auto* __restrict high_xs = _high_xs.data() + right.first;
        const auto* __restrict high_ys = _high_ys.data() + right.first;
        for (uint32_t at = 0; at != left.edges; ++at) {
          const auto edge = left.first + at;
          const auto low_x = _low_xs[edge] - margin;
          const auto low_y = _low_ys[edge] - margin;
          const auto high_x = _high_xs[edge] + margin;
          const auto high_y = _high_ys[edge] + margin;
          uint32_t meets = 0;
          for (uint32_t other = 0; other != right.edges; ++other) {
            const bool meet =
              (low_xs[other] <= high_x) & (high_xs[other] >= low_x) &
              (low_ys[other] <= high_y) & (high_ys[other] >= low_y);
            meets |= uint32_t{meet} << other;
          }
          if (left.first == right.first) {
            meets &= ~uint32_t{0} << (at + 1);
          }
          for (; meets != 0; meets &= meets - 1) {
            if (!on_pair(
                  EdgeAt{edge, left.run},
                  EdgeAt{right.first + std::countr_zero(meets), right.run})) {
              return false;
            }
          }
        }
        return true;
      });
  }

 private:
  ScratchVector<double> _low_xs;
  ScratchVector<double> _low_ys;
  ScratchVector<double> _high_xs;
  ScratchVector<double> _high_ys;
  std::vector<EdgeTree::Pair> _open;
};

}  // namespace irs::geo
