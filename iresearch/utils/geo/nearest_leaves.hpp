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
#include <cstdint>
#include <optional>
#include <vector>

#include "iresearch/utils/geo/area_locator.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"

namespace irs::geo {

struct LeafPair {
  double bound;
  EdgeTreeParts::Node left;
  EdgeTreeParts::Node right;
};

template<typename Shape, typename Holds>
std::optional<uint32_t> FindCorner(const Shape& shape, Holds&& holds) {
  for (const auto& run : shape.Runs()) {
    if (run.role == Role::Hole) {
      continue;
    }
    const auto corners = run.role == Role::Point ? run.size : 1;
    for (auto at = run.first; at != run.first + corners; ++at) {
      if (holds(shape.At(at))) {
        return at;
      }
    }
  }
  return std::nullopt;
}

template<uint32_t AtOnce, typename Shape, typename OnLeaf>
bool AnyLeaf(const Shape& shape, OnLeaf&& on_leaf) {
  const auto runs = shape.Runs();
  for (uint32_t at = 0; at != runs.size(); ++at) {
    const auto& run = runs[at];
    if (AnyLeafOf<AtOnce>(at, run.first, run.size, run.role != Role::Point,
                          on_leaf)) {
      return true;
    }
  }
  return false;
}

template<typename Shape, typename Closest>
void VisitLeafPairs(const Shape& left, const Shape& right,
                    std::vector<LeafPair>& pairs, Closest& closest) {
  using Leaf = EdgeTreeParts::Leaf;
  using Node = EdgeTreeParts::Node;
  constexpr uint64_t kFewPairs = 256;
  if (uint64_t{left.VertexCount()} * right.VertexCount() <= kFewPairs) {
    const bool may_cross = closest.MayCross();
    constexpr auto kAtOnce = [] {
      if constexpr (requires { Closest::kEdgesAtOnce; }) {
        return Closest::kEdgesAtOnce;
      } else {
        return EdgeTreeParts::kFanout;
      }
    }();
    AnyLeaf<kAtOnce>(left, [&](const Leaf& own) {
      return AnyLeaf<kAtOnce>(right, [&](const Leaf& other) {
        return closest.Look(own, other, may_cross);
      });
    });
    return;
  }
  const auto& left_tree = left.Tree();
  const auto& right_tree = right.Tree();
  const auto farther = [](const LeafPair& a, const LeafPair& b) {
    return a.bound > b.bound;
  };
  const auto push = [&](const Node& left_node, const Node& right_node) {
    const auto bound =
      closest.Bound(left_tree.BoxOf(left_node), right_tree.BoxOf(right_node));
    if (bound < closest.Limit()) {
      pairs.push_back({bound, left_node, right_node});
      absl::c_push_heap(pairs, farther);
    }
  };
  pairs.clear();
  push(left_tree.Root(), right_tree.Root());
  while (!pairs.empty()) {
    absl::c_pop_heap(pairs, farther);
    const auto pair = pairs.back();
    pairs.pop_back();
    if (pair.bound >= closest.Limit()) {
      break;
    }
    if (pair.left.level != 0 || pair.right.level != 0) {
      if (pair.left.level >= pair.right.level) {
        left_tree.ForEachChild(
          pair.left, [&](const Node& child) { push(child, pair.right); });
      } else {
        right_tree.ForEachChild(
          pair.right, [&](const Node& child) { push(pair.left, child); });
      }
      continue;
    }
    const bool may_cross =
      pair.bound == 0 && left_tree.BoxOf(pair.left).SquaredDistance(
                           right_tree.BoxOf(pair.right)) == 0;
    if (closest.Look(left_tree.LeafOf(pair.left), right_tree.LeafOf(pair.right),
                     may_cross)) {
      break;
    }
  }
}

}  // namespace irs::geo
