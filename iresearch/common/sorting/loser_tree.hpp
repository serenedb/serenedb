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

#include <vector>

#include "iresearch/common/constants.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/utils/shared.hpp"

namespace duckdb {

struct LoserTreeIndex {
  using Node = idx_t;

  static constexpr bool Keyed() { return false; }
  static constexpr Node None() { return DConstants::INVALID_INDEX; }
  static constexpr idx_t Leaf(Node node) { return node; }
};

template<typename TRAITS = LoserTreeIndex>
struct LoserTree {
  using Node = typename TRAITS::Node;

  std::vector<Node> losers;
  Node winner = TRAITS::None();

  IRS_FORCE_INLINE idx_t Match(const Node& node) const {
    return (losers.size() + TRAITS::Leaf(node)) >> 1;
  }

  template<typename NODE_OF, typename BEFORE>
  void Build(idx_t leaves, NODE_OF&& node_of, BEFORE&& before) {
    losers.assign(leaves, TRAITS::None());
    Node* IRS_RESTRICT const tree = losers.data();
    for (idx_t leaf = 0; leaf != leaves; ++leaf) {
      Node current = node_of(leaf);
      bool parked = false;
      for (auto node = Match(current); node != 0; node >>= 1) {
        const Node slot = tree[node];
        if (TRAITS::Leaf(slot) == TRAITS::Leaf(TRAITS::None())) {
          tree[node] = current;
          parked = true;
          break;
        }
        const bool win = before(slot, KeyOf(current));
        tree[node] = win ? current : slot;
        current = win ? slot : current;
      }
      if (!parked) {
        winner = current;
      }
    }
  }

  template<typename BEFORE>
  IRS_FORCE_INLINE void Replay(Node current, BEFORE&& before) {
    Node* IRS_RESTRICT const tree = losers.data();
    auto key = KeyOf(current);
    for (auto node = Match(current); node != 0; node >>= 1) {
      const Node loser = tree[node];
      const bool win = before(loser, key);
      tree[node] = win ? current : loser;
      current = win ? loser : current;
      if constexpr (TRAITS::Keyed()) {
        key = win ? TRAITS::Key(loser) : key;
      } else {
        key = current;
      }
    }
    winner = current;
  }

  template<typename TIED, typename VISIT>
  void VisitTies(TIED&& tied, VISIT&& visit) const {
    const auto walk = [&](this const auto& self, const Node& node,
                          idx_t top) -> void {
      visit(node);
      for (auto at = Match(node); at != top; at >>= 1) {
        if (tied(losers[at])) {
          self(losers[at], at);
        }
      }
    };
    walk(winner, 0);
  }

 private:
  IRS_FORCE_INLINE static auto KeyOf(const Node& node) {
    if constexpr (TRAITS::Keyed()) {
      return TRAITS::Key(node);
    } else {
      return node;
    }
  }
};

}  // namespace duckdb
