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
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"

namespace irs::ordering {

template<typename Node>
struct NodeWords {
  using Word = std::conditional_t<sizeof(Node) % sizeof(uint64_t) == 0,
                                  uint64_t, uint32_t>;

  static constexpr size_t kCount = sizeof(Node) / sizeof(Word);
  static constexpr bool kSplits = !std::is_arithmetic_v<Node> &&
                                  std::is_trivially_copyable_v<Node> &&
                                  kCount * sizeof(Word) == sizeof(Node);

  using Words = std::array<Word, kCount>;
};

template<typename Node>
IRS_FORCE_INLINE void SelectNode(Node& to, bool first, const Node& a,
                                 const Node& b) {
  if constexpr (NodeWords<Node>::kSplits) {
    using Words = NodeWords<Node>::Words;
    const Words lhs = std::bit_cast<Words>(a);
    const Words rhs = std::bit_cast<Words>(b);
    to = [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
      return std::bit_cast<Node>(
        Words{(__builtin_unpredictable(first) ? lhs[I] : rhs[I])...});
    }(std::make_index_sequence<NodeWords<Node>::kCount>{});
  } else {
    to = __builtin_unpredictable(first) ? a : b;
  }
}

template<typename Node>
IRS_FORCE_INLINE void SwapNodes(Node& a, Node& b, bool swap) {
  if constexpr (NodeWords<Node>::kSplits) {
    using Words = NodeWords<Node>::Words;
    Words lhs = std::bit_cast<Words>(a);
    Words rhs = std::bit_cast<Words>(b);
    const auto mask = Opaque(-static_cast<NodeWords<Node>::Word>(swap));
    for (size_t i = 0; i < NodeWords<Node>::kCount; ++i) {
      const auto differing = (lhs[i] ^ rhs[i]) & mask;
      lhs[i] ^= differing;
      rhs[i] ^= differing;
    }
    a = std::bit_cast<Node>(lhs);
    b = std::bit_cast<Node>(rhs);
  } else if (swap) {
    std::swap(a, b);
  }
}

template<typename Node, typename Before>
IRS_FORCE_INLINE bool Precedes(const Node& lhs, const Node& rhs,
                               const Before& before) {
  if constexpr (requires { before.Rank(lhs); }) {
    if (!before.Undecided(lhs, rhs)) [[likely]] {
      return before.Rank(lhs) < before.Rank(rhs);
    }
  }
  return before(lhs, rhs);
}

template<typename Node, typename Before>
void BuildLosers(Node* nodes, size_t leaves, Node* winners,
                 const Before& before) {
  const auto child = [&](size_t at) -> const Node& {
    return at < leaves ? winners[at] : nodes[at - leaves];
  };
  for (size_t at = leaves; at-- > 1;) {
    Node winner = child(2 * at);
    Node loser = child(2 * at + 1);
    SwapNodes(winner, loser, Precedes(loser, winner, before));
    winners[at] = winner;
    nodes[at] = loser;
  }
  if (leaves > 1) {
    nodes[0] = winners[1];
  }
}

template<typename Node, typename Before>
IRS_FORCE_INLINE void ReplayPath(Node* nodes, size_t at, Node current,
                                 const Before& before) {
  for (; at != 0; at >>= 1) {
    const Node other = nodes[at];
    const bool wins = before(other, current);
    SelectNode(nodes[at], wins, current, other);
    SelectNode(current, wins, other, current);
  }
  nodes[0] = current;
}

template<typename Node, typename Before>
IRS_NO_INLINE void ReplayTiedPath(Node* nodes, size_t at, Node current,
                                  const Before& before) {
  ReplayPath(nodes, at, current, before);
}

template<typename Node, typename Before>
IRS_FORCE_INLINE void ReplayLosers(Node* nodes, size_t leaves, size_t leaf,
                                   Node current, const Before& before) {
  size_t at = (leaves + leaf) >> 1;
  if constexpr (requires { before.Rank(current); }) {
    for (; at != 0; at >>= 1) {
      const Node other = nodes[at];
      if (before.Undecided(other, current)) [[unlikely]] {
        return ReplayTiedPath(nodes, at, current, before);
      }
      const bool wins = before.Rank(other) < before.Rank(current);
      SelectNode(nodes[at], wins, current, other);
      SelectNode(current, wins, other, current);
    }
    nodes[0] = current;
  } else {
    ReplayPath(nodes, at, current, before);
  }
}

template<typename Node, typename Before>
class LoserTree {
 public:
  explicit LoserTree(Before before) : _before{before} {}

  template<typename NodeOf>
  LoserTree(size_t leaves, Before before, NodeOf&& node_of)
    : LoserTree{before} {
    Build(leaves, node_of);
  }

  template<typename NodeOf>
  void Build(size_t leaves, NodeOf&& node_of) {
    _leaves = std::max<size_t>(leaves, 1);
    _nodes.resize(2 * _leaves);
    Node* const nodes = _nodes.data();
    for (size_t leaf = 0; leaf < _leaves; ++leaf) {
      nodes[leaf] = node_of(leaf);
    }
    BuildLosers(nodes, _leaves, nodes + _leaves, _before);
  }

  const Before& Order() const { return _before; }
  const Node& Winner() const { return _nodes[0]; }

  std::span<const Node> Nodes() const { return {_nodes.data(), _leaves}; }

  std::span<Node> Dissolve(size_t nodes) {
    _leaves = 0;
    _nodes.resize(std::max(nodes, _nodes.size()));
    return std::span{_nodes}.first(nodes);
  }

  bool Wins(const Node& other, const Node& current) const {
    return _before(other, current);
  }

  template<typename LeafOf, typename Tied, typename Visit>
  void VisitTies(LeafOf leaf_of, Tied tied, Visit visit) const {
    const auto walk = [&](this const auto& self, const Node& node,
                          size_t top) -> void {
      visit(node);
      for (size_t at = (_leaves + leaf_of(node)) >> 1; at != top; at >>= 1) {
        if (tied(_nodes[at])) {
          self(_nodes[at], at);
        }
      }
    };
    walk(Winner(), 0);
  }

  Node RunnerUp(size_t leaf, Node none) const {
    size_t at = (_leaves + leaf) >> 1;
    if (at == 0) {
      return none;
    }
    Node best = _nodes[at];
    while ((at >>= 1) != 0) {
      const Node other = _nodes[at];
      SelectNode(best, Precedes(other, best, _before), other, best);
    }
    return best;
  }

  IRS_FORCE_INLINE void Replay(size_t leaf, Node current) {
    ReplayLosers(_nodes.data(), _leaves, leaf, current, _before);
  }

 private:
  size_t _leaves = 0;
  ScratchVector<Node> _nodes;
  [[no_unique_address]] Before _before;
};

}  // namespace irs::ordering
