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
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/loser_tree.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs {

class TermMerge {
 public:
  TermMerge() = default;
  TermMerge(const TermMerge&) = delete;
  TermMerge& operator=(const TermMerge&) = delete;

  template<typename FirstOf>
  void Start(size_t inputs, FirstOf&& first_of) {
    _leaves.clear();
    _leaves.reserve(inputs);
    for (size_t input = 0; input < inputs; ++input) {
      if (const std::optional<bytes_view> term = first_of(input)) {
        _leaves.push_back({.term = *term, .input = input});
      }
    }
    Build();
  }

  void Advance(size_t input, std::optional<bytes_view> term) {
    const size_t at = LeafOf(_tree.Winner());
    Leaf& leaf = _leaves[at];
    SDB_ASSERT(leaf.input == input);
    if (term) {
      leaf.term = *term;
      _tree.Replay(at, MakeHead(KeyOf(*term), at));
      return;
    }
    leaf.done = true;
    if (2 * --_live > _leaves.size()) {
      _tree.Replay(at, MakeHead(kFinished, at));
      return;
    }
    std::erase_if(_leaves, [](const Leaf& each) { return each.done; });
    Build();
  }

  bool Done() const noexcept { return KeyOf(_tree.Winner()) == kFinished; }

  bytes_view Least() const noexcept {
    return _leaves[LeafOf(_tree.Winner())].term;
  }

  void InputsOfLeast(TrackedVector<size_t>& inputs) const {
    const Head least = _tree.Winner();
    inputs.clear();
    _tree.VisitTies(
      LeafOf,
      [&](Head head) {
        return KeyOf(head) == KeyOf(least) &&
               (KeyHoldsTerm(KeyOf(head)) ||
                _leaves[LeafOf(head)].term == Least());
      },
      [&](Head head) { inputs.push_back(_leaves[LeafOf(head)].input); });
    absl::c_sort(inputs);
  }

 private:
  using Head = unsigned __int128;

  struct Leaf {
    bytes_view term;
    size_t input;
    bool done = false;
  };

  static constexpr size_t kKeyBytes = sizeof(uint64_t) - 1;
  static constexpr uint64_t kSizeMask = 0xFF;
  static constexpr uint64_t kLonger = kKeyBytes + 1;
  static constexpr uint64_t kFinished = std::numeric_limits<uint64_t>::max();

  static constexpr Head MakeHead(uint64_t key, uint64_t leaf) noexcept {
    return Head{key} << 64 | leaf;
  }
  static uint64_t KeyOf(bytes_view term) noexcept {
    return (HeadAt(term, 0) & ~kSizeMask) |
           std::min<uint64_t>(term.size(), kLonger);
  }
  static constexpr uint64_t KeyOf(Head head) noexcept {
    return static_cast<uint64_t>(head >> 64);
  }
  static constexpr uint64_t LeafOf(Head head) noexcept {
    return static_cast<uint64_t>(head);
  }
  static constexpr bool KeyHoldsTerm(uint64_t key) noexcept {
    return (key & kSizeMask) != kLonger;
  }

  struct Before {
    const TrackedVector<Leaf>* leaves;

    bool operator()(Head lhs, Head rhs) const noexcept {
      bool before = lhs < rhs;
      if (KeyOf(lhs) == KeyOf(rhs) && !KeyHoldsTerm(KeyOf(lhs))) {
        const auto order =
          (*leaves)[LeafOf(lhs)].term.compare((*leaves)[LeafOf(rhs)].term);
        before = order != 0 ? order < 0 : before;
      }
      return before;
    }
  };

  void Build() {
    _live = _leaves.size();
    _tree.Build(_live, [&](size_t leaf) {
      return MakeHead(leaf < _live ? KeyOf(_leaves[leaf].term) : kFinished,
                      leaf);
    });
  }

  TrackedVector<Leaf> _leaves;
  size_t _live = 0;
  ordering::LoserTree<Head, Before> _tree{Before{&_leaves}};
};

}  // namespace irs
