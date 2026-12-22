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

#include <cstddef>
#include <cstdint>
#include <functional>
#include <span>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/ordering/loser_tree.hpp"

namespace irs::ordering {

template<typename T, typename Better = std::greater<>>
class TopValues {
 public:
  explicit TopValues(size_t k, Better better = {})
    : _k{k}, _better{better}, _tree{WorstFirst{better}} {
    SDB_ASSERT(k != 0);
  }

  bool Full() const { return _full; }
  size_t Size() const { return _full ? _k : _values.size(); }
  const T& Worst() const {
    SDB_ASSERT(_full);
    return _tree.Winner().value;
  }

  bool Admits(const T& value) const {
    return !_full || _better(value, _tree.Winner().value);
  }

  size_t NextSlot() const {
    return _full ? _tree.Winner().slot : _values.size();
  }

  void Take(const T& value) {
    const Node node{value, static_cast<uint32_t>(NextSlot())};
    if (_full) {
      _tree.Replay(node.slot, node);
      return;
    }
    _values.push_back(node);
    if (_values.size() == _k) {
      _tree.Build(_k, [&](size_t leaf) { return _values[leaf]; });
      _values.clear();
      _full = true;
    }
  }

  bool Push(const T& value) {
    if (!Admits(value)) {
      return false;
    }
    Take(value);
    return true;
  }

  template<typename Visit>
  void VisitValues(Visit visit) const {
    for (const Node& node : _full ? _tree.Nodes() : std::span{_values}) {
      visit(node.value);
    }
  }

 private:
  struct Node {
    T value;
    uint32_t slot;
  };

  struct WorstFirst {
    [[no_unique_address]] Better better;

    bool operator()(const Node& other, const Node& current) const {
      return better(current.value, other.value);
    }
  };

  size_t _k;
  [[no_unique_address]] Better _better;
  LoserTree<Node, WorstFirst> _tree;
  std::vector<Node> _values;
  bool _full = false;
};

}  // namespace irs::ordering
