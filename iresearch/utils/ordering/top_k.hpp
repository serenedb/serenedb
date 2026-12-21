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
#include <bit>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/ordering/loser_tree.hpp"
#include "iresearch/utils/ordering/radix_sort.hpp"
#include "iresearch/utils/ordering/select.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/ordering/tuning.hpp"
#include "iresearch/utils/shared.hpp"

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

struct TopNode {
  uint64_t words[2];

  static TopNode Of(const WordRow& row, uint32_t leaf) {
    return {{row.word, row.row << 32 | leaf}};
  }

  WordRow Row() const { return {words[0], words[1] >> 32}; }
  uint32_t Leaf() const { return static_cast<uint32_t>(words[1]); }
};

template<typename Keys>
struct WorstRowFirst {
  [[no_unique_address]] Keys keys;
  size_t depth;
  bool last;

  explicit WorstRowFirst(Keys keys, size_t depth = 0)
    : keys{keys}, depth{depth}, last{TiedWordsAreEqual(keys, depth)} {}

  static uint64_t Rank(TopNode node) { return ~node.words[0]; }

  bool Undecided(TopNode lhs, TopNode rhs) const {
    return !last && lhs.words[0] == rhs.words[0];
  }

  bool operator()(TopNode other, TopNode current) const {
    return Undecided(other, current)
             ? keys.LessFrom(depth)(current.Row(), other.Row())
             : Rank(other) < Rank(current);
  }
};

template<typename Keys>
class TopRows {
 public:
  TopRows(size_t k, Keys keys)
    : _k{k}, _keys{keys}, _tree{WorstRowFirst<Keys>{keys}} {}

  bool Full() const { return _full; }
  size_t Size() const { return _full ? _k : _rows.size(); }
  WordRow Worst() const {
    SDB_ASSERT(_full);
    const WordRow worst = _in_tree    ? _tree.Winner().Row()
                          : _in_order ? _rows[_first]
                                      : _rows[_k - 1];
    return _shared.empty() ? worst : WordRow{_shared.front().word, worst.row};
  }

  bool Add(std::span<WordRow> rows) {
    return Add(rows, [](uint64_t) {});
  }

  template<typename Dropped>
  bool Add(std::span<WordRow> rows, Dropped dropped) {
    if (rows.empty()) {
      return false;
    }
    const bool shares = Descend(rows);
    if (_in_order && Follow(rows, dropped)) {
      return Tells(rows.size());
    }
    LeaveOrder();
    if (_full && shares &&
        rows.size() * std::bit_width(_k) <= tuning::kReplayedShare * _k) {
      return Replay(rows, dropped);
    }
    TakeRows();
    if (!shares) {
      Ascend();
    }
    _rows.insert(_rows.end(), rows.begin(), rows.end());
    if (_rows.size() < _k) {
      return false;
    }
    KeepBest(dropped);
    _entered = 0;
    return true;
  }

  template<typename Visit>
  void VisitRows(Visit visit) const {
    for (const WordRow& row : std::span{_rows}.subspan(_first)) {
      visit(row.row);
    }
    if (_in_tree) {
      for (const TopNode& node : _tree.Nodes()) {
        visit(node.Row().row);
      }
    }
  }

  template<typename Use>
  void Rewrite(Use use) {
    TakeRows();
    Ascend();
    use(std::span{_rows});
    _in_order = absl::c_is_sorted(
      _rows,
      [less = _keys.LessFrom(0)](const WordRow& lhs, const WordRow& rhs) {
        return less(rhs, lhs);
      });
    if (_full && !_in_order) {
      KeepBest([](uint64_t) {});
    }
  }

  void Clear() {
    _rows.clear();
    _shared.clear();
    _first = 0;
    _entered = 0;
    _full = false;
    _in_tree = false;
    _in_order = true;
  }

  std::vector<WordRow> TakeSorted() {
    TakeRows();
    RadixSortInPlace(std::span{_rows}, _keys, Depth());
    if (!_shared.empty()) {
      Ascend();
    } else if (_rows.size() > 1 && !_keys.LastForAll(0)) {
      _keys.Load(_rows.data(), _rows.size(), 0);
    }
    auto sorted = std::exchange(_rows, {});
    Clear();
    return sorted;
  }

 private:
  struct SharedWord {
    uint64_t word;
    size_t next;
  };

  size_t Depth() const { return _shared.empty() ? 0 : _shared.back().next; }

  bool Descend(std::span<WordRow> rows) const {
    for (const SharedWord& shared : _shared) {
      uint64_t differing = 0;
      for (const WordRow& row : rows) {
        differing |= row.word ^ shared.word;
      }
      if (differing != 0) {
        _keys.Load(rows.data(), rows.size(), 0);
        return false;
      }
      _keys.Load(rows.data(), rows.size(), shared.next);
    }
    return true;
  }

  void Ascend() {
    if (_shared.empty()) {
      return;
    }
    for (WordRow& row : _rows) {
      row.word = _shared.front().word;
    }
    _shared.clear();
  }

  bool Tells(size_t entered) {
    _entered += entered;
    if (!_full || _entered * tuning::kToldShare < _k) {
      return false;
    }
    _entered = 0;
    return true;
  }

  template<typename Dropped>
  bool Follow(std::span<const WordRow> rows, Dropped& dropped) {
    const auto less = _keys.LessFrom(0);
    const size_t turn = less(rows.front(), rows.back()) ? rows.size() - 1 : 0;
    const WordRow* last = _rows.empty() ? &rows[turn] : &_rows.back();
    for (size_t i = 0; i < rows.size(); ++i) {
      const WordRow& row = rows[turn == 0 ? i : turn - i];
      if (less(*last, row)) {
        return false;
      }
      last = &row;
    }
    for (size_t i = 0; i < rows.size(); ++i) {
      _rows.push_back(rows[turn == 0 ? i : turn - i]);
    }
    for (; _rows.size() - _first > _k; ++_first) {
      dropped(_rows[_first].row);
    }
    if (_first >= _k) {
      DropFirst();
    }
    _full = _rows.size() - _first == _k;
    return true;
  }

  void DropFirst() {
    _rows.erase(_rows.begin(), _rows.begin() + static_cast<ptrdiff_t>(
                                                 std::exchange(_first, 0)));
  }

  void LeaveOrder() {
    if (!std::exchange(_in_order, false)) {
      return;
    }
    DropFirst();
    if (_full) {
      std::swap(_rows.front(), _rows.back());
    }
  }

  bool AllTied() const {
    return absl::c_all_of(
      _rows, [&](const WordRow& row) { return row.word == _rows[0].word; });
  }

  template<typename Dropped>
  void KeepBest(Dropped dropped) {
    SelectRows(_rows.data(), _rows.size(), _k - 1, _keys, Depth());
    for (size_t i = _k; i < _rows.size(); ++i) {
      dropped(_rows[i].row);
    }
    _rows.resize(_k);
    _full = true;
    while (_k > 1 && !_keys.Last(_rows[0], Depth()) && AllTied()) {
      const size_t next = _keys.Next(_rows[0], Depth());
      _shared.push_back({_rows[0].word, next});
      _keys.Load(_rows.data(), _k, next);
    }
  }

  template<typename Dropped>
  bool Replay(std::span<const WordRow> rows, Dropped& dropped) {
    if (!_in_tree) {
      Build();
    }
    for (const WordRow& row : rows) {
      const TopNode worst = _tree.Winner();
      const TopNode node = TopNode::Of(row, worst.Leaf());
      if (!_tree.Wins(worst, node)) {
        dropped(row.row);
        continue;
      }
      dropped(worst.Row().row);
      _tree.Replay(worst.Leaf(), node);
      _ties += node.words[0] == worst.words[0];
      ++_entered;
    }
    if (_ties >= _k) {
      TakeRows();
      KeepBest(dropped);
    }
    return Tells(0);
  }

  void TakeRows() {
    DropFirst();
    if (!std::exchange(_in_tree, false)) {
      return;
    }
    _rows.reserve(_k);
    for (const TopNode& node : _tree.Nodes()) {
      _rows.push_back(node.Row());
    }
  }

  void Build() {
    if (const size_t depth = Depth(); depth != _tree.Order().depth) {
      _tree = LoserTree<TopNode, WorstRowFirst<Keys>>{
        WorstRowFirst<Keys>{_keys, depth}};
    }
    _tree.Build(_k, [&](size_t leaf) {
      return TopNode::Of(_rows[leaf], static_cast<uint32_t>(leaf));
    });
    _rows.clear();
    _ties = 0;
    _in_tree = true;
  }

  size_t _k;
  [[no_unique_address]] Keys _keys;
  LoserTree<TopNode, WorstRowFirst<Keys>> _tree;
  std::vector<WordRow> _rows;
  std::vector<SharedWord> _shared;
  size_t _first = 0;
  size_t _ties = 0;
  size_t _entered = 0;
  bool _full = false;
  bool _in_tree = false;
  bool _in_order = true;
};

}  // namespace irs::ordering
