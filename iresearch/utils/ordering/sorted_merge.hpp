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
#include <cstring>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/ordering/loser_tree.hpp"
#include "iresearch/utils/ordering/merge_two.hpp"
#include "iresearch/utils/ordering/moves.hpp"
#include "iresearch/utils/ordering/radix_sorter.hpp"
#include "iresearch/utils/ordering/tuning.hpp"

namespace irs::ordering {

inline size_t WindowRows(size_t inputs, size_t fewest) {
  const size_t rows = std::clamp(tuning::kWindowTotal / inputs,
                                 tuning::kWindowLeast, tuning::kWindowRows);
  return std::max(std::min(rows, tuning::kWindowCached / inputs), fewest);
}

inline size_t SlotRows(size_t inputs, size_t fewest) {
  return inputs <= tuning::kRoomyInputs ? tuning::kWindowRows
                                        : WindowRows(inputs, fewest);
}

template<typename Item>
struct MergedRows {
  std::span<const Item> items;
  size_t input = 0;
  size_t begin = 0;
  size_t count = 0;

  bool Empty() const { return count == 0 && items.empty(); }
};

template<typename Source>
class SortedMerge {
 public:
  using Item = typename Source::Item;
  using Keys = typename Source::Keys;

  explicit SortedMerge(Source& source, size_t fewest = tuning::kWindowLeast)
    : _source{source},
      _keys{source.SortKeys()},
      _depth{source.Depth()},
      _less{_keys.LessFrom(_depth)},
      _tied_words_are_equal{_keys.LastForAll(_depth)},
      _fewest{fewest},
      _slot{SlotRows(source.Inputs(), fewest)},
      _cursors(source.Inputs()) {
    ShareSlots();
    if constexpr (!Source::kInMemory) {
      _items.resize(_slots);
    }
    _waiting.reserve(_cursors.size());
    for (size_t input = 0; input < _cursors.size(); ++input) {
      if (source.Known(input) != 0 || !source.Ended(input)) {
        _waiting.push_back({LeastOf(input), input});
      }
    }
    absl::c_make_heap(_waiting, Later());
  }

  SortedMerge(const SortedMerge&) = delete;
  SortedMerge& operator=(const SortedMerge&) = delete;

  MergedRows<Item> Next() {
    FinishGiven();
    while (true) {
      if (_in_windows) {
        if (const std::span<const Item> sorted = NextWindow();
            !sorted.empty()) {
          return {.items = sorted};
        }
        StartStretches();
      }
      if (!_has_tree) {
        BuildTree();
      }
      if (const std::span<const Item> sorted = NextStretches();
          !sorted.empty()) {
        return {.items = sorted};
      }
      if (const MergedRows<Item> stretch = NextStretch(); !stretch.Empty()) {
        return stretch;
      }
      _has_tree = false;
      if (_waiting.empty()) {
        return {};
      }
      OpenMore();
    }
  }

  template<typename OnStretch, typename OnItems>
  void Run(OnStretch&& on_stretch, OnItems&& on_items) {
    for (MergedRows<Item> rows = Next(); !rows.Empty(); rows = Next()) {
      if (rows.count != 0) {
        on_stretch(rows.input, rows.begin, rows.count);
      } else {
        on_items(rows.items);
      }
    }
  }

 private:
  static constexpr size_t kNone = ~size_t{0};

  struct Cursor {
    const Item* next = nullptr;
    const Item* end = nullptr;
    size_t row = 0;
    size_t slot = 0;
    size_t most = 0;
    double share = 1;

    size_t Left() const { return static_cast<size_t>(end - next); }
  };

  struct Waiting {
    Item least;
    size_t input;
  };

  struct RunHead {
    uint64_t word;
    uint64_t run;

    static constexpr uint64_t kDone = uint64_t{1} << 63;

    static RunHead Finished(uint64_t run) {
      return {~uint64_t{0}, kDone | run};
    }
    uint64_t Run() const { return run & ~kDone; }
    bool Done() const { return (run & kDone) != 0; }
  };

  struct HeadOrder {
    const SortedMerge& merge;

    static unsigned __int128 Rank(RunHead head) {
      return static_cast<unsigned __int128>(head.word) << 64 | head.run;
    }

    bool Undecided(RunHead lhs, RunHead rhs) const {
      return !merge._tied_words_are_equal && lhs.word == rhs.word;
    }

    bool operator()(RunHead lhs, RunHead rhs) const {
      return Undecided(lhs, rhs) && ((lhs.run | rhs.run) & RunHead::kDone) == 0
               ? merge.HeadBefore(lhs.run, rhs.run)
               : Rank(lhs) < Rank(rhs);
    }
  };

  struct StretchWatch {
    size_t rows = 0;
    size_t stretches = 0;
  };

  size_t SizeOf(size_t input) const {
    if constexpr (requires { _source.Size(input); }) {
      return _source.Size(input);
    } else {
      return _source.Known(input);
    }
  }

  void ShareSlots() {
    size_t rows = 0;
    for (size_t input = 0; input < _cursors.size(); ++input) {
      rows += SizeOf(input);
    }
    const double average = std::max(
      static_cast<double>(rows) / static_cast<double>(_cursors.size()), 1.0);
    for (size_t input = 0; input < _cursors.size(); ++input) {
      Cursor& cursor = _cursors[input];
      cursor.share = static_cast<double>(SizeOf(input)) / average;
      cursor.most = SharedRows(cursor, _slot);
      cursor.slot = std::exchange(_slots, _slots + cursor.most);
    }
  }

  size_t SharedRows(const Cursor& cursor, size_t window) const {
    return std::max(
      static_cast<size_t>(static_cast<double>(window) * cursor.share), _fewest);
  }

  size_t WindowOf(const Cursor& cursor) const {
    return std::min(SharedRows(cursor, _window), cursor.most);
  }

  Item LeastOf(size_t input) const {
    if constexpr (requires { _source.Least(input); }) {
      return _source.Least(input);
    } else {
      return _source.At(input, 0);
    }
  }

  const Item& LastLoaded(size_t input) const { return _cursors[input].end[-1]; }

  bool AllLoaded(size_t input) const {
    const Cursor& cursor = _cursors[input];
    return cursor.row + cursor.Left() == _source.Known(input) &&
           _source.Ended(input);
  }

  auto Later() const {
    return [this](const Waiting& lhs, const Waiting& rhs) {
      return _less(rhs.least, lhs.least);
    };
  }

  void SizeWindow(size_t open) {
    _window = std::min(WindowRows(std::max<size_t>(open, 1), _fewest), _slot);
  }

  void Open(size_t input) {
    _open.push_back(input);
    if (_cursors[input].Left() == 0) {
      Restart(input);
    }
  }

  size_t OpenNext() {
    absl::c_pop_heap(_waiting, Later());
    const size_t input = _waiting.back().input;
    _waiting.pop_back();
    SizeWindow(_open.size() + 1);
    Open(input);
    return input;
  }

  void OrderOpen(size_t ordered) {
    const auto added = _open.begin() + static_cast<ptrdiff_t>(ordered);
    if (_open.size() - ordered == 1) {
      std::rotate(std::upper_bound(_open.begin(), added, *added), added,
                  _open.end());
    } else if (added != _open.end()) {
      absl::c_sort(_open);
    }
  }

  void OpenMore() {
    DropFinished();
    const size_t ordered = _open.size();
    size_t left = std::max<size_t>(ordered / 4, 1);
    for (; left != 0 && !_waiting.empty(); --left) {
      OpenNext();
    }
    OrderOpen(ordered);
  }

  void Wait(std::span<const size_t> inputs) {
    const bool few = inputs.size() * tuning::kMostlyIdle < _waiting.size();
    for (const size_t input : inputs) {
      _waiting.push_back({*_cursors[input].next, input});
      if (few) {
        absl::c_push_heap(_waiting, Later());
      }
    }
    if (!few) {
      absl::c_make_heap(_waiting, Later());
    }
  }

  bool Finished(size_t input) const { return _cursors[input].Left() == 0; }

  void DropFinished() {
    std::erase_if(_open, [&](size_t input) { return Finished(input); });
  }

  Item* Slot(size_t input) { return _items.data() + _cursors[input].slot; }

  void Restart(size_t input) {
    Cursor& cursor = _cursors[input];
    if constexpr (Source::kInMemory) {
      cursor.next = _source.Row(input, cursor.row);
    } else {
      cursor.next = Slot(input);
    }
    cursor.end = cursor.next;
    Fill(input);
  }

  void Fill(size_t input) {
    Cursor& cursor = _cursors[input];
    const size_t window = WindowOf(cursor);
    if constexpr (Source::kInMemory) {
      cursor.end =
        cursor.next + std::min(window, _source.Known(input) - cursor.row);
    } else {
      const size_t kept = cursor.Left();
      if (kept > window / 2 || AllLoaded(input)) {
        return;
      }
      Item* const items = Slot(input);
      std::memmove(static_cast<void*>(items), cursor.next, kept * sizeof(Item));
      size_t size = kept;
      while (size != window) {
        const size_t loaded = _source.Load(input, cursor.row, cursor.row + size,
                                           window - size, items + size);
        if (loaded == 0) {
          break;
        }
        size += loaded;
      }
      cursor.next = items;
      cursor.end = items + size;
    }
  }

  void Advance(size_t input, size_t count) {
    Cursor& cursor = _cursors[input];
    cursor.row += count;
    if (count < cursor.Left()) {
      cursor.next += count;
    } else {
      Restart(input);
    }
  }

  RunHead Head(size_t run) const {
    if (run >= _open.size() || _cursors[_open[run]].Left() == 0) {
      return RunHead::Finished(run);
    }
    return {_keys.Word(*_cursors[_open[run]].next, _depth), run};
  }

  bool HeadBefore(size_t lhs, size_t rhs) const {
    const size_t left = _open[lhs];
    const size_t right = _open[rhs];
    return BeforeItem(left, *_cursors[right].next, right)(*_cursors[left].next);
  }

  auto BeforeItem(size_t input, const Item& limit, size_t rival) const {
    return [this, first = input < rival, &limit](const Item& item) {
      return first ? !_less(limit, item) : _less(item, limit);
    };
  }

  template<typename Before>
  size_t GallopFrom(size_t input, Before before) const {
    const Cursor& cursor = _cursors[input];
    const size_t count = GallopIndex(
      1, cursor.Left(), [&](size_t i) { return before(cursor.next[i]); });
    if (count < cursor.Left()) {
      return count;
    }
    const size_t window = WindowOf(cursor);
    const size_t first = cursor.row + count;
    return count +
           window *
             GallopIndex(
               0, (_source.Known(input) - first) / window, [&](size_t i) {
                 return before(_source.At(input, first + (i + 1) * window - 1));
               });
  }

  template<typename Count>
  size_t CountBeforeOthers(size_t run, Count count) const {
    const size_t input = _open[run];
    const RunHead limit = _tree.RunnerUp(run, RunHead::Finished(run));
    const Item* const least =
      _waiting.empty() ? nullptr : &_waiting.front().least;
    if (!limit.Done()) {
      const size_t rival = _open[limit.Run()];
      const Item& head = *_cursors[rival].next;
      if (!least || _less(head, *least)) {
        return count(BeforeItem(input, head, rival));
      }
    }
    return count(
      [&](const Item& item) { return !least || _less(item, *least); });
  }

  bool Blocked(size_t run) const {
    return !_waiting.empty() &&
           !_less(*_cursors[_open[run]].next, _waiting.front().least);
  }

  bool Limits(size_t input, size_t limiting) const {
    return !AllLoaded(input) &&
           (limiting == kNone || BeforeItem(input, LastLoaded(limiting),
                                            limiting)(LastLoaded(input)));
  }

  bool Reaches(size_t limiting, const Waiting& waiting) const {
    return limiting == kNone || !_less(LastLoaded(limiting), waiting.least);
  }

  size_t LimitingInput() {
    size_t limiting = kNone;
    for (const size_t input : _open) {
      limiting = Limits(input, limiting) ? input : limiting;
    }
    const size_t ordered = _open.size();
    while (!_waiting.empty() && Reaches(limiting, _waiting.front())) {
      if (_open.size() - ordered == tuning::kOpenedSingly) {
        return OpenReached(limiting, ordered);
      }
      const size_t input = OpenNext();
      limiting = Limits(input, limiting) ? input : limiting;
    }
    OrderOpen(ordered);
    return limiting;
  }

  size_t OpenReached(size_t limiting, size_t ordered) {
    const auto reached = absl::c_partition(
      _waiting,
      [&](const Waiting& waiting) { return !Reaches(limiting, waiting); });
    SizeWindow(_open.size() + static_cast<size_t>(_waiting.end() - reached));
    for (auto next = reached; next != _waiting.end(); ++next) {
      Open(next->input);
      limiting = Limits(next->input, limiting) ? next->input : limiting;
    }
    _waiting.erase(reached, _waiting.end());
    absl::c_make_heap(_waiting, Later());
    OrderOpen(ordered);
    return limiting;
  }

  size_t TakeWindow() {
    const size_t limiting = LimitingInput();
    Item* const items = RoomFor(_taken, _slots);
    _ends.clear();
    _idle.clear();
    _largest_share = 0;
    size_t size = 0;
    for (const size_t input : _open) {
      Cursor& cursor = _cursors[input];
      size_t count = cursor.Left();
      if (limiting != kNone && limiting != input) {
        const auto before = BeforeItem(input, LastLoaded(limiting), limiting);
        count = PartitionIndex(
          0, count, [&](size_t i) { return before(cursor.next[i]); });
      }
      if (count == 0) {
        if (!Finished(input)) {
          _idle.push_back(input);
        }
        continue;
      }
      detail::CopyItems(items + size, cursor.next, count);
      cursor.next += count;
      cursor.row += count;
      size += count;
      _largest_share = std::max(_largest_share, count);
      _ends.push_back(size);
    }
    return size;
  }

  size_t MergedInputs() const {
    if (_keys.LastForAll(_depth)) {
      return tuning::kMergedInputs;
    }
    return Keys::kReadsRows ? 2 : tuning::kMergedWideInputs;
  }

  std::span<const Item> SortTaken(size_t size) {
    Item* const items = _taken.data();
    Item* const spare = RoomFor(_spare, size);
    if constexpr (requires { Keys::kOnlyCompared; }) {
      return {MergePairwise(items, spare, std::span{_ends}, _less), size};
    } else {
      if (_ends.size() <= MergedInputs()) {
        return {MergePairwise(items, spare, std::span{_ends}, _less), size};
      }
      return {RadixSorter<Item, Keys>{_keys}.Sort(items, spare, size, _depth),
              size};
    }
  }

  std::span<const Item> NextWindow() {
    const size_t size = TakeWindow();
    if (size == 0) {
      return {};
    }
    const std::span<const Item> sorted = SortTaken(size);
    size_t stretches = 1;
    for (size_t i = 1; i < size; ++i) {
      stretches += !_source.Continues(sorted[i - 1], sorted[i]);
    }
    stretches = std::min(stretches, 2 * (size - _largest_share) + 1);
    const size_t cost = size + _open.size() * tuning::kOpenInputCost;
    _stays_in_windows = cost < stretches * tuning::kStretchCost;
    _window_cost =
      std::min(static_cast<double>(cost) / static_cast<double>(size),
               tuning::kMostWindowCost);
    _gave_window = true;
    return sorted;
  }

  void FinishGiven() {
    if (_gave_window) {
      _gave_window = false;
      RefillWindows();
      if (!_stays_in_windows) {
        StartStretches();
      }
    } else {
      if (const size_t count = std::exchange(_given, 0); count != 0) {
        Advance(_open[_run], count);
        _tree.Replay(_run, Head(_run));
      }
      WatchStretches();
    }
  }

  void RefillWindows() {
    if (_idle.size() * tuning::kMostlyIdle >
        _open.size() * (tuning::kMostlyIdle - 1)) {
      std::erase_if(_open, [&](size_t input) {
        return absl::c_binary_search(_idle, input);
      });
      Wait(_idle);
    }
    SizeWindow(_open.size());
    size_t open = 0;
    for (const size_t input : _open) {
      Fill(input);
      _open[open] = input;
      open += !Finished(input);
    }
    _open.resize(open);
  }

  void StartStretches() {
    _in_windows = false;
    _watch = {};
  }

  void BuildTree() {
    _tree.Build(_open.size(), [&](size_t run) { return Head(run); });
    _has_tree = true;
  }

  std::span<const Item> NextStretches() {
    Item* const items = RoomFor(_taken, tuning::kWindowTotal);
    size_t size = 0;
    size_t stretches = 0;
    while (size != tuning::kWindowTotal) {
      const RunHead& winner = _tree.Winner();
      if (winner.Done() || Blocked(winner.Run())) {
        break;
      }
      const size_t run = winner.Run();
      Cursor& cursor = _cursors[_open[run]];
      const size_t left = cursor.Left();
      const size_t before = CountBeforeOthers(run, [&](auto is_before) {
        return GallopIndex(
          1, left, [&](size_t i) { return is_before(cursor.next[i]); });
      });
      if (before == left && before >= tuning::kWindowStretch) {
        break;
      }
      const size_t count = std::min(before, tuning::kWindowTotal - size);
      detail::CopyItems(items + size, cursor.next, count);
      size += count;
      ++stretches;
      if (count == left) {
        _run = run;
        _given = count;
        break;
      }
      cursor.next += count;
      cursor.row += count;
      _tree.Replay(run, Head(run));
    }
    _watch.rows += size;
    _watch.stretches += stretches;
    return {items, size};
  }

  MergedRows<Item> NextStretch() {
    const RunHead& winner = _tree.Winner();
    if (winner.Done() || Blocked(winner.Run())) {
      return {};
    }
    _run = winner.Run();
    const size_t input = _open[_run];
    _given = CountBeforeOthers(
      _run, [&](auto is_before) { return GallopFrom(input, is_before); });
    _watch.rows += _given;
    ++_watch.stretches;
    return {
      .items = {},
      .input = input,
      .begin = _cursors[input].row,
      .count = _given,
    };
  }

  void WatchStretches() {
    if (_watch.stretches < tuning::kStretchesWatched) {
      return;
    }
    if (static_cast<double>(_watch.rows) * _window_cost <
        static_cast<double>(_watch.stretches * tuning::kStretchCost)) {
      _in_windows = true;
      _has_tree = false;
    } else {
      _watch = {};
    }
  }

  Source& _source;
  [[no_unique_address]] Keys _keys;
  size_t _depth;
  [[no_unique_address]] decltype(std::declval<const Keys&>().LessFrom(
    size_t{0})) _less;
  bool _tied_words_are_equal;
  size_t _fewest;
  size_t _slot;
  size_t _slots = 0;
  size_t _window = 0;
  std::vector<Cursor> _cursors;
  std::vector<Waiting> _waiting;
  std::vector<size_t> _open;
  ScratchVector<Item> _items;
  ScratchVector<Item> _taken;
  ScratchVector<Item> _spare;
  std::vector<size_t> _ends;
  std::vector<size_t> _idle;
  size_t _largest_share = 0;
  LoserTree<RunHead, HeadOrder> _tree{HeadOrder{*this}};
  StretchWatch _watch;
  double _window_cost = tuning::kMostWindowCost;
  size_t _run = 0;
  size_t _given = 0;
  bool _has_tree = false;
  bool _in_windows = true;
  bool _gave_window = false;
  bool _stays_in_windows = false;
};

}  // namespace irs::ordering
