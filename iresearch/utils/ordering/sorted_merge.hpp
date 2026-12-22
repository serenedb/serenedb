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
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/ordering/border.hpp"
#include "iresearch/utils/ordering/loser_tree.hpp"
#include "iresearch/utils/ordering/merge_two.hpp"
#include "iresearch/utils/ordering/quick_sort.hpp"
#include "iresearch/utils/ordering/radix_sorter.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/ordering/tuning.hpp"

namespace irs::ordering {

inline size_t RoundRows(size_t inputs, size_t row_bytes = 0) {
  const size_t cached = tuning::kRoundBytes / (row_bytes + 2 * sizeof(WordRow));
  return std::max({tuning::kRoundRows,
                   std::min(inputs * tuning::kRoundRowsPerInput, cached),
                   inputs * tuning::kLeastRoundRowsPerInput});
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

  explicit SortedMerge(Source& source)
    : _source{source},
      _keys{source.SortKeys()},
      _depth{source.Depth()},
      _round_rows{RoundSize()},
      _less{_keys.LessFrom(_depth)},
      _tied_words_are_equal{TiedWordsAreEqual(_keys, _depth)} {
    const size_t inputs = source.Inputs();
    size_t rows = 0;
    for (size_t input = 0; input < inputs; ++input) {
      rows += SizeOf(input);
    }
    const size_t rounds = std::max<size_t>(rows / _round_rows, 1);
    _row_cost = 1 + tuning::kRoundInputCost * static_cast<double>(inputs) /
                      static_cast<double>(_round_rows);
    if constexpr (requires { source.Borders(); }) {
      _borders = source.Borders();
      _has_borders = true;
    } else {
      _has_borders = rounds == 1;
    }
    _in_rounds = _has_borders;
    _cursors.reserve(inputs);
    for (size_t input = 0; input < inputs; ++input) {
      const double mean =
        static_cast<double>(SizeOf(input)) / static_cast<double>(rounds);
      const double most = mean + 2 * std::sqrt(mean) + tuning::kRoundSlack;
      _cursors.push_back({
        .head = {},
        .input = input,
        .expected = std::clamp(static_cast<size_t>(most), size_t{1},
                               tuning::kRoundExpected),
      });
      Expect(_cursors.back());
    }
    for (Cursor& cursor : _cursors) {
      FindHead(cursor);
    }
    DropFinished();
  }

  SortedMerge(const SortedMerge&) = delete;
  SortedMerge& operator=(const SortedMerge&) = delete;

  MergedRows<Item> Next() {
    ++_call;
    if (const size_t count = std::exchange(_given, 0); count != 0) {
      Cursor& cursor = _cursors[_run];
      cursor.row += count;
      LoadHead(cursor);
      _tree.Replay(_run, Head(_run));
    }
    if (!_in_rounds && _watch.stretches >= tuning::kStretchesWatched) {
      if (StretchesAreCheaper(_watch.rows, _watch.stretches)) {
        _watch = {};
      } else {
        EnterRounds();
      }
    }
    if (_in_rounds) {
      return {.items = NextRound()};
    }
    return NextStretches();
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
  struct Cursor {
    Item head;
    size_t input;
    size_t expected;
    size_t row = 0;
    size_t kept = 0;
    size_t call = 0;
    bool is_known = false;
    bool is_finished = false;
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
               ? merge.HeadBefore(merge._cursors[lhs.run],
                                  merge._cursors[rhs.run])
               : Rank(lhs) < Rank(rhs);
    }
  };

  struct StretchWatch {
    size_t rows = 0;
    size_t stretches = 0;
  };

  struct Limit {
    const Item* item = nullptr;
    size_t number = 0;
    size_t place = 0;
  };

  struct Share {
    uint32_t cursor;
    uint32_t rows;
  };

  size_t RoundSize() const {
    if constexpr (requires { _source.RoundRows(); }) {
      return _source.RoundRows();
    } else {
      return RoundRows(_source.Inputs());
    }
  }

  size_t SizeOf(size_t input) const {
    if constexpr (requires { _source.Size(input); }) {
      return _source.Size(input);
    } else {
      return _source.Known(input);
    }
  }

  size_t Number(size_t input) const {
    if constexpr (requires { _source.Number(input); }) {
      return _source.Number(input);
    } else {
      return input;
    }
  }

  size_t Place(size_t input, size_t row) const {
    if constexpr (requires { _source.Place(input, row); }) {
      return _source.Place(input, row);
    } else {
      return row;
    }
  }

  void Expect(const Cursor& cursor) const {
    if constexpr (requires {
                    _source.Expect(cursor.input, cursor.row, cursor.expected);
                  }) {
      _source.Expect(cursor.input, cursor.row, cursor.expected);
    }
  }

  void Prefetch(const Cursor& cursor, const Item* items, size_t count) const {
    if constexpr (requires { _source.Prefetch(cursor.input, items, count); }) {
      _source.Prefetch(cursor.input, items, count);
    }
  }

  void FindHead(Cursor& cursor) {
    if constexpr (requires { _source.Least(cursor.input); }) {
      if (_source.Known(cursor.input) == 0 && !_source.Ended(cursor.input)) {
        cursor.head = _source.Least(cursor.input);
        return;
      }
    }
    LoadHead(cursor);
  }

  void LoadHead(Cursor& cursor) {
    cursor.is_known = true;
    cursor.is_finished = Load(cursor, 0, 1, &cursor.head) == 0;
  }

  size_t Load(Cursor& cursor, size_t taken, size_t count, Item* to) {
    if (cursor.call != _call) {
      cursor.call = _call;
      cursor.kept = cursor.row;
    }
    return _source.Load(cursor.input, cursor.kept, cursor.row + taken, count,
                        to);
  }

  void DropFinished() {
    std::erase_if(_cursors,
                  [](const Cursor& cursor) { return cursor.is_finished; });
  }

  static Limit LimitAt(const Border<Item>& border) {
    return {&border.item, border.input, border.row};
  }

  Limit LimitAt(const Cursor& cursor) const {
    return {&cursor.head, Number(cursor.input), 0};
  }

  bool GoesBefore(const Cursor& cursor, const Item& item, size_t row,
                  const Limit& limit) const {
    const size_t number = Number(cursor.input);
    if (number == limit.number) {
      return Place(cursor.input, row) < limit.place;
    }
    return number < limit.number ? !_less(*limit.item, item)
                                 : _less(item, *limit.item);
  }

  bool HeadBefore(const Cursor& lhs, const Cursor& rhs) const {
    return GoesBefore(lhs, lhs.head, lhs.row, LimitAt(rhs));
  }

  size_t CountBefore(const Cursor& cursor, const Item* items, size_t count,
                     size_t taken, const Limit& limit) const {
    if (!limit.item) {
      return count;
    }
    const auto most = _keys.Word(*limit.item, _depth);
    size_t below = 0;
    size_t not_above = 0;
    for (size_t i = 0; i < count; ++i) {
      const auto word = _keys.Word(items[i], _depth);
      below += word < most;
      not_above += word <= most;
    }
    if (below == not_above) [[likely]] {
      return below;
    }
    return PartitionIndex(below, not_above, [&](size_t i) {
      return GoesBefore(cursor, items[i], cursor.row + taken + i, limit);
    });
  }

  static Item* RoomAt(ScratchVector<Item>& items, size_t at, size_t count) {
    if (items.size() < at + count) {
      items.resize(std::max(at + count, 2 * items.size()));
    }
    return items.data() + at;
  }

  size_t FindInputs(const Limit& limit) {
    Share* const round = RoomFor(_round, _cursors.size());
    size_t inputs = 0;
    if (!limit.item) {
      for (size_t i = 0; i < _cursors.size(); ++i) {
        round[inputs++].cursor = static_cast<uint32_t>(i);
      }
      return inputs;
    }
    const auto most = _keys.Word(*limit.item, _depth);
    for (size_t i = 0; i < _cursors.size(); ++i) {
      const Cursor& cursor = _cursors[i];
      const auto word = _keys.Word(cursor.head, _depth);
      round[inputs].cursor = static_cast<uint32_t>(i);
      inputs += word == most
                  ? GoesBefore(cursor, cursor.head, cursor.row, limit)
                  : word < most;
    }
    return inputs;
  }

  void LoadRound(std::span<Share> round) {
    size_t placed = 0;
    for (size_t i = 0; i < round.size(); ++i) {
      if (i + tuning::kRoundAhead < round.size()) {
        Expect(_cursors[round[i + tuning::kRoundAhead].cursor]);
      }
      Cursor& cursor = _cursors[round[i].cursor];
      const size_t rows = Load(cursor, 0, cursor.expected,
                               RoomAt(_spare, placed, cursor.expected));
      round[i].rows = static_cast<uint32_t>(rows);
      placed += rows;
    }
  }

  size_t TakeMore(Cursor& cursor, size_t at, size_t taken, const Limit& limit) {
    SDB_ASSERT(cursor.expected != 0);
    const size_t before_more = taken;
    size_t wanted = cursor.expected;
    while (true) {
      wanted = std::min(2 * wanted, tuning::kRoundLoaded);
      Item* const items = RoomAt(_taken, at, wanted);
      const size_t loaded = Load(cursor, taken, wanted, items);
      if (loaded == 0) {
        cursor.is_finished = true;
        break;
      }
      const size_t before = CountBefore(cursor, items, loaded, taken, limit);
      taken += before;
      at += before;
      if (before != loaded) {
        cursor.head = items[before];
        break;
      }
    }
    return taken - before_more;
  }

  size_t TakeRound(const Limit& limit) {
    const std::span round{RoomFor(_round, _cursors.size()), FindInputs(limit)};
    LoadRound(round);
    _ends.clear();
    _largest_share = 0;
    size_t size = 0;
    size_t finished = 0;
    size_t from = 0;
    for (const Share& share : round) {
      Cursor& cursor = _cursors[share.cursor];
      const Item* const items = _spare.data() + from;
      size_t taken = CountBefore(cursor, items, share.rows, 0, limit);
      detail::CopyItems(RoomAt(_taken, size, taken), items, taken);
      if (taken == share.rows) {
        taken += TakeMore(cursor, size + taken, taken, limit);
      } else {
        cursor.head = items[taken];
      }
      cursor.row += taken;
      cursor.is_known = true;
      finished += cursor.is_finished;
      from += share.rows;
      if (taken != 0) {
        Prefetch(cursor, _taken.data() + size, taken);
        size += taken;
        _largest_share = std::max(_largest_share, taken);
        _ends.push_back(size);
      }
    }
    if (finished != 0) {
      DropFinished();
    }
    return size;
  }

  size_t MergedInputs() const {
    if (_keys.LastForAll(_depth)) {
      return 1;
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

  std::span<const Item> NextRound() {
    while (!_cursors.empty()) {
      const bool has_border = _next_border != _borders.size();
      const size_t size =
        TakeRound(has_border ? LimitAt(_borders[_next_border]) : Limit{});
      _next_border += has_border;
      if (size != 0) {
        const std::span<const Item> sorted = SortTaken(size);
        _in_rounds = !StretchesAreCheaper(size, StretchesOf(sorted));
        _has_tree = false;
        _watch = {};
        return sorted;
      }
    }
    return {};
  }

  size_t StretchesOf(std::span<const Item> sorted) const {
    size_t stretches = 1;
    for (size_t i = 1; i < sorted.size(); ++i) {
      stretches += !_source.Continues(sorted[i - 1], sorted[i]);
    }
    return std::min(stretches, 2 * (sorted.size() - _largest_share) + 1);
  }

  bool StretchesAreCheaper(size_t rows, size_t stretches) const {
    return static_cast<double>(stretches) * tuning::kStretchCost <
           static_cast<double>(rows) * _row_cost;
  }

  void EnterRounds() {
    if (!std::exchange(_has_borders, true)) {
      SampleBorders();
    }
    if (const RunHead winner = _tree.Winner(); !winner.Done()) {
      const Cursor& first = _cursors[winner.Run()];
      while (_next_border != _borders.size() &&
             !GoesBefore(first, first.head, first.row,
                         LimitAt(_borders[_next_border]))) {
        ++_next_border;
      }
    }
    DropFinished();
    _in_rounds = true;
  }

  void SampleBorders() {
    const size_t step = _round_rows / tuning::kRoundSamples;
    std::vector<Border<Item>> samples;
    for (const Cursor& cursor : _cursors) {
      const size_t size = SizeOf(cursor.input);
      for (size_t row = cursor.row + math::SpreadPosition(cursor.input, step);
           row < size; row += step) {
        samples.push_back({ItemToKeep(cursor.input, row), Number(cursor.input),
                           Place(cursor.input, row)});
      }
    }
    auto before = BorderOrder(_less);
    detail::SortByComparing(samples.data(), samples.size(), before);
    _borders.reserve(samples.size() / tuning::kRoundSamples);
    for (size_t i = tuning::kRoundSamples; i < samples.size();
         i += tuning::kRoundSamples) {
      _borders.push_back(samples[i]);
    }
  }

  Item ItemToKeep(size_t input, size_t row) {
    if constexpr (requires { _source.Keep(input, row); }) {
      return _source.Keep(input, row);
    } else {
      return _source.At(input, row);
    }
  }

  RunHead Head(size_t run) const {
    if (run >= _cursors.size() || _cursors[run].is_finished) {
      return RunHead::Finished(run);
    }
    return {_keys.Word(_cursors[run].head, _depth), run};
  }

  MergedRows<Item> NextStretches() {
    if (!std::exchange(_has_tree, true)) {
      DropFinished();
      _tree.Build(_cursors.size(), [&](size_t run) { return Head(run); });
    }
    size_t size = 0;
    while (size < tuning::kStretchRoom &&
           (size == 0 || _watch.stretches < tuning::kStretchesWatched)) {
      const RunHead winner = _tree.Winner();
      if (winner.Done()) {
        break;
      }
      const size_t run = winner.Run();
      Cursor& cursor = _cursors[run];
      if (!cursor.is_known) {
        LoadHead(cursor);
        _tree.Replay(run, Head(run));
        continue;
      }
      const RunHead rival = _tree.RunnerUp(run, RunHead::Finished(run));
      const Limit limit =
        rival.Done() ? Limit{} : LimitAt(_cursors[rival.Run()]);
      const size_t taken = TakeStretch(cursor, size, limit);
      if (taken == 0) {
        if (size != 0) {
          break;
        }
        SDB_ASSERT(_given != 0);
        _run = run;
        _watch.rows += _given;
        ++_watch.stretches;
        return {
          .items = {},
          .input = cursor.input,
          .begin = cursor.row,
          .count = _given,
        };
      }
      size += taken;
      ++_watch.stretches;
      _tree.Replay(run, Head(run));
    }
    _watch.rows += size;
    return {.items = {_taken.data(), size}};
  }

  size_t TakeStretch(Cursor& cursor, size_t at, const Limit& limit) {
    Item* const items = RoomAt(_taken, at, tuning::kStretchLoaded);
    const size_t loaded = Load(cursor, 0, tuning::kStretchLoaded, items);
    const size_t before = CountBefore(cursor, items, loaded, 0, limit);
    if (before != loaded) {
      cursor.row += before;
      cursor.head = items[before];
      return before;
    }
    if (at == 0) {
      const size_t known = _source.Known(cursor.input) - cursor.row;
      _given = limit.item
                 ? GallopIndex(
                     loaded, known,
                     [&](size_t i) {
                       const size_t row = cursor.row + i;
                       return GoesBefore(cursor, _source.At(cursor.input, row),
                                         row, limit);
                     },
                     loaded)
                 : known;
    }
    return 0;
  }

  Source& _source;
  [[no_unique_address]] Keys _keys;
  size_t _depth;
  size_t _round_rows;
  [[no_unique_address]] decltype(std::declval<const Keys&>().LessFrom(
    size_t{0})) _less;
  bool _tied_words_are_equal;
  bool _has_borders = false;
  bool _in_rounds = false;
  bool _has_tree = false;
  double _row_cost = 1;
  std::vector<Cursor> _cursors;
  std::vector<Border<Item>> _borders;
  size_t _next_border = 0;
  ScratchVector<Share> _round;
  ScratchVector<Item> _taken;
  ScratchVector<Item> _spare;
  std::vector<size_t> _ends;
  size_t _largest_share = 0;
  LoserTree<RunHead, HeadOrder> _tree{HeadOrder{*this}};
  StretchWatch _watch;
  size_t _run = 0;
  size_t _given = 0;
  size_t _call = 0;
};

}  // namespace irs::ordering
