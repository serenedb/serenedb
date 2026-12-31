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
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <span>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/hash/scatter.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/border.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/utils/sort/loser_tree.hpp"
#include "iresearch/utils/sort/radix_sorter.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::ordering {

inline constexpr size_t kLeastCachedBytes = size_t{3} << 18;

inline size_t RoundRows(size_t inputs, size_t row_bytes, size_t cached_bytes) {
  constexpr size_t kRoundBytes = size_t{1} << 18;
  constexpr size_t kLoadedForTaken = 2;
  constexpr size_t kLeast = 4;
  const size_t input_rows =
    cached_bytes / (kLoadedForTaken * row_bytes * std::max<size_t>(inputs, 1));
  return std::max({kLeast, kRoundBytes / row_bytes,
                   inputs * std::clamp<size_t>(input_rows, 2, 4)});
}

struct InputRows {
  size_t input;
  size_t kept;
  size_t begin;
  size_t count;
};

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
  using Item = Source::Item;
  using Keys = Source::Keys;

  struct Buffers;

  SortedMerge(Source& source, Buffers& buffers)
    : _source{source},
      _cursors{buffers.cursors},
      _borders{buffers.borders},
      _round{buffers.round},
      _stages{buffers.stages},
      _taken{buffers.taken},
      _spare{buffers.spare},
      _keys{source.SortKeys()},
      _round_rows{RoundSize()},
      _less{_keys.LessFrom(0)},
      _tied_words_are_equal{TiedWordsAreEqual(_keys, 0)} {
    const size_t inputs = source.Inputs();
    size_t rows = 0;
    for (size_t input = 0; input < inputs; ++input) {
      rows += SizeOf(input);
    }
    const size_t rounds = std::max<size_t>(rows / _round_rows, 1);
    _borders.clear();
    if constexpr (requires { source.Borders(_borders); }) {
      _takes_rounds = source.Borders(_borders);
      _has_borders = true;
      _in_rounds = _takes_rounds && inputs > 1;
    }
    _cursors.clear();
    _cursors.reserve(inputs);
    for (size_t input = 0; input < inputs; ++input) {
      const double mean =
        static_cast<double>(SizeOf(input)) / static_cast<double>(rounds);
      _cursors.push_back({
        .head = {},
        .input = static_cast<uint32_t>(input),
        .expected = static_cast<uint32_t>(mean + 2 * std::sqrt(mean)) + 1,
      });
    }
    FindHeads();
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
    if (!_in_rounds && _watch.stretches >= kStretchesWatched) {
      if (!_takes_rounds ||
          StretchesAreCheaper(_watch.rows, _watch.stretches)) {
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

 private:
  static constexpr bool kReadsAhead =
    requires(Source& source, size_t row) { source.Ahead(row, row, row); };
  static constexpr size_t kSamplesPerRound = 4;
  static constexpr size_t kLongStretch = 8;
  static constexpr size_t kStretchesWatched = size_t{1} << 6;
  static constexpr size_t kStretchesTogether = size_t{1} << 11;
  static constexpr size_t kLoadedTogether = 64;

  struct Cursor {
    Item head;
    uint32_t input;
    uint32_t expected;
    size_t row = 0;
    size_t kept = 0;
    uint32_t call = 0;
    bool is_known = false;
    bool is_finished = false;
  };

  struct Stage {
    std::span<const uint32_t> cursors;
    std::array<InputRows, kLoadedTogether> rows;
    ScratchVector<Item> items;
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

  size_t RoundSize() const {
    if constexpr (requires { _source.RoundRows(); }) {
      return _source.RoundRows();
    } else {
      return RoundRows(_source.Inputs(), 2 * sizeof(Item), kLeastCachedBytes);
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

  void FindHeads() {
    uint32_t* const unknown = RoomFor(_round, _cursors.size());
    size_t count = 0;
    for (size_t i = 0; i < _cursors.size(); ++i) {
      Cursor& cursor = _cursors[i];
      if constexpr (requires { _source.Least(cursor.input); }) {
        if (_source.Known(cursor.input) == 0 && !_source.Ended(cursor.input)) {
          cursor.head = _source.Least(cursor.input);
          continue;
        }
      }
      unknown[count++] = static_cast<uint32_t>(i);
    }
    LoadEach(
      {unknown, count}, [](const Cursor&) { return size_t{1}; },
      [](Cursor& cursor, const Item* items, size_t loaded) {
        cursor.is_known = true;
        cursor.is_finished = loaded == 0;
        if (loaded != 0) {
          cursor.head = items[0];
        }
      });
  }

  void LoadHead(Cursor& cursor) {
    cursor.is_known = true;
    cursor.is_finished = Load(cursor, 0, 1, &cursor.head) == 0;
  }

  InputRows RowsOf(Cursor& cursor, size_t taken, size_t count) const {
    if (cursor.call != _call) {
      cursor.call = _call;
      cursor.kept = cursor.row;
    }
    return {cursor.input, cursor.kept, cursor.row + taken, count};
  }

  void Locate(std::span<InputRows> rows, Item* to) {
    if constexpr (requires { _source.Locate(rows, to); }) {
      _source.Locate(rows, to);
    } else {
      for (InputRows& each : rows) {
        each.count =
          _source.Load(each.input, each.kept, each.begin, each.count, to);
        to += each.count;
      }
    }
  }

  void LoadLocated(std::span<const InputRows> rows, Item* items) {
    if constexpr (requires { _source.LoadLocated(rows, items); }) {
      _source.LoadLocated(rows, items);
    }
  }

  size_t Load(Cursor& cursor, size_t taken, size_t count, Item* to) {
    InputRows rows = RowsOf(cursor, taken, count);
    Locate({&rows, 1}, to);
    LoadLocated({&rows, 1}, to);
    return rows.count;
  }

  template<typename Wanted>
  void LocateStage(Stage& stage, std::span<const uint32_t> cursors,
                   Wanted wanted) {
    stage.cursors = cursors.first(std::min(cursors.size(), kLoadedTogether));
    size_t rows = 0;
    for (size_t i = 0; i < stage.cursors.size(); ++i) {
      Cursor& cursor = _cursors[stage.cursors[i]];
      stage.rows[i] = RowsOf(cursor, 0, wanted(cursor));
      rows += stage.rows[i].count;
    }
    Locate(std::span{stage.rows}.first(stage.cursors.size()),
           RoomFor(stage.items, rows));
  }

  template<typename Wanted, typename Use>
  void LoadEach(std::span<const uint32_t> cursors, Wanted wanted, Use use) {
    auto& [first, second] = _stages;
    Stage* now = &first;
    Stage* next = &second;
    LocateStage(*now, cursors, wanted);
    while (!now->cursors.empty()) {
      cursors = cursors.subspan(now->cursors.size());
      LocateStage(*next, cursors, wanted);
      const auto rows = std::span{now->rows}.first(now->cursors.size());
      Item* items = now->items.data();
      LoadLocated(rows, items);
      for (size_t i = 0; i < rows.size(); ++i) {
        use(_cursors[now->cursors[i]], items, rows[i].count);
        items += rows[i].count;
      }
      std::swap(now, next);
    }
  }

  void DropFinished() {
    std::erase_if(_cursors,
                  [](const Cursor& cursor) { return cursor.is_finished; });
  }

  static Limit LimitAt(const Border<Item>& border) {
    return {&border.item, border.input, border.row};
  }

  Limit LimitAt(const Cursor& cursor) const {
    return {&cursor.head, Number(cursor.input),
            Place(cursor.input, cursor.row)};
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
    const auto most = _keys.Word(*limit.item, 0);
    size_t below = 0;
    size_t not_above = 0;
    for (size_t i = 0; i < count; ++i) {
      const auto word = _keys.Word(items[i], 0);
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

  std::span<const uint32_t> FindInputs(const Limit& limit) {
    uint32_t* const round = RoomFor(_round, _cursors.size());
    if (!limit.item) {
      std::iota(round, round + _cursors.size(), uint32_t{0});
      return {round, _cursors.size()};
    }
    size_t inputs = 0;
    const auto most = _keys.Word(*limit.item, 0);
    for (size_t i = 0; i < _cursors.size(); ++i) {
      const Cursor& cursor = _cursors[i];
      const auto word = _keys.Word(cursor.head, 0);
      round[inputs] = static_cast<uint32_t>(i);
      inputs += word == most
                  ? GoesBefore(cursor, cursor.head, cursor.row, limit)
                  : word < most;
    }
    return {round, inputs};
  }

  size_t TakeMore(Cursor& cursor, size_t at, size_t taken, const Limit& limit) {
    const size_t before_more = taken;
    while (true) {
      const size_t wanted = std::max<size_t>(taken, cursor.expected);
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
    _largest_share = 0;
    size_t size = 0;
    size_t finished = 0;
    LoadEach(
      FindInputs(limit),
      [](const Cursor& cursor) { return size_t{cursor.expected}; },
      [&](Cursor& cursor, const Item* items, size_t loaded) {
        size_t taken = CountBefore(cursor, items, loaded, 0, limit);
        Item* const to = RoomAt(_taken, size, loaded);
        for (size_t row = 0; row < loaded; ++row) {
          to[row] = items[row];
        }
        if (taken == loaded) {
          taken += TakeMore(cursor, size + taken, taken, limit);
        } else {
          cursor.head = items[taken];
        }
        cursor.row += taken;
        cursor.is_known = true;
        finished += cursor.is_finished;
        size += taken;
        _largest_share = std::max(_largest_share, taken);
      });
    if (finished != 0) {
      DropFinished();
    }
    if constexpr (requires { _source.Prefetch(_taken.data(), size); }) {
      _source.Prefetch(_taken.data(), size);
    }
    return size;
  }

  Limit NextLimit() {
    if constexpr (kReadsAhead) {
      return NearestLimit();
    } else {
      return _next_border == _borders.size()
               ? Limit{}
               : LimitAt(_borders[_next_border++]);
    }
  }

  Limit NearestLimit() {
    Cursor* nearest = nullptr;
    for (Cursor& cursor : _cursors) {
      const auto border =
        _source.Ahead(cursor.input, cursor.row, cursor.row + cursor.expected);
      if (border && (!nearest || IsBefore(*border, _nearest))) {
        _nearest = *border;
        nearest = &cursor;
      }
    }
    if (!nearest) {
      return {};
    }
    if (2 * _last_round < _round_rows) {
      nearest->expected = static_cast<uint32_t>(
        std::min<size_t>(2 * size_t{nearest->expected}, _round_rows));
    }
    return LimitAt(_nearest);
  }

  bool IsBefore(const Border<Item>& lhs, const Border<Item>& rhs) const {
    return _less(lhs.item, rhs.item) ||
           (!_less(rhs.item, lhs.item) && lhs.input < rhs.input);
  }

  std::span<const Item> NextRound() {
    while (!_cursors.empty()) {
      const size_t size = TakeRound(NextLimit());
      _last_round = size;
      if (size != 0) {
        const size_t most_stretches = 2 * (size - _largest_share) + 1;
        _in_rounds = !StretchesAreCheaper(size, most_stretches);
        _has_tree = false;
        _watch = {};
        if (_largest_share == size) {
          return {_taken.data(), size};
        }
        const std::span spare{RoomFor(_spare, size), size};
        return {RadixSorter<Item, Keys>{_keys}.Sort(_taken.data(), spare, size),
                size};
      }
    }
    return {};
  }

  static bool StretchesAreCheaper(size_t rows, size_t stretches) {
    return stretches * kLongStretch < rows;
  }

  void EnterRounds() {
    if constexpr (!kReadsAhead) {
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
    }
    DropFinished();
    _in_rounds = true;
  }

  void SampleBorders() {
    const size_t step = _round_rows / kSamplesPerRound;
    TrackedVector<Sample<Item>> samples;
    size_t rows = 0;
    for (const Cursor& cursor : _cursors) {
      const size_t size = SizeOf(cursor.input);
      rows += size - cursor.row;
      for (size_t row = cursor.row + ScatteredPlace(cursor.input, step);
           row < size; row += step) {
        samples.push_back({{_source.At(cursor.input, row), Number(cursor.input),
                            Place(cursor.input, row)},
                           step});
      }
    }
    _borders = ChooseBorders(std::span{samples}, rows / _round_rows + 1, _less);
  }

  RunHead Head(size_t run) const {
    if (run >= _cursors.size() || _cursors[run].is_finished) {
      return RunHead::Finished(run);
    }
    return {_keys.Word(_cursors[run].head, 0), run};
  }

  MergedRows<Item> NextStretches() {
    if (!std::exchange(_has_tree, true)) {
      DropFinished();
      _tree.Build(_cursors.size(), [&](size_t run) { return Head(run); });
    }
    size_t size = 0;
    while (size < kStretchesTogether &&
           (size == 0 || _watch.stretches < kStretchesWatched)) {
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
    Item* const items = RoomAt(_taken, at, 2 * kLongStretch);
    const size_t loaded = Load(cursor, 0, 2 * kLongStretch, items);
    const size_t before = CountBefore(cursor, items, loaded, 0, limit);
    if (before != loaded) {
      cursor.row += before;
      cursor.head = items[before];
      return before;
    }
    if (at == 0) {
      const size_t known = _source.Known(cursor.input) - cursor.row;
      _given = limit.item ? CountStretch(cursor, loaded, known, limit) : known;
    }
    return 0;
  }

  size_t CountStretch(const Cursor& cursor, size_t loaded, size_t known,
                      const Limit& limit) {
    const auto precedes = [&](size_t i) {
      const size_t row = cursor.row + i;
      return GoesBefore(cursor, _source.At(cursor.input, row), row, limit);
    };
    if constexpr (kReadsAhead) {
      const size_t held =
        _source.HeldEnd(cursor.input, cursor.row) - cursor.row;
      const size_t end = GallopIndex(loaded, held, precedes, loaded);
      return end == held
               ? GallopWithin(held, known, Source::kRowsPerRead, precedes)
               : end;
    } else {
      return GallopIndex(loaded, known, precedes, loaded);
    }
  }

  Source& _source;
  TrackedVector<Cursor>& _cursors;
  TrackedVector<Border<Item>>& _borders;
  ScratchVector<uint32_t>& _round;
  std::array<Stage, 2>& _stages;
  ScratchVector<Item>& _taken;
  ScratchVector<Item>& _spare;
  [[no_unique_address]] Keys _keys;
  size_t _round_rows;
  [[no_unique_address]] decltype(std::declval<const Keys&>().LessFrom(
    size_t{0})) _less;
  bool _tied_words_are_equal;
  bool _has_borders = false;
  bool _takes_rounds = true;
  bool _in_rounds = false;
  bool _has_tree = false;
  size_t _next_border = 0;
  Border<Item> _nearest{};
  size_t _last_round = _round_rows;
  size_t _largest_share = 0;
  LoserTree<RunHead, HeadOrder> _tree{HeadOrder{*this}};
  StretchWatch _watch;
  size_t _run = 0;
  size_t _given = 0;
  uint32_t _call = 0;
};

template<typename Source>
struct SortedMerge<Source>::Buffers {
  TrackedVector<Cursor> cursors;
  TrackedVector<Border<Item>> borders;
  ScratchVector<uint32_t> round;
  std::array<Stage, 2> stages;
  ScratchVector<Item> taken;
  ScratchVector<Item> spare;
};

}  // namespace irs::ordering
