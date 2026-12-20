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
#include <iterator>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/ordering/merge_two.hpp"
#include "iresearch/utils/ordering/moves.hpp"
#include "iresearch/utils/ordering/quick_sort.hpp"
#include "iresearch/utils/ordering/tuning.hpp"

namespace irs::ordering {

struct Piece {
  size_t begin;
  size_t size;
  bool backwards;

  size_t Row(size_t i) const {
    return backwards ? begin + size - 1 - i : begin + i;
  }
  size_t First() const { return Row(0); }
  size_t Last() const { return Row(size - 1); }
  size_t End() const { return begin + size; }
};

template<typename Before>
class OrderFinder {
 public:
  OrderFinder(size_t n, Before before, tuning::OrderLimits limits)
    : _n{n}, _before{before}, _limits{limits} {}

  bool Find() {
    if (!LooksOrdered() || !Scan() || !IsWorth(_pieces, _n)) {
      return false;
    }
    for (const Piece& piece : _dropped) {
      SetAside(piece.begin, piece.End());
    }
    return true;
  }

  std::span<const Piece> Pieces() const { return _pieces; }
  bool Disjoint() const { return _disjoint; }
  std::span<const size_t> Late() const { return _late; }
  size_t Ordered() const { return _ordered; }
  size_t Rest() const { return _late.size() + (_n - _ordered); }

  bool InPlace() const {
    return Rest() == 0 && Disjoint() &&
           absl::c_is_sorted(_pieces, [](const Piece& lhs, const Piece& rhs) {
             return lhs.begin < rhs.begin;
           });
  }

 private:
  struct Mark {
    size_t row = 0;
    size_t pieces = 0;
    size_t late = 0;
  };

  struct Gap {
    size_t begin;
    size_t end;
  };

  struct Head {
    const Piece* piece;
    size_t next;

    size_t Row() const { return piece->Row(next); }
  };

  size_t GrowRun(size_t end, size_t stop, bool backwards) const {
    if (backwards) {
      while (end < stop && !_before(end - 1, end)) {
        ++end;
      }
    } else {
      while (end < stop && !_before(end, end - 1)) {
        ++end;
      }
    }
    return end;
  }

  size_t StartRun(size_t begin, size_t stop, bool& backwards) const {
    const size_t end = GrowRun(begin + 1, stop, false);
    backwards = end < stop && (end == begin + 1 || (_n >= tuning::kOrderTied &&
                                                    !_before(begin, end - 1)));
    return backwards ? GrowRun(end + 1, stop, true) : end;
  }

  bool LooksOrdered() const {
    const size_t looked = std::min(_n, tuning::kOrderLooked);
    const size_t allowed =
      std::min(_n / tuning::kOrderRowsPerBreak, tuning::kOrderBreaks);
    size_t at = 0;
    bool backwards = false;
    for (size_t breaks = 0; breaks <= allowed; ++breaks) {
      at = StartRun(at, looked, backwards);
      if (at == looked) {
        return true;
      }
    }
    return false;
  }

  bool Follows(size_t row, size_t last, bool backwards) const {
    return backwards ? !_before(last, row) : !_before(row, last);
  }

  bool TurnsBackwards(size_t end) const {
    return end + 1 < _n && _before(end + 1, end);
  }

  Gap SkipFew(size_t begin, size_t end, bool backwards) const {
    if (!backwards && end - begin > tuning::kOrderFirm && TurnsBackwards(end)) {
      return {end - 1, end - 1};
    }
    for (size_t skipped = 1; skipped <= tuning::kOrderSkipped; ++skipped) {
      if (end + skipped < _n && Follows(end + skipped, end - 1, backwards)) {
        return {end, end + skipped};
      }
      if (end - begin > skipped && Follows(end, end - 1 - skipped, backwards)) {
        return {end - skipped, end};
      }
    }
    return {end, end};
  }

  void SetAside(size_t begin, size_t end) {
    for (size_t row = begin; row < end; ++row) {
      _late.push_back(row);
    }
  }

  void AddPiece(size_t begin, size_t end, bool backwards) {
    if (end - begin < tuning::kOrderFirm) {
      SetAside(begin, end);
    } else {
      _pieces.push_back({begin, end - begin, backwards});
    }
  }

  bool Scan() {
    Mark mark;
    size_t checked = tuning::kOrderChecked;
    size_t begin = 0;
    bool backwards = false;
    bool follows = false;
    size_t end = StartRun(begin, _n, backwards);
    for (size_t breaks = 1; end != _n; ++breaks) {
      if (breaks * _limits.rows_per_break > end + tuning::kOrderSlack) {
        break;
      }
      const Gap gap = follows || end - begin >= tuning::kOrderFirm
                        ? SkipFew(begin, end, backwards)
                        : Gap{end, end};
      AddPiece(begin, gap.begin, backwards);
      SetAside(gap.begin, gap.end);
      begin = gap.end;
      follows = gap.begin != gap.end;
      end = follows ? GrowRun(begin + 1, _n, backwards)
                    : StartRun(begin, _n, backwards);
      if (breaks % tuning::kOrderWatched == 0) {
        if (begin - mark.row <
            tuning::kOrderWatched * _limits.rows_per_break_nearby) {
          return EndAt(mark);
        }
        mark = {begin, _pieces.size(), _late.size()};
      }
      if (_pieces.size() == checked) {
        std::vector<Piece> pieces = _pieces;
        if (!IsWorth(pieces, begin)) {
          return false;
        }
        checked *= 2;
      }
    }
    AddPiece(begin, end, backwards);
    _ordered = end;
    return IsMostlyOrdered();
  }

  bool EndAt(const Mark& mark) {
    _pieces.resize(mark.pieces);
    _late.resize(mark.late);
    _ordered = mark.row;
    return IsMostlyOrdered();
  }

  bool IsMostlyOrdered() const { return !_pieces.empty() && 2 * Rest() < _n; }

  bool IsWorth(std::vector<Piece>& pieces, size_t scanned) {
    auto by_first = [this](const Piece& lhs, const Piece& rhs) {
      if (_before(lhs.First(), rhs.First())) {
        return true;
      }
      return !_before(rhs.First(), lhs.First()) &&
             _before(lhs.Last(), rhs.Last());
    };
    if (pieces.size() > 1 &&
        !detail::FinishIfOrdered(pieces.data(), pieces.size(), by_first)) {
      detail::SortByComparing(pieces.data(), pieces.size(), by_first);
    }
    _dropped.clear();
    _disjoint = AreDisjoint(pieces) || DropOverlaps(pieces, scanned);
    return _disjoint || MixesInStretches(pieces) ||
           pieces.size() * (_n / scanned) <= _limits.mixed_pieces;
  }

  bool AreDisjoint(std::span<const Piece> pieces) const {
    for (size_t i = 1; i < pieces.size(); ++i) {
      if (_before(pieces[i].First(), pieces[i - 1].Last())) {
        return false;
      }
    }
    return true;
  }

  bool DropOverlaps(std::vector<Piece>& pieces, size_t scanned) {
    if (pieces.size() < tuning::kOrderChecked) {
      return false;
    }
    std::vector<Piece> by_last = pieces;
    auto ends_before = [this](const Piece& lhs, const Piece& rhs) {
      return _before(lhs.Last(), rhs.Last());
    };
    detail::SortByComparing(by_last.data(), by_last.size(), ends_before);
    std::vector<Piece> kept;
    size_t dropped = 0;
    for (const Piece& piece : by_last) {
      size_t overlapped = 0;
      auto first = kept.end();
      while (first != kept.begin() && overlapped < piece.size &&
             _before(piece.First(), std::prev(first)->Last())) {
        --first;
        overlapped += first->size;
      }
      if (overlapped < piece.size) {
        _dropped.insert(_dropped.end(), first, kept.end());
        kept.erase(first, kept.end());
        kept.push_back(piece);
        dropped += overlapped;
      } else {
        _dropped.push_back(piece);
        dropped += piece.size;
      }
      if (dropped * tuning::kOrderDropped > scanned) {
        _dropped.clear();
        return false;
      }
    }
    pieces = std::move(kept);
    return true;
  }

  bool MixesInStretches(std::span<const Piece> pieces) const {
    const auto later = [this](const Head& lhs, const Head& rhs) {
      return _before(rhs.Row(), lhs.Row());
    };
    std::vector<Head> heads;
    size_t opened = 0;
    size_t rows = 0;
    for (size_t stretch = 0; stretch < tuning::kOrderWatched; ++stretch) {
      if (heads.empty()) {
        if (opened == pieces.size()) {
          return true;
        }
        heads.push_back({&pieces[opened++], 0});
      }
      absl::c_pop_heap(heads, later);
      Head winner = heads.back();
      heads.pop_back();
      size_t count = winner.piece->size - winner.next;
      const bool opens =
        opened != pieces.size() &&
        (heads.empty() || _before(pieces[opened].First(), heads.front().Row()));
      if (opens || !heads.empty()) {
        const size_t limit =
          opens ? pieces[opened].First() : heads.front().Row();
        count = GallopIndex(1, count, [&](size_t i) {
          return !_before(limit, winner.piece->Row(winner.next + i));
        });
      }
      if (opens) {
        heads.push_back({&pieces[opened++], 0});
        absl::c_push_heap(heads, later);
      }
      rows += count;
      winner.next += count;
      if (winner.next != winner.piece->size) {
        heads.push_back(winner);
        absl::c_push_heap(heads, later);
      }
    }
    return rows >= tuning::kOrderWatched * tuning::kOrderStretch;
  }

  size_t _n;
  Before _before;
  tuning::OrderLimits _limits;
  std::vector<Piece> _pieces;
  std::vector<Piece> _dropped;
  std::vector<size_t> _late;
  size_t _ordered = 0;
  bool _disjoint = false;
};

template<typename RestBefore, typename OnRows, typename OnRest>
void MergeRest(std::span<const Piece> pieces, size_t rest,
               RestBefore rest_before, OnRows on_rows, OnRest on_rest) {
  size_t next = 0;
  for (const Piece& piece : pieces) {
    size_t done = 0;
    while (next != rest && rest_before(next, piece.Last())) {
      const size_t until = PartitionIndex(done, piece.size, [&](size_t i) {
        return !rest_before(next, piece.Row(i));
      });
      on_rows(piece, done, until - done);
      done = until;
      on_rest(next++);
    }
    on_rows(piece, done, piece.size - done);
  }
  for (; next != rest; ++next) {
    on_rest(next);
  }
}

namespace detail {

template<typename T>
T* CopyPiece(const T* items, const Piece& piece, T* out) {
  if (piece.backwards) {
    CopyBackwards(out, items + piece.begin, piece.size);
  } else {
    CopyItems(out, items + piece.begin, piece.size);
  }
  return out + piece.size;
}

template<typename T>
void TurnForwards(T* items, std::span<const Piece> pieces) {
  for (const Piece& piece : pieces) {
    if (piece.backwards) {
      std::reverse(items + piece.begin, items + piece.End());
    }
  }
}

template<typename T, typename Less>
T* JoinPieces(T* items, T* spare, size_t n, std::span<const Piece> pieces,
              SortedRange<T> rest, Less& less) {
  const Piece& first = pieces.front();
  size_t kept = 0;
  if (!first.backwards && first.begin == 0) {
    kept = rest.Size() == 0
             ? first.size
             : static_cast<size_t>(
                 std::upper_bound(items, items + first.size, *rest.next, less) -
                 items);
  }
  const bool stays = kept > n / 2;
  T* out = spare;
  if (!stays) {
    CopyItems(out, items, kept);
    out += kept;
  }
  for (const Piece& piece : pieces) {
    const size_t done = &piece == &first ? kept : 0;
    if (done == piece.size) {
      continue;
    }
    const T& last = items[piece.Last()];
    const size_t within = GallopIndex(
      0, rest.Size(), [&](size_t i) { return less(rest.next[i], last); });
    if (within == 0 && done == 0) {
      out = CopyPiece(items, piece, out);
      continue;
    }
    TurnForwards(items, {&piece, 1});
    out = MergeTwo<T>({items + piece.begin + done, items + piece.End()},
                      {rest.next, rest.next + within}, out, less);
    rest.next += within;
  }
  CopyItems(out, rest.next, rest.Size());
  if (!stays) {
    return spare;
  }
  CopyItems(items + kept, spare, n - kept);
  return items;
}

}  // namespace detail

template<typename T, typename Finder, typename Less, typename SortRest,
         typename MergeMixed>
T* SortFoundOrder(const Finder& order, T* items, T* spare, size_t n, Less less,
                  SortRest sort_rest, MergeMixed merge_mixed) {
  const std::span<const Piece> pieces = order.Pieces();
  if (order.InPlace()) {
    detail::TurnForwards(items, pieces);
    return items;
  }
  const std::span<const size_t> late = order.Late();
  const size_t tail = n - order.Ordered();
  const size_t rest = order.Rest();
  std::unique_ptr<T[]> room;
  T* rest_items = items + order.Ordered();
  if (!late.empty()) {
    room = std::make_unique_for_overwrite<T[]>(2 * rest);
    for (size_t i = 0; i < late.size(); ++i) {
      detail::CopyOne(room.get() + i, items + late[i]);
    }
    detail::CopyItems(room.get() + late.size(), rest_items, tail);
    rest_items = room.get();
  }
  if (rest != 0) {
    sort_rest(rest_items, room ? rest_items + rest : spare, rest);
  }
  const SortedRange<T> sorted_rest{rest_items, rest_items + rest};
  if (order.Disjoint()) {
    return detail::JoinPieces(items, spare, n, pieces, sorted_rest, less);
  }
  detail::TurnForwards(items, pieces);
  if (pieces.size() == 2 && rest == 0) {
    return MergeAdjacent(items, std::max(pieces[0].begin, pieces[1].begin), n,
                         spare, less);
  }
  std::vector<SortedRange<T>> ranges;
  ranges.reserve(pieces.size() + 1);
  for (const Piece& piece : pieces) {
    ranges.push_back({items + piece.begin, items + piece.End()});
  }
  if (rest != 0) {
    ranges.push_back(sorted_rest);
  }
  merge_mixed(std::span<SortedRange<T>>{ranges}, spare);
  return spare;
}

}  // namespace irs::ordering
