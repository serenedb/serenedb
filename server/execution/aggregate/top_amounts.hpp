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
#include <absl/base/optimization.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <span>
#include <type_traits>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/sort/select.hpp"
#include "iresearch/utils/sort/top_k.hpp"

namespace irs {

class TopFloor {
 public:
  static constexpr size_t kMostParts = size_t{1} << 14;

  explicit TopFloor(int64_t start) { Restart(start); }

  int64_t Proven() const { return _proven.load(std::memory_order_relaxed); }
  int64_t LeastKept() const {
    return std::max(Proven(), _least_kept.load(std::memory_order_relaxed));
  }
  int64_t LeastKept(size_t part) const {
    const int64_t ties = _ties.load(std::memory_order_relaxed);
    const auto last_part = kLastPart - static_cast<size_t>(ties & kLastPart);
    return std::max(LeastKept(), (ties >> kPartBits) + (part > last_part));
  }

  void Raise(int64_t proven, bool holds_enough_ties) {
    RaiseTo(_proven, proven);
    if (holds_enough_ties) {
      RaiseTo(_least_kept, proven + 1);
    }
  }
  void RaiseTies(int64_t amount, size_t part) {
    SDB_ASSERT(part <= kLastPart);
    RaiseTo(_ties,
            amount << kPartBits | static_cast<int64_t>(kLastPart - part));
  }
  void Restart(int64_t start) {
    _proven.store(start, std::memory_order_relaxed);
    _least_kept.store(start, std::memory_order_relaxed);
    _ties.store(0, std::memory_order_relaxed);
  }

 private:
  static constexpr int kPartBits = std::countr_zero(kMostParts);
  static constexpr size_t kLastPart = kMostParts - 1;

  static void RaiseTo(std::atomic<int64_t>& amount, int64_t raised) {
    if (amount.load(std::memory_order_relaxed) < raised) {
      amount.fetch_max(raised, std::memory_order_relaxed);
    }
  }

  ABSL_CACHELINE_ALIGNED std::atomic<int64_t> _proven;
  std::atomic<int64_t> _least_kept;
  std::atomic<int64_t> _ties;
};

template<typename Word>
void AddLoad(Word& load, uint64_t amount) {
  load = static_cast<Word>(
    std::min<uint64_t>(load + amount, std::numeric_limits<Word>::max()));
}

template<typename Word>
Word NthLargest(std::span<const Word> loads, size_t nth,
                std::vector<Word>& scratch) {
  scratch.assign(loads.begin(), loads.end());
  ordering::Select(scratch.data(), scratch.size(), nth, std::greater{});
  return scratch[nth];
}

struct LoadRange {
  uint64_t low;
  uint64_t high;
  bool drops_lower;
};

template<typename Word>
class HeaviestFirst {
 public:
  bool Start(std::span<const Word> loads, size_t bins, uint64_t least,
             uint64_t slack = 0) {
    _heavy.resize(loads.size());
    size_t count = 0;
    for (const Word load : loads) {
      _heavy[count] = load;
      count += load > least;
    }
    if (count <= bins) {
      return false;
    }
    ordering::Select(_heavy.data(), count, bins - 1, std::greater{});
    _heaviest = _heavy[bins - 1] - slack;
    _round = Round::Heaviest;
    return true;
  }
  void TakeRest() { _round = Round::Rest; }
  void TakeAll() { _round = Round::All; }

  bool TakesAll() const { return _round == Round::All; }
  LoadRange Taken(uint64_t least) const {
    static constexpr uint64_t kUnbounded = std::numeric_limits<uint64_t>::max();
    return _round == Round::Heaviest
             ? LoadRange{_heaviest, kUnbounded, false}
             : LoadRange{least, TakesAll() ? kUnbounded : _heaviest, true};
  }

 private:
  enum class Round : uint8_t {
    All,
    Heaviest,
    Rest,
  };

  Round _round = Round::All;
  uint64_t _heaviest = 0;
  std::vector<Word> _heavy;
};

template<typename Item>
class TopByAmount {
 public:
  static constexpr int64_t kUnknown = std::numeric_limits<int64_t>::min();

  TopByAmount(TopFloor& floor, size_t limit, size_t spare_ties, bool drops_ties)
    : _floor{floor},
      _limit{limit},
      _most_ties{limit + spare_ties},
      _drops_ties{drops_ties} {}

  size_t Size() const { return _size; }
  bool CanRaiseFloor() const { return _size >= _limit; }
  void StartPart(size_t part) { _part = part; }
  int64_t LeastKept() const {
    const int64_t proven = _floor.Proven();
    return std::max(proven + (_drops_proven && proven != kMost), _least_kept);
  }
  std::span<Item> Items() { return {_items.data(), _size}; }

  Item* RoomAtEnd(size_t count) {
    if (_size + count > _items.size()) {
      _items.resize(std::max(_size + count, 2 * _items.size()));
    }
    return _items.data() + _size;
  }
  void Added(size_t count) { _size += count; }
  void Add(const Item& item) {
    *RoomAtEnd(1) = item;
    Added(1);
  }
  void Truncate(size_t size) {
    SDB_ASSERT(size <= _size);
    _size = size;
  }
  void Clear(size_t room = 0) {
    _size = 0;
    _least_kept = kUnknown;
    _drops_proven = false;
    if (room > _items.size()) {
      _items.clear();
      _items.resize(room);
    }
  }

  template<typename ReadAmounts, typename Before = std::nullptr_t>
  void Compact(const ReadAmounts& read_amounts, bool keeps_unknown,
               const Before& before = nullptr) {
    int64_t* const amounts = RoomFor(_amounts, _size);
    read_amounts(Items(), amounts);
    if (CanRaiseFloor()) {
      RaiseFloor({amounts, _size});
    }
    const int64_t proven = _floor.Proven();
    const int64_t least = std::max(proven, _least_kept);
    Item* const items = _items.data();
    size_t kept = 0;
    size_t known = 0;
    for (size_t i = 0; i < _size; ++i) {
      const Item item = items[i];
      const int64_t amount = amounts[i];
      const bool is_known = amount != kUnknown;
      const bool keeps =
        is_known ? amount >= least : keeps_unknown || least == kUnknown;
      items[i] = items[kept];
      amounts[i] = amounts[kept];
      items[kept] = item;
      amounts[kept] = amount;
      kept += keeps;
      known += keeps && is_known;
    }
    if (least > proven && known < _most_ties) {
      static constexpr bool kAnyTies = std::is_same_v<Before, std::nullptr_t>;
      const size_t room = _most_ties - known;
      const size_t most = kAnyTies ? kept + room : _size;
      size_t end = kept;
      for (size_t i = kept; i < _size && end < most; ++i) {
        items[end] = items[i];
        end += amounts[i] == proven;
      }
      const size_t last = std::min(end, kept + room);
      if constexpr (!kAnyTies) {
        std::nth_element(items + kept, items + last, items + end, before);
      }
      known += last - kept;
      kept = last;
    }
    _drops_proven = _drops_ties && !_part && known >= _most_ties;
    _size = kept;
  }

 private:
  static constexpr int64_t kMost = std::numeric_limits<int64_t>::max();

  void RaiseFloor(std::span<const int64_t> amounts) {
    _best.Restart(_limit);
    for (const int64_t amount : amounts) {
      _best.Add(amount);
    }
    const int64_t kth = *_best.Worst();
    const auto has_enough_ties = [&] {
      return _most_ties == _limit ||
             static_cast<size_t>(absl::c_count_if(amounts, [&](int64_t amount) {
               return amount >= kth;
             })) >= _most_ties;
    };
    const bool holds_enough_ties =
      _drops_ties && kth != kUnknown && kth != kMost && has_enough_ties();
    _floor.Raise(kth, holds_enough_ties && !_part);
    if (holds_enough_ties) {
      _least_kept = kth + 1;
      if (_part) {
        _floor.RaiseTies(kth, *_part);
      }
    }
  }

  TopFloor& _floor;
  const size_t _limit;
  const size_t _most_ties;
  const bool _drops_ties;
  size_t _size = 0;
  int64_t _least_kept = kUnknown;
  bool _drops_proven = false;
  std::optional<size_t> _part;
  ScratchVector<Item> _items;
  ScratchVector<int64_t> _amounts;
  ordering::BestValues<int64_t> _best;
};

}  // namespace irs
