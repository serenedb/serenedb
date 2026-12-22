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
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/ordering/few_values.hpp"
#include "iresearch/utils/ordering/key_bits.hpp"
#include "iresearch/utils/ordering/natural_order.hpp"
#include "iresearch/utils/ordering/radix_sort.hpp"
#include "iresearch/utils/ordering/radix_sorter.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/ordering/tuning.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs::ordering {

using WordColumns = std::span<const uint64_t* const>;

class PositionKeys : public InlineKeys {
 public:
  static constexpr bool kOrdersTiedWords = true;

  PositionKeys(const KeyBits& bits, WordColumns words, uint32_t position_bits)
    : _bits{&bits}, _words{words.data()}, _position_bits{position_bits} {}

  size_t Position(uint64_t entry) const {
    return entry & ((uint64_t{1} << _position_bits) - 1);
  }

  uint64_t Entry(size_t position, size_t depth) const {
    return _bits->Packed(_words, position, depth) << _position_bits | position;
  }

  void Fill(uint64_t* entries, size_t n) const {
    const auto fields = _bits->Level(0);
    SDB_ASSERT(!fields.empty());
    const auto fill = [&](KeyBits::Field field, auto start) {
      field.left += _position_bits;
      const uint64_t* const words = _words[field.word];
      for (size_t i = 0; i < n; ++i) {
        entries[i] = start(i) | field.Of(words[i]);
      }
    };
    fill(fields.front(), [](size_t i) { return i; });
    for (const KeyBits::Field& field : fields.subspan(1)) {
      fill(field, [entries](size_t i) { return entries[i]; });
    }
  }

  uint64_t Word(uint64_t entry, size_t) const {
    return entry >> _position_bits;
  }

  bool LastForAll(size_t depth) const { return depth + 1 == _bits->Levels(); }
  bool Last(uint64_t, size_t depth) const { return LastForAll(depth); }

  void Load(uint64_t* entries, size_t n, size_t depth) const {
    for (size_t i = 0; i < n; ++i) {
      entries[i] = Entry(Position(entries[i]), depth);
    }
  }

  size_t SkipShared(uint64_t* entries, size_t n, size_t depth) const {
    Load(entries, n, depth + 1);
    return depth + 1;
  }

  auto LessFrom(size_t depth) const {
    return [keys = *this, depth](uint64_t lhs, uint64_t rhs) {
      if ((lhs ^ rhs) >> keys._position_bits != 0 || keys.LastForAll(depth))
        [[likely]] {
        return lhs < rhs;
      }
      return keys.LessBelow(lhs, rhs, depth);
    };
  }

 private:
  bool LessBelow(uint64_t lhs, uint64_t rhs, size_t depth) const {
    while (++depth != _bits->Levels()) {
      const uint64_t left = Entry(Position(lhs), depth);
      const uint64_t right = Entry(Position(rhs), depth);
      if ((left ^ right) >> _position_bits != 0) {
        return left < right;
      }
    }
    return lhs < rhs;
  }

  const KeyBits* _bits;
  const uint64_t* const* _words;
  uint32_t _position_bits;
};

class ColumnRows : public SteppedRows {
 public:
  ColumnRows(const KeyBits& bits, WordColumns words)
    : _bits{&bits}, _words{words.data()} {}

  uint64_t Word(uint64_t row, size_t depth) const {
    return _bits->Packed(_words, row, depth);
  }

  bool LastForAll(size_t depth) const { return depth + 1 == _bits->Levels(); }
  bool Last(const WordRow&, size_t depth) const { return LastForAll(depth); }

  bool Less(const WordRow& lhs, const WordRow& rhs, size_t depth) const {
    while (++depth != _bits->Levels()) {
      const uint64_t left = Word(lhs.row, depth);
      const uint64_t right = Word(rhs.row, depth);
      if (left != right) {
        return left < right;
      }
    }
    return false;
  }

 private:
  const KeyBits* _bits;
  const uint64_t* const* _words;
};

namespace detail {

template<typename Position>
void SortRowsWithWords(WordColumns words, std::span<const WordRange> ranges,
                       size_t n, Position* order) {
  const KeyBits bits{ranges, 64};
  const ColumnRows rows{bits, words};
  SortBuffer<WordRow> buffer;
  WordRow* const entries = buffer.Start(n);
  for (size_t i = 0; i < n; ++i) {
    entries[i].row = i;
  }
  const auto sorted = buffer.Sort(n, CachedWord{rows});
  for (size_t i = 0; i < n; ++i) {
    order[i] = static_cast<Position>(sorted[i].row);
  }
}

template<typename Position>
void PlaceByCounting(const uint64_t* entries, size_t n, uint32_t key_bits,
                     const PositionKeys& keys, uint32_t unused,
                     Position* order) {
  std::vector<uint32_t> places(size_t{1} << key_bits);
  for (size_t i = 0; i < n; ++i) {
    ++places[keys.Word(entries[i], 0) >> unused];
  }
  uint32_t sum = 0;
  for (uint32_t& place : places) {
    sum += std::exchange(place, sum);
  }
  for (size_t i = 0; i < n; ++i) {
    order[places[keys.Word(entries[i], 0) >> unused]++] =
      static_cast<Position>(i);
  }
}

template<typename ValueAt, typename Position>
void SplitOffDominant(uint64_t* entries, size_t n, uint64_t value,
                      ValueAt value_at, const PositionKeys& keys,
                      Position* order) {
  size_t equal = 0;
  size_t others = 0;
  for (size_t i = 0; i < n; ++i) {
    const uint64_t entry = entries[i];
    const bool is_equal = value_at(i) == value;
    order[equal] = static_cast<Position>(i);
    equal += is_equal;
    entries[others] = entry;
    others += !is_equal;
  }
  RadixSorter<uint64_t, PositionKeys>{keys}.SortInPlace(
    entries, entries + others, others);
  const uint64_t* const above = std::partition_point(
    entries, entries + others,
    [&](uint64_t entry) { return value_at(keys.Position(entry)) < value; });
  const auto below = static_cast<size_t>(above - entries);
  std::copy_backward(order, order + equal, order + below + equal);
  for (size_t i = 0; i < others; ++i) {
    order[i < below ? i : i + equal] =
      static_cast<Position>(keys.Position(entries[i]));
  }
}

template<uint32_t Levels, typename ValueAt, typename Position>
void SplitByValues(uint64_t* entries, uint64_t* sorted, size_t n,
                   const FrequentValues& values, ValueAt value_at,
                   const PositionKeys& keys, Position* order) {
  constexpr size_t kBuckets = size_t{2} << Levels;
  const auto room = std::make_unique_for_overwrite<uint8_t[]>(n);
  uint8_t* IRS_RESTRICT const labels = room.get();
  std::array<uint32_t, kBuckets + 1> ends{};
  for (size_t i = 0; i < n; ++i) {
    const size_t bucket = values.BucketOf<Levels>(value_at(i));
    labels[i] = static_cast<uint8_t>(bucket);
    ++ends[bucket + 1];
  }
  for (size_t bucket = 0; bucket < kBuckets; ++bucket) {
    ends[bucket + 1] += ends[bucket];
  }
  auto places = ends;
  for (size_t i = 0; i < n; ++i) {
    sorted[places[labels[i]]++] = entries[i];
  }
  RadixSorter<uint64_t, PositionKeys> sorter{keys};
  for (size_t bucket = 0; bucket < kBuckets; bucket += 2) {
    const size_t size = ends[bucket + 1] - ends[bucket];
    if (size > 1) {
      sorter.SortInPlace(sorted + ends[bucket], entries, size);
    }
  }
  for (size_t i = 0; i < n; ++i) {
    order[i] = static_cast<Position>(keys.Position(sorted[i]));
  }
}

template<typename ValueAt, typename Position>
bool SortFrequentValues(ValueAt value_at, size_t n, const PositionKeys& keys,
                        Position* order, uint64_t* scratch) {
  FrequentValues values;
  if (n < tuning::kFrequentLooked || !values.Find(n, value_at)) {
    return false;
  }
  keys.Fill(scratch, n);
  if (values.HasDominant()) {
    SplitOffDominant(scratch, n, values.Dominant(), value_at, keys, order);
    return true;
  }
  Resolve<FrequentValues::LevelsAxis>(values.Levels(), [&]<uint32_t Levels> {
    SplitByValues<Levels>(scratch, scratch + n, n, values, value_at, keys,
                          order);
  });
  return true;
}

template<typename Position>
bool SortFewValues(WordColumns words, size_t n, const KeyBits& bits,
                   uint32_t position_bits, const PositionKeys& keys,
                   Position* order, uint64_t* scratch) {
  if (bits.Levels() == 1 && bits.Bits() <= tuning::kCountedBits &&
      size_t{1} << bits.Bits() <= tuning::kCountedPerRow * n) {
    keys.Fill(scratch, n);
    PlaceByCounting(scratch, n, bits.Bits(), keys,
                    64 - position_bits - bits.Bits(), order);
    return true;
  }
  if (words.size() == 1) {
    return SortFrequentValues(
      [column = words[0]](size_t i) { return column[i]; }, n, keys, order,
      scratch);
  }
  return bits.Levels() == 1 &&
         SortFrequentValues(
           [&keys](size_t i) { return keys.Word(keys.Entry(i, 0), 0); }, n,
           keys, order, scratch);
}

template<typename Position, typename Before, typename BitsFor>
bool SortPositionsBy(Before before, WordColumns words,
                     std::span<const WordRange> ranges, BitsFor bits_for,
                     size_t n, Position* order, uint64_t* scratch) {
  OrderFinder found{
    n, before,
    words.size() == 1 ? tuning::kPositionOrder : tuning::kRadixWideOrder};
  const bool ordered = found.Find();
  const size_t rest = found.Rest();
  const bool follows =
    ordered && found.Disjoint() && rest * tuning::kUneven <= n;
  const auto position_bits = static_cast<uint32_t>(std::bit_width(n - 1));
  const KeyBits& bits = bits_for(position_bits);
  const PositionKeys keys{bits, words, position_bits};
  if (!ordered &&
      SortFewValues(words, n, bits, position_bits, keys, order, scratch)) {
    return false;
  }
  if (!follows && bits.Levels() > 1 && n > tuning::kPositionsTied) {
    SortRowsWithWords(words, ranges, n, order);
    return false;
  }
  if (!follows) {
    keys.Fill(scratch, n);
    const uint64_t* const sorted =
      ordered ? RadixSort(scratch, scratch + n, n, keys)
              : RadixSorter<uint64_t, PositionKeys>{keys}.Sort(scratch,
                                                               scratch + n, n);
    for (size_t i = 0; i < n; ++i) {
      order[i] = static_cast<Position>(keys.Position(sorted[i]));
    }
    return false;
  }
  size_t size = 0;
  for (const size_t row : found.Late()) {
    scratch[size++] = keys.Entry(row, 0);
  }
  for (size_t row = found.Ordered(); row < n; ++row) {
    scratch[size++] = keys.Entry(row, 0);
  }
  if (size != 0) {
    RadixSorter<uint64_t, PositionKeys>{keys}.SortInPlace(scratch,
                                                          scratch + size, size);
  }
  Position* out = order;
  MergeRest(
    found.Pieces(), size,
    [&](size_t i, size_t row) {
      return before(keys.Position(scratch[i]), row);
    },
    [&](const Piece& piece, size_t from, size_t count) {
      const size_t first = piece.Row(from);
      const size_t step = piece.backwards ? ~size_t{0} : 1;
      for (size_t i = 0; i < count; ++i) {
        out[i] = static_cast<Position>(first + i * step);
      }
      out += count;
    },
    [&](size_t i) {
      *out++ = static_cast<Position>(keys.Position(scratch[i]));
    });
  return found.Pieces().size() == 1 && found.InPlace() &&
         !found.Pieces()[0].backwards;
}

}  // namespace detail

class PositionSorter {
 public:
  PositionSorter(WordColumns words, std::span<const WordRange> ranges)
    : _words{words.begin(), words.end()},
      _ranges{ranges.begin(), ranges.end()},
      _shifted(words.size()),
      _is_constant{absl::c_all_of(
        ranges, [](const WordRange& range) { return range.varying == 0; })} {}

  template<typename Position>
  bool Sort(size_t begin, size_t end, Position* order,
            SortBuffer<uint64_t>& buffer) {
    if (_is_constant || end - begin < 2) {
      std::iota(order, order + (end - begin), Position{0});
      return true;
    }
    for (size_t i = 0; i < _words.size(); ++i) {
      _shifted[i] = _words[i] + begin;
    }
    uint64_t* const scratch = buffer.Start(end - begin);
    const WordColumns words{_shifted};
    if (words.size() == 1) {
      return SortBy(
        [column = words[0]](size_t lhs, size_t rhs) {
          return column[lhs] < column[rhs];
        },
        end - begin, order, scratch);
    }
    return SortBy(
      [words](size_t lhs, size_t rhs) {
        for (const uint64_t* const column : words) {
          if (column[lhs] != column[rhs]) {
            return column[lhs] < column[rhs];
          }
        }
        return false;
      },
      end - begin, order, scratch);
  }

 private:
  template<typename Before, typename Position>
  bool SortBy(Before before, size_t n, Position* order, uint64_t* scratch) {
    return detail::SortPositionsBy(
      before, WordColumns{_shifted}, _ranges,
      [this](uint32_t position_bits) -> const KeyBits& {
        std::optional<KeyBits>& bits = _bits[position_bits];
        return bits ? *bits : bits.emplace(_ranges, 64 - position_bits);
      },
      n, order, scratch);
  }

  std::vector<const uint64_t*> _words;
  std::vector<WordRange> _ranges;
  std::vector<const uint64_t*> _shifted;
  std::array<std::optional<KeyBits>, 64> _bits;
  bool _is_constant;
};

}  // namespace irs::ordering
