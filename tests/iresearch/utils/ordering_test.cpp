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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/utils/lower_bound.hpp>
#include <iresearch/utils/ordering/key_plan.hpp>
#include <iresearch/utils/ordering/merge_parts.hpp>
#include <iresearch/utils/ordering/merge_ranges.hpp>
#include <iresearch/utils/ordering/position_sort.hpp>
#include <iresearch/utils/ordering/radix_sort.hpp>
#include <iresearch/utils/ordering/select.hpp>
#include <iresearch/utils/ordering/sort_keys.hpp>
#include <iresearch/utils/ordering/sorted_merge.hpp>
#include <iresearch/utils/ordering/text_words.hpp>
#include <iresearch/utils/ordering/top_k.hpp>
#include <iresearch/utils/ordering/unstable_sort.hpp>
#include <iresearch/utils/string.hpp>
#include <iterator>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "tests_shared.hpp"

namespace {

using irs::ordering::CachedWord;
using irs::ordering::InlineWords;
using irs::ordering::KeyBits;
using irs::ordering::WordRange;
using irs::ordering::WordRow;

using Rng = std::mt19937_64;

struct KeyAndPlace {
  uint64_t key;
  uint64_t place;

  auto operator<=>(const KeyAndPlace&) const = default;
};

uint64_t RandomMask(Rng& rng) {
  switch (rng() % 5) {
    case 0:
      return ~uint64_t{0};
    case 1:
      return rng() & rng();
    case 2:
      return rng() & rng() & rng() & rng();
    case 3:
      return (~uint64_t{0} >> rng() % 64) << rng() % 64;
    default:
      return uint64_t{1} << rng() % 64;
  }
}

size_t RandomSize(Rng& rng, size_t round) {
  return round % 100 == 0 ? 50'000 + rng() % 50'000
                          : rng() % (size_t{1} << rng() % 13);
}

std::vector<uint64_t> RandomWords(Rng& rng, size_t n) {
  std::vector<uint64_t> words(n);
  if (rng() % 4 == 0) {
    const uint64_t step = 1 + rng() % 5000;
    for (size_t i = 0; i < n; ++i) {
      words[i] = i * step;
    }
    absl::c_shuffle(words, rng);
    return words;
  }
  const uint64_t mask = RandomMask(rng);
  const uint64_t base = rng() & ~mask;
  for (uint64_t& word : words) {
    word = base | (rng() & mask);
  }
  return words;
}

template<typename T>
void Arrange(std::vector<T>& items, Rng& rng) {
  const size_t n = items.size();
  if (n == 0) {
    return;
  }
  const std::span all{items};
  const auto sort = [](std::span<T> part) { absl::c_sort(part); };
  switch (rng() % 8) {
    case 0:
      sort(all);
      break;
    case 1:
      sort(all);
      absl::c_reverse(all);
      break;
    case 2:
      sort(all.first(rng() % (n + 1)));
      break;
    case 3: {
      const size_t runs = 1 + rng() % 9;
      for (size_t run = 0; run < runs; ++run) {
        const auto part =
          all.subspan(n * run / runs, n * (run + 1) / runs - n * run / runs);
        sort(part);
        if (rng() % 3 == 0) {
          absl::c_reverse(part);
        }
      }
      break;
    }
    case 4:
      sort(all);
      for (size_t moves = rng() % (n / 20 + 2); moves != 0; --moves) {
        const size_t from = rng() % n;
        const size_t to = rng() % n;
        const auto [first, last] = std::minmax(from, to);
        const std::span<T> part = all.subspan(first, last - first + 1);
        absl::c_rotate(part, part.begin() + 1);
      }
      break;
    case 5: {
      const T common = items[rng() % n];
      for (T& item : items) {
        if (rng() % 8 != 0) {
          item = common;
        }
      }
      break;
    }
    default:
      break;
  }
}

template<typename T>
std::vector<T> Sorted(std::vector<T> items) {
  absl::c_sort(items);
  return items;
}

template<typename T>
class Guarded {
 public:
  explicit Guarded(const std::vector<T>& items) : _size{items.size()} {
    std::memset(_around.data(), kUntouched, sizeof(_around));
    const T around = std::bit_cast<T>(_around);
    _items.assign(_size + 2 * kGuard, around);
    absl::c_copy(items, _items.begin() + kGuard);
  }

  T* Data() { return _items.data() + kGuard; }
  std::span<T> Items() { return {Data(), _size}; }

  bool IsIntact() const {
    const auto untouched = [&](std::span<const T> part) {
      return absl::c_all_of(part, [&](const T& item) {
        return std::bit_cast<std::array<unsigned char, sizeof(T)>>(item) ==
               _around;
      });
    };
    return untouched(std::span{_items}.first(kGuard)) &&
           untouched(std::span{_items}.last(kGuard));
  }

 private:
  static constexpr size_t kGuard = 64;
  static constexpr int kUntouched = 0xA5;

  size_t _size;
  std::array<unsigned char, sizeof(T)> _around;
  std::vector<T> _items;
};

template<typename T, typename Less, typename Sort>
void CheckSort(const std::vector<T>& items, Less less, Sort sort) {
  Guarded<T> work{items};
  sort(work.Data(), items.size());
  ASSERT_TRUE(work.IsIntact());
  ASSERT_TRUE(absl::c_is_sorted(work.Items(), less));
  ASSERT_EQ(Sorted(std::vector(work.Items().begin(), work.Items().end())),
            Sorted(items));
}

template<typename T, typename Keys, typename Less>
void CheckSorts(const std::vector<T>& items, Keys keys, Less less) {
  CheckSort(items, less, [&](T* data, size_t n) {
    irs::ordering::UnstableSort(data, n, less);
  });
  CheckSort(items, less, [&](T* data, size_t n) {
    Guarded<T> spare{items};
    const T* const sorted =
      irs::ordering::RadixSort(data, spare.Data(), n, keys);
    ASSERT_TRUE(spare.IsIntact());
    if (sorted != data) {
      std::copy_n(sorted, n, data);
    }
  });
  CheckSort(items, less, [&](T* data, size_t n) {
    irs::ordering::RadixSortInPlace(std::span{data, n}, keys);
  });
}

TEST(OrderingTest, SortsGiveTheOrderOfTheStandardSort) {
  Rng rng{1};
  for (size_t round = 0; round != 600; ++round) {
    SCOPED_TRACE(round);
    const size_t n = RandomSize(rng, round);
    auto words = RandomWords(rng, n);
    Arrange(words, rng);
    const auto itself = [](uint64_t word) { return word; };
    ASSERT_NO_FATAL_FAILURE(
      CheckSorts(words, irs::ordering::OneWord{itself}, std::less<>{}));

    std::vector<KeyAndPlace> rows(n);
    std::vector<InlineWords<2>> wide(n);
    const auto low = RandomWords(rng, n);
    for (size_t i = 0; i < n; ++i) {
      rows[i] = {words[i], i};
      wide[i] = {{words[i] >> 60, low[i]}};
    }
    ASSERT_NO_FATAL_FAILURE(CheckSorts(
      rows,
      irs::ordering::OneWord{[](const KeyAndPlace& row) { return row.key; }},
      [](const KeyAndPlace& lhs, const KeyAndPlace& rhs) {
        return lhs.key < rhs.key;
      }));
    Arrange(wide, rng);
    ASSERT_NO_FATAL_FAILURE(CheckSorts(
      wide,
      irs::ordering::TwoWords{[](const InlineWords<2>& item, size_t depth) {
        return item.words[depth];
      }},
      std::less<>{}));
  }
}

TEST(OrderingTest, SortedBlocksInAnyOrderArePutTogether) {
  Rng rng{28};
  constexpr size_t kBlock = 4000;
  for (const size_t blocks : {3, 5, 8}) {
    for (const bool first_stays : {false, true}) {
      SCOPED_TRACE(absl::StrCat(blocks, " blocks, ", first_stays));
      std::vector<uint64_t> places(blocks);
      absl::c_iota(places, uint64_t{0});
      std::rotate(places.begin() + first_stays, places.end() - 1, places.end());
      std::vector<uint64_t> words;
      for (const uint64_t place : places) {
        for (size_t row = 0; row < kBlock; ++row) {
          words.push_back(place * kBlock + row);
        }
      }
      ASSERT_NO_FATAL_FAILURE(CheckSorts(
        words, irs::ordering::OneWord{[](uint64_t word) { return word; }},
        std::less<>{}));
    }
  }
}

TEST(OrderingTest, StretchesOfOtherValuesInAnyOrderArePutTogether) {
  std::vector<uint64_t> words;
  const auto add = [&](uint64_t least, size_t size, bool falls) {
    for (size_t i = 0; i < size; ++i) {
      words.push_back(least + (falls ? size - 1 - i : i));
    }
  };
  const auto check = [&] {
    ASSERT_NO_FATAL_FAILURE(CheckSorts(
      words, irs::ordering::OneWord{[](uint64_t word) { return word; }},
      std::less<>{}));
    std::vector<KeyAndPlace> rows(words.size());
    for (size_t i = 0; i < rows.size(); ++i) {
      rows[i] = {words[i], i};
    }
    ASSERT_NO_FATAL_FAILURE(CheckSorts(
      rows,
      irs::ordering::OneWord{[](const KeyAndPlace& row) { return row.key; }},
      [](const KeyAndPlace& lhs, const KeyAndPlace& rhs) {
        return lhs.key < rhs.key;
      }));
  };
  add(0, 1000, false);
  add(2001, 1000, true);
  add(5000, 1000, false);
  add(4000, 1000, false);
  ASSERT_NO_FATAL_FAILURE(check());
  Rng rng{30};
  for (size_t round = 0; round != 400; ++round) {
    SCOPED_TRACE(round);
    words.clear();
    std::vector<uint64_t> places(2 + rng() % 6);
    absl::c_iota(places, uint64_t{0});
    std::shuffle(places.begin() + rng() % 2, places.end(), rng);
    for (const uint64_t place : places) {
      add(place * 10'000, 100 + rng() % 2000, rng() % 2 == 0);
    }
    for (size_t stray = round % 2 == 0 ? 0 : rng() % 5; stray != 0; --stray) {
      words.insert(words.begin() + static_cast<ptrdiff_t>(rng() % words.size()),
                   rng() % 70'000);
    }
    ASSERT_NO_FATAL_FAILURE(check());
  }
}

TEST(OrderingTest, ManyNeighbouringWordsAreSorted) {
  Rng rng{25};
  constexpr size_t kRows = size_t{1} << 19;
  static_assert(kRows > irs::ordering::tuning::kTwoPassItems);
  for (const size_t repeated : {1, 256}) {
    SCOPED_TRACE(repeated);
    std::vector<KeyAndPlace> rows(kRows);
    for (size_t row = 0; row < kRows; ++row) {
      rows[row] = {row / repeated, row};
    }
    absl::c_shuffle(rows, rng);
    ASSERT_NO_FATAL_FAILURE(CheckSorts(
      rows,
      irs::ordering::OneWord{[](const KeyAndPlace& row) { return row.key; }},
      [](const KeyAndPlace& lhs, const KeyAndPlace& rhs) {
        return lhs.key < rhs.key;
      }));
  }
}

TEST(OrderingTest, ManyWordsOfAnyValueAreSorted) {
  Rng rng{29};
  std::vector<uint64_t> words(irs::ordering::tuning::kTwoPassItems + 60'000);
  absl::c_generate(words, std::ref(rng));
  ASSERT_NO_FATAL_FAILURE(CheckSorts(
    words, irs::ordering::OneWord{[](uint64_t word) { return word; }},
    std::less<>{}));
}

TEST(OrderingTest, TwoRangesAreMergedWhateverTheirSizes) {
  Rng rng{26};
  const auto less = [](const KeyAndPlace& lhs, const KeyAndPlace& rhs) {
    return lhs.key < rhs.key;
  };
  constexpr size_t kSizes[] = {0, 1, 7, 300, 5000};
  for (size_t round = 0; round != 400; ++round) {
    SCOPED_TRACE(round);
    const size_t left = kSizes[rng() % std::size(kSizes)];
    const size_t right = kSizes[rng() % std::size(kSizes)];
    const uint64_t distinct = 1 + rng() % 10'000;
    const uint64_t above = rng() % 4 == 0 ? distinct : 0;
    std::vector<KeyAndPlace> items(left + right);
    for (size_t i = 0; i < items.size(); ++i) {
      items[i].key = rng() % distinct + (i < left ? 0 : above);
    }
    const auto middle = items.begin() + static_cast<ptrdiff_t>(left);
    std::sort(items.begin(), middle, less);
    std::sort(middle, items.end(), less);
    for (size_t i = 0; i < items.size(); ++i) {
      items[i].place = i;
    }
    auto merged = items;
    std::inplace_merge(merged.begin(),
                       merged.begin() + static_cast<ptrdiff_t>(left),
                       merged.end(), less);

    Guarded<KeyAndPlace> work{items};
    Guarded<KeyAndPlace> spare{items};
    KeyAndPlace* const begin = work.Data();
    KeyAndPlace* const end = begin + items.size();
    irs::ordering::MergeTwo<KeyAndPlace>(
      {begin, begin + left}, {begin + left, end}, spare.Data(), less);
    ASSERT_TRUE(absl::c_equal(spare.Items(), merged));
    if (left != 0 && right != 0) {
      const KeyAndPlace* const sorted = irs::ordering::MergeAdjacent(
        begin, left, items.size(), spare.Data(), less);
      ASSERT_TRUE(std::equal(merged.begin(), merged.end(), sorted));
    }
    ASSERT_TRUE(work.IsIntact());
    ASSERT_TRUE(spare.IsIntact());
  }
}

TEST(OrderingTest, ABrokenComparisonStaysInsideTheItems) {
  Rng rng{2};
  for (size_t round = 0; round != 400; ++round) {
    SCOPED_TRACE(round);
    const size_t n = rng() % 3000;
    auto words = RandomWords(rng, n);
    Arrange(words, rng);
    enum class Kind {
      Always,
      NotAfter,
      Random,
    };
    const auto kind = static_cast<Kind>(rng() % 3);
    const auto less = [&](uint64_t lhs, uint64_t rhs) {
      return kind == Kind::Always ||
             (kind == Kind::NotAfter ? lhs <= rhs : rng() % 2 == 0);
    };
    Guarded<uint64_t> work{words};
    if (rng() % 2 == 0) {
      irs::ordering::UnstableSort(work.Data(), n, less);
    } else if (n != 0) {
      irs::ordering::Select(work.Data(), n, rng() % n, less);
    }
    ASSERT_TRUE(work.IsIntact());
    const auto before = Sorted(words);
    const auto after =
      Sorted(std::vector(work.Items().begin(), work.Items().end()));
    if (kind != Kind::Random) {
      ASSERT_EQ(after, before);
      continue;
    }
    for (const uint64_t word : after) {
      ASSERT_TRUE(absl::c_binary_search(before, word));
    }
  }
}

using Key = std::array<uint64_t, 3>;

class KeyTable {
 public:
  KeyTable(Rng& rng, size_t n) : _parts{1 + rng() % 3} {
    std::vector<Key> keys(n);
    for (size_t part = 0; part < _parts; ++part) {
      const auto words = RandomWords(rng, n);
      for (size_t row = 0; row < n; ++row) {
        keys[row][part] = words[row];
      }
    }
    Arrange(keys, rng);
    Fill(keys);
  }

  explicit KeyTable(const std::vector<Key>& keys) : _parts{3} { Fill(keys); }

  size_t Parts() const { return _parts; }
  irs::ordering::WordColumns Columns() const {
    return {_pointers.data(), _parts};
  }
  std::span<const WordRange> Ranges() const { return _ranges; }

  Key Of(uint64_t row) const {
    Key key{};
    for (size_t part = 0; part < _parts; ++part) {
      key[part] = _columns[part][row];
    }
    return key;
  }

  auto Rows() const { return irs::ordering::ColumnRows{_bits, Columns()}; }
  auto Keys() const { return CachedWord{Rows()}; }

  std::vector<WordRow> Items() const {
    std::vector<WordRow> items;
    for (size_t row = 0; row < _columns[0].size(); ++row) {
      items.push_back({Rows().Word(row, 0), row});
    }
    return items;
  }

  std::vector<Key> SortedKeys() const {
    std::vector<Key> keys;
    for (size_t row = 0; row < _columns[0].size(); ++row) {
      keys.push_back(Of(row));
    }
    return Sorted(std::move(keys));
  }

 private:
  void Fill(const std::vector<Key>& keys) {
    for (size_t part = 0; part < _parts; ++part) {
      for (const Key& key : keys) {
        _columns[part].push_back(key[part]);
      }
      _pointers[part] = _columns[part].data();
      _ranges.push_back(WordRange::Of(_pointers[part], keys.size()));
    }
    _bits = KeyBits{_ranges, 64};
  }

  size_t _parts;
  std::array<std::vector<uint64_t>, 3> _columns;
  std::array<const uint64_t*, 3> _pointers{};
  std::vector<WordRange> _ranges;
  KeyBits _bits;
};

TEST(OrderingTest, PackedBitsOfSomeRowsGiveTheirBitsAmongAllRows) {
  Rng rng{21};
  for (size_t round = 0; round != 3000; ++round) {
    SCOPED_TRACE(round);
    const size_t n = 2 + rng() % 200;
    const size_t some = 1 + rng() % n;
    std::array<std::vector<uint64_t>, 3> columns;
    std::array<const uint64_t*, 3> words;
    std::vector<WordRange> of_all;
    std::vector<WordRange> of_some;
    for (size_t part = 0; part < columns.size(); ++part) {
      columns[part] = RandomWords(rng, n);
      if (rng() % 2 == 0) {
        absl::c_sort(columns[part]);
      }
      words[part] = columns[part].data();
      of_all.push_back(WordRange::Of(words[part], n));
      of_some.push_back(WordRange::Of(words[part], some));
    }
    const KeyBits all{of_all, 64};
    const KeyBits own{of_some, 64};
    for (size_t row = 0; row < some; ++row) {
      const uint64_t packed = own.Packed(words.data(), row, 0);
      uint64_t bits = 0;
      for (const KeyBits::Field& field : all.Level(0)) {
        uint64_t value = of_some[field.word].least;
        for (const KeyBits::Field& known : own.Level(0)) {
          if (known.word == field.word) {
            value = known.ValueIn(packed);
          }
        }
        bits |= field.Of(value);
      }
      ASSERT_EQ(bits, all.Packed(words.data(), row, 0)) << row;
    }
  }
}

void CheckPositions(const KeyTable& table, size_t begin, size_t end,
                    irs::ordering::PositionSorter& sorter) {
  std::vector<uint32_t> order(end - begin);
  std::vector<uint64_t> scratch(2 * (end - begin));
  const bool was_in_order =
    sorter.Sort(begin, end, order.data(), scratch.data());
  ASSERT_TRUE(absl::c_is_sorted(order, [&](uint32_t lhs, uint32_t rhs) {
    return table.Of(begin + lhs) < table.Of(begin + rhs);
  }));
  const bool is_untouched = absl::c_is_sorted(order);
  ASSERT_TRUE(!was_in_order || is_untouched);
  absl::c_sort(order);
  for (size_t i = 0; i < order.size(); ++i) {
    ASSERT_EQ(order[i], i);
  }
}

TEST(OrderingTest, PositionsOfAnyPartOfTheRowsAreSorted) {
  Rng rng{3};
  for (size_t round = 0; round != 400; ++round) {
    SCOPED_TRACE(round);
    const size_t n = 1 + RandomSize(rng, round);
    const KeyTable table{rng, n};
    irs::ordering::PositionSorter sorter{table.Columns(), table.Ranges()};
    for (size_t part = 0; part != 4; ++part) {
      const size_t begin = part == 0 ? 0 : rng() % n;
      const size_t end = part == 0 ? n : begin + rng() % (n - begin + 1);
      ASSERT_NO_FATAL_FAILURE(CheckPositions(table, begin, end, sorter));
    }
  }
}

TEST(OrderingTest, PositionsOfManyRowsAreSorted) {
  Rng rng{27};
  constexpr size_t kRows = irs::ordering::tuning::kPositionsTied + 20'000;
  for (const uint64_t mask : {~uint64_t{0}, uint64_t{0xFFFFFFFFFF}}) {
    for (const bool almost_sorted : {false, true}) {
      SCOPED_TRACE(absl::StrCat(mask, " ", almost_sorted));
      std::vector<Key> keys(kRows);
      for (Key& key : keys) {
        key = {rng() % 1000 * 0x9E3779B97F4A7C15 & mask,
               mask == ~uint64_t{0} ? rng() : 0, 0};
      }
      if (almost_sorted) {
        absl::c_sort(keys);
        for (size_t moved = 0; moved != 100; ++moved) {
          std::swap(keys[rng() % kRows], keys[rng() % kRows]);
        }
      }
      const KeyTable table{keys};
      irs::ordering::PositionSorter sorter{table.Columns(), table.Ranges()};
      ASSERT_NO_FATAL_FAILURE(CheckPositions(table, 0, kRows, sorter));
    }
  }
}

TEST(OrderingTest, PositionsOfEqualRowsStayAsTheyAre) {
  for (const size_t n : {0, 1, 2, 20, 600, 40'000}) {
    for (const size_t parts : {1, 2}) {
      SCOPED_TRACE(absl::StrCat(n, " rows of ", parts, " words"));
      const std::vector<uint64_t> words(n, 7);
      const std::vector<const uint64_t*> columns(parts, words.data());
      const std::vector<WordRange> ranges(parts,
                                          WordRange::Of(words.data(), n));
      std::vector<uint32_t> order(n);
      std::vector<uint64_t> scratch(2 * n);
      ASSERT_TRUE(irs::ordering::PositionSorter(columns, ranges)
                    .Sort(0, n, order.data(), scratch.data()));
      for (size_t i = 0; i < n; ++i) {
        ASSERT_EQ(order[i], i);
      }
    }
  }
}

std::vector<uint64_t> FewValues(Rng& rng, size_t n, size_t distinct,
                                bool are_neighbours, size_t dominant_percent,
                                size_t rare_per_mille) {
  const uint64_t first = rng();
  std::vector<uint64_t> values(distinct);
  for (size_t i = 0; i < distinct; ++i) {
    values[i] = are_neighbours ? first + i : rng();
  }
  std::vector<uint64_t> words(n);
  for (uint64_t& word : words) {
    word =
      rng() % 100 < dominant_percent ? values[0] : values[rng() % distinct];
    if (rng() % 1000 < rare_per_mille) {
      word = values[rng() % distinct] + rng() % 5 - 2;
    }
  }
  return words;
}

TEST(OrderingTest, PositionsOfRowsWithFewValuesAreSorted) {
  Rng rng{9};
  constexpr size_t kDistinct[] = {2, 3, 16, 31, 40, 300, 10'000};
  constexpr size_t kPercents[] = {0, 0, 45, 60, 99};
  for (size_t round = 0; round != 600; ++round) {
    SCOPED_TRACE(round);
    const size_t n = 1 + (round % 3 == 0 ? rng() % 40'000 : rng() % 3000);
    const size_t distinct = kDistinct[rng() % std::size(kDistinct)];
    const bool are_neighbours = rng() % 2 == 0;
    const size_t percent = kPercents[rng() % std::size(kPercents)];
    const size_t rare = rng() % 2 == 0 ? 0 : 1 + rng() % 60;
    const size_t parts = 1 + rng() % 2;
    std::vector<uint64_t> columns[2];
    std::vector<const uint64_t*> pointers;
    std::vector<WordRange> ranges;
    for (size_t part = 0; part < parts; ++part) {
      columns[part] = FewValues(rng, n, part == 0 ? distinct : 2,
                                are_neighbours, percent, rare);
      pointers.push_back(columns[part].data());
      ranges.push_back(WordRange::Of(columns[part].data(), n));
    }
    std::vector<uint16_t> order(n);
    std::vector<uint64_t> scratch(2 * n);
    irs::ordering::PositionSorter{pointers, ranges}.Sort(0, n, order.data(),
                                                         scratch.data());
    const auto key_at = [&](uint16_t at) {
      return std::pair{columns[0][at], parts == 1 ? 0 : columns[1][at]};
    };
    ASSERT_TRUE(absl::c_is_sorted(order, [&](uint16_t lhs, uint16_t rhs) {
      return key_at(lhs) < key_at(rhs);
    }));
    absl::c_sort(order);
    for (size_t i = 0; i < n; ++i) {
      ASSERT_EQ(order[i], i);
    }
  }
}

TEST(OrderingTest, PositionsOfSortedRunsWithEqualKeysAreSorted) {
  constexpr size_t kRows = 32768;
  constexpr size_t kDistinct = 12;
  for (const size_t start : {0, 8}) {
    for (const size_t block : {300, 1000}) {
      SCOPED_TRACE(start * 10000 + block);
      std::vector<uint64_t> words(kRows);
      for (size_t i = 0; i < kRows; ++i) {
        words[i] = (start + i / block) % kDistinct;
      }
      const uint64_t* const columns[] = {words.data()};
      const WordRange range = WordRange::Of(words.data(), kRows);
      std::vector<uint32_t> order(kRows);
      std::vector<uint64_t> scratch(2 * kRows);
      irs::ordering::PositionSorter{columns, std::span{&range, 1}}.Sort(
        0, kRows, order.data(), scratch.data());
      ASSERT_TRUE(absl::c_is_sorted(order, [&](uint32_t lhs, uint32_t rhs) {
        return words[lhs] < words[rhs];
      }));
      absl::c_sort(order);
      for (size_t i = 0; i < kRows; ++i) {
        ASSERT_EQ(order[i], i);
      }
    }
  }
}

TEST(OrderingTest, SelectionSplitsAroundTheItemOfARank) {
  Rng rng{4};
  for (size_t round = 0; round != 500; ++round) {
    SCOPED_TRACE(round);
    const size_t n = 1 + RandomSize(rng, round);
    auto words = RandomWords(rng, n);
    Arrange(words, rng);
    const size_t nth = rng() % 4 == 0 ? n - 1 : rng() % n;
    Guarded<uint64_t> work{words};
    irs::ordering::Select(work.Data(), n, n, std::less<>{});
    ASSERT_TRUE(absl::c_equal(work.Items(), words));
    irs::ordering::Select(work.Data(), n, nth, std::less<>{});
    ASSERT_TRUE(work.IsIntact());
    const auto items = work.Items();
    const auto sorted = Sorted(words);
    ASSERT_EQ(items[nth], sorted[nth]);
    ASSERT_LE(*absl::c_max_element(items.first(nth + 1)), items[nth]);
    ASSERT_GE(*absl::c_min_element(items.subspan(nth)), items[nth]);
    ASSERT_EQ(Sorted(std::vector(items.begin(), items.end())), sorted);
  }
}

TEST(OrderingTest, SelectionOfRowsReadsTheWholeKey) {
  Rng rng{5};
  for (size_t round = 0; round != 500; ++round) {
    SCOPED_TRACE(round);
    const size_t n = 1 + rng() % (round % 4 == 0 ? 5000 : 60);
    const KeyTable table{rng, n};
    const auto keys = table.SortedKeys();
    const size_t nth = rng() % n;
    auto items = table.Items();
    irs::ordering::SelectRows(items.data(), n, nth, table.Keys());
    ASSERT_EQ(table.Of(items[nth].row), keys[nth]);
    std::vector<bool> seen(n);
    for (size_t i = 0; i < n; ++i) {
      ASSERT_FALSE(seen[items[i].row]);
      seen[items[i].row] = true;
      ASSERT_EQ(items[i].word, table.Rows().Word(items[i].row, 0));
      const Key key = table.Of(items[i].row);
      ASSERT_TRUE(i < nth ? key <= keys[nth] : key >= keys[nth]);
    }
  }
}

void CheckTopRows(const KeyTable& table, size_t n, size_t k, Rng& rng) {
  auto items = table.Items();
  irs::ordering::TopRows top{k, table.Keys()};
  std::vector<Key> best;
  std::vector<bool> kept(n);
  size_t untold = 0;
  for (size_t at = 0; at < n;) {
    ASSERT_FALSE(top.Add(std::span<WordRow>{}));
    const size_t count =
      std::min<size_t>(n - at, 1 + rng() % (rng() % 2 ? 2048 : 8));
    const auto batch = std::span{items}.subspan(at, count);
    for (size_t row = at; row < at + count; ++row) {
      best.push_back(table.Of(row));
      kept[row] = true;
    }
    if (rng() % 4 == 0) {
      absl::c_reverse(batch);
    }
    absl::c_sort(best);
    best.resize(std::min(best.size(), k));
    const bool tells = top.Add(batch, [&](uint64_t row) { kept[row] = false; });
    ASSERT_EQ(top.Size(), best.size());
    ASSERT_EQ(top.Full(), best.size() == k);
    if (top.Full()) {
      const WordRow worst = top.Worst();
      ASSERT_EQ(table.Of(worst.row), best.back());
      ASSERT_EQ(worst.word, table.Rows().Word(worst.row, 0));
      for (size_t row = at; row < at + count; ++row) {
        untold += kept[row];
      }
      untold = tells ? 0 : untold;
      ASSERT_LT(untold * irs::ordering::tuning::kToldShare, k);
    }
    at += count;
    ASSERT_EQ(static_cast<size_t>(absl::c_count(kept, true)), best.size());
    top.VisitRows([&](uint64_t row) { ASSERT_TRUE(kept[row]); });
    if (rng() % 16 == 0) {
      top.Rewrite([&](std::span<WordRow> rows) {
        ASSERT_EQ(rows.size(), best.size());
        for (const WordRow& row : rows) {
          ASSERT_EQ(row.word, table.Rows().Word(row.row, 0));
        }
        if (rng() % 2 == 0) {
          absl::c_shuffle(rows, rng);
        }
      });
    }
  }
  const auto sorted = top.TakeSorted();
  ASSERT_EQ(sorted.size(), best.size());
  for (size_t i = 0; i < sorted.size(); ++i) {
    ASSERT_EQ(table.Of(sorted[i].row), best[i]);
    ASSERT_EQ(sorted[i].word, table.Rows().Word(sorted[i].row, 0));
  }
}

TEST(OrderingTest, TopRowsKnowTheWorstKeptRowAfterEveryBatch) {
  Rng rng{6};
  for (size_t round = 0; round != 500; ++round) {
    SCOPED_TRACE(round);
    const size_t k = 1 + rng() % (round % 3 == 0 ? 2000 : 40);
    const size_t n = 1 + rng() % (8 * k + 100);
    CheckTopRows(KeyTable{rng, n}, n, k, rng);
  }
}

TEST(OrderingTest, TopRowsFollowRowsThatGetBetter) {
  Rng rng{13};
  for (size_t round = 0; round != 400; ++round) {
    SCOPED_TRACE(round);
    const size_t k = 1 + rng() % (round % 2 == 0 ? 1000 : 10);
    const size_t n = 1 + rng() % 8000;
    const size_t late = round % 4 < 3 ? 0 : 1 + rng() % 100;
    std::vector<Key> keys;
    for (size_t row = 0; row < n; ++row) {
      const uint64_t place = n - row + (late != 0 ? rng() % late : 0);
      keys.push_back({place / (1 + round % 3), place, rng() % 5});
    }
    CheckTopRows(KeyTable{keys}, n, k, rng);
  }
}

TEST(OrderingTest, TopRowsSkipTheWordsThatAllKeptRowsShare) {
  Rng rng{12};
  for (size_t round = 0; round != 200; ++round) {
    SCOPED_TRACE(round);
    const size_t n = 3000;
    std::vector<Key> keys;
    for (size_t row = 0; row < n; ++row) {
      const uint64_t shared =
        100 - 10 * (row * 6 / n) + rng() % 2 * (round % 2);
      keys.push_back({
        rng() % 50 == 0 ? rng() >> 40 << 40 : shared << 40,
        rng() % 3 == 0 ? rng() : 7,
        rng() % 5,
      });
    }
    CheckTopRows(KeyTable{keys}, n, 1 + rng() % 60, rng);
  }
}

TEST(OrderingTest, TopValuesKeepTheirSlotsUntilSomethingBetterComes) {
  Rng rng{10};
  for (size_t round = 0; round != 300; ++round) {
    SCOPED_TRACE(round);
    const size_t k = 1 + rng() % (round % 10 == 0 ? 500 : 20);
    const auto words = RandomWords(rng, rng() % 3000);
    irs::ordering::TopValues<uint64_t> top{k};
    std::vector<uint64_t> slots;
    std::vector<uint64_t> best;
    for (const uint64_t word : words) {
      const bool enters = best.size() < k || word > best.back();
      ASSERT_EQ(top.Admits(word), enters);
      if (enters) {
        const size_t slot = top.NextSlot();
        ASSERT_LE(slot, slots.size());
        if (slot == slots.size()) {
          slots.push_back(word);
        } else {
          ASSERT_EQ(slots[slot], best.back());
          slots[slot] = word;
        }
        best.push_back(word);
        absl::c_sort(best, std::greater<>{});
        best.resize(std::min(best.size(), k));
      }
      ASSERT_EQ(top.Push(word), enters);
      ASSERT_EQ(top.Size(), best.size());
      ASSERT_EQ(top.Full(), best.size() == k);
      if (top.Full()) {
        ASSERT_EQ(top.Worst(), best.back());
      }
    }
    std::vector<uint64_t> kept;
    top.VisitValues([&](uint64_t word) { kept.push_back(word); });
    ASSERT_EQ(Sorted(kept), Sorted(best));
    ASSERT_EQ(Sorted(slots), Sorted(best));
  }
}

using Run = std::vector<std::array<uint64_t, 2>>;

std::vector<Run> RandomRuns(Rng& rng, size_t round) {
  const size_t count = 1 + rng() % (round % 40 == 0 ? 500 : 24);
  const size_t longest = 1 + rng() % (round % 10 == 0 ? 10'000 : 600);
  const uint64_t mask = RandomMask(rng);
  const uint64_t low_mask = rng() % 2 ? 0 : RandomMask(rng);
  const uint64_t shift = rng() % 2 ? 0 : mask >> rng() % 6;
  const size_t turn = rng() % count;
  const size_t together = rng() % 3 ? 1 : 1 + rng() % 200;
  std::vector<Run> runs(count);
  for (size_t run = 0; run < count; ++run) {
    runs[run].resize(rng() % longest);
    uint64_t word = 0;
    for (size_t row = 0; row < runs[run].size(); ++row) {
      if (row % together == 0) {
        word = (rng() & mask) + shift * ((run + turn) % count);
      }
      runs[run][row] = {word, rng() & low_mask};
    }
    absl::c_sort(runs[run]);
  }
  return runs;
}

class RunRows : public irs::ordering::SteppedRows {
 public:
  explicit RunRows(const std::vector<Run>& runs) : _runs{&runs} {}

  static uint64_t Place(size_t run, size_t row) { return run << 32 | row; }
  static size_t RunOf(uint64_t place) { return place >> 32; }
  static size_t RowOf(uint64_t place) { return place & 0xFFFFFFFF; }

  uint64_t Word(uint64_t place, size_t depth) const {
    return (*_runs)[RunOf(place)][RowOf(place)][depth];
  }
  bool LastForAll(size_t depth) const { return depth == 1; }
  bool Last(const WordRow&, size_t depth) const { return depth == 1; }
  bool Less(const WordRow& lhs, const WordRow& rhs, size_t depth) const {
    return depth == 0 && Word(lhs.row, 1) < Word(rhs.row, 1);
  }

 private:
  const std::vector<Run>* _runs;
};

class PagedRuns {
 public:
  using Item = WordRow;
  using Keys = CachedWord<RunRows>;

  PagedRuns(const std::vector<Run>& runs, size_t page)
    : _runs{&runs}, _page{page}, _known(runs.size()), _kept(runs.size()) {
    for (size_t run = 0; page == 0 && run < runs.size(); ++run) {
      _known[run] = runs[run].size();
    }
  }

  Keys SortKeys() const { return Keys{RunRows{*_runs}}; }
  size_t Depth() const { return 0; }
  size_t Inputs() const { return _runs->size(); }
  size_t Size(size_t run) const { return (*_runs)[run].size(); }
  size_t Known(size_t run) const { return _known[run]; }
  bool Ended(size_t run) const { return _known[run] == Size(run); }
  Item Least(size_t run) const { return At(run, 0); }
  Item At(size_t run, size_t row) const {
    const uint64_t place = RunRows::Place(run, row);
    return {RunRows{*_runs}.Word(place, 0), place};
  }
  size_t Kept(size_t run) const { return _kept[run]; }
  size_t Load(size_t run, size_t kept, size_t begin, size_t count, Item* to) {
    EXPECT_LE(kept, begin);
    _kept[run] = std::max(_kept[run], kept);
    if (begin == _known[run]) {
      _known[run] = std::min(Size(run), _known[run] + _page);
    }
    const size_t size = std::min(count, _known[run] - begin);
    for (size_t i = 0; i < size; ++i) {
      to[i] = At(run, begin + i);
    }
    return size;
  }
  bool Continues(const Item& before, const Item& after) const {
    return after.row == before.row + 1;
  }

 private:
  const std::vector<Run>* _runs;
  size_t _page;
  std::vector<size_t> _known;
  std::vector<size_t> _kept;
};

struct RunSlice {
  size_t run;
  size_t begin;
  size_t end;
};

class SlicedRuns {
 public:
  using Item = WordRow;
  using Keys = PagedRuns::Keys;

  SlicedRuns(PagedRuns& runs, std::vector<RunSlice> slices)
    : _runs{runs}, _slices{std::move(slices)} {}

  Keys SortKeys() const { return _runs.SortKeys(); }
  size_t Depth() const { return 0; }
  size_t Inputs() const { return _slices.size(); }
  size_t Known(size_t input) const {
    return _slices[input].end - _slices[input].begin;
  }
  Item At(size_t input, size_t row) const {
    const RunSlice& slice = _slices[input];
    return _runs.At(slice.run, slice.begin + row);
  }
  size_t Load(size_t input, size_t kept, size_t begin, size_t count, Item* to) {
    const RunSlice& slice = _slices[input];
    return _runs.Load(slice.run, slice.begin + kept, slice.begin + begin,
                      std::min(count, Known(input) - begin), to);
  }
  bool Continues(const Item& before, const Item& after) const {
    return _runs.Continues(before, after);
  }

 private:
  PagedRuns& _runs;
  std::vector<RunSlice> _slices;
};

class MergedOrder {
 public:
  explicit MergedOrder(const std::vector<Run>& runs)
    : _runs{&runs}, _next(runs.size()) {}

  void Take(size_t run, size_t row) {
    ASSERT_EQ(row, _next[run]++);
    const auto& key = (*_runs)[run][row];
    if (_before) {
      ASSERT_TRUE(*_before < key || (*_before == key && _run_before <= run));
    }
    _before = &key;
    _run_before = run;
  }

  template<typename Source>
  void TakeAll(Source& source, std::span<const RunSlice> slices) {
    const auto place = [&](size_t input, size_t row) {
      return slices.empty()
               ? std::pair{input, row}
               : std::pair{slices[input].run, slices[input].begin + row};
    };
    const auto take = [&](size_t run, size_t row) {
      if constexpr (requires { source.Kept(run); }) {
        ASSERT_GE(row, source.Kept(run));
      }
      Take(run, row);
    };
    irs::ordering::SortedMerge<Source> merge{source};
    merge.Run(
      [&](size_t input, size_t begin, size_t count) {
        for (size_t row = begin; row < begin + count; ++row) {
          const auto [run, at] = place(input, row);
          ASSERT_NO_FATAL_FAILURE(take(run, at));
        }
      },
      [&](std::span<const WordRow> rows) {
        for (const WordRow& row : rows) {
          ASSERT_NO_FATAL_FAILURE(
            take(RunRows::RunOf(row.row), RunRows::RowOf(row.row)));
        }
      });
  }

  void ExpectEverything() const {
    for (size_t run = 0; run < _runs->size(); ++run) {
      ASSERT_EQ(_next[run], (*_runs)[run].size());
    }
  }

 private:
  const std::vector<Run>* _runs;
  std::vector<size_t> _next;
  const std::array<uint64_t, 2>* _before = nullptr;
  size_t _run_before = 0;
};

TEST(OrderingTest, AMergeKeepsEqualRowsInTheOrderOfItsInputs) {
  Rng rng{7};
  for (size_t round = 0; round != 300; ++round) {
    SCOPED_TRACE(round);
    const auto runs = RandomRuns(rng, round);
    PagedRuns source{runs, rng() % 2 ? 0 : 1 + rng() % 300};
    MergedOrder order{runs};
    ASSERT_NO_FATAL_FAILURE(order.TakeAll(source, {}));
    ASSERT_NO_FATAL_FAILURE(order.ExpectEverything());
  }
}

class TextValues {
 public:
  struct Source {
    const std::optional<std::string>* texts = nullptr;
    const duckdb::string_t* strings = nullptr;
    const uint64_t* words = nullptr;
  };

  template<typename Use>
  void With(const Source& source, Use&& use) const {
    use([words = source.words](uint64_t row) { return words[row]; });
  }

  const duckdb::string_t* Text(const Source& source, uint64_t row) const {
    return source.texts[row] ? source.strings + row : nullptr;
  }
};

class TextTable {
 public:
  using Plan = irs::ordering::KeyPlan<TextValues>;

  TextTable(Rng& rng, size_t n)
    : _is_descending{rng() % 2 == 0},
      _nulls_first{rng() % 2 == 0},
      _has_words{rng() % 2 == 0} {
    const std::string start = RandomText(rng, rng() % 3 == 0 ? 0 : rng() % 20);
    const size_t longest = 1 + rng() % 30;
    const size_t nulls = rng() % 3 == 0 ? 1 + rng() % 10 : 0;
    const size_t repeated = rng() % 2 == 0 ? 0 : rng() % 20;
    const uint64_t word_mask = RandomMask(rng);
    for (size_t row = 0; row < n; ++row) {
      if (rng() % 100 < nulls) {
        _texts.emplace_back();
      } else if (repeated != 0 && row > repeated && rng() % 4 == 0) {
        _texts.push_back(_texts[row - repeated]);
      } else {
        _texts.emplace_back(start + RandomText(rng, rng() % (longest + 1)));
      }
      _words.push_back(rng() & word_mask);
    }
    Refer();
  }

  explicit TextTable(std::vector<std::optional<std::string>> texts)
    : _is_descending{false},
      _nulls_first{false},
      _has_words{false},
      _texts{std::move(texts)},
      _words(_texts.size()) {
    Refer();
  }

  size_t Size() const { return _texts.size(); }

  void SortPieces(size_t rows) {
    std::vector<size_t> order(Size());
    absl::c_iota(order, size_t{0});
    for (size_t begin = 0; begin < order.size(); begin += rows) {
      std::sort(order.begin() + static_cast<ptrdiff_t>(begin),
                order.begin() +
                  static_cast<ptrdiff_t>(std::min(begin + rows, order.size())),
                [&](size_t lhs, size_t rhs) { return Less(lhs, rhs); });
    }
    const auto texts = _texts;
    const auto words = _words;
    for (size_t row = 0; row < order.size(); ++row) {
      _texts[row] = texts[order[row]];
      _words[row] = words[order[row]];
    }
    Refer();
  }

  Plan MakePlan(size_t shared) const {
    std::vector<irs::ordering::KeyPart<TextValues::Source>> parts;
    parts.push_back({
      .source = {.texts = _texts.data(), .strings = _strings.data()},
      .flip = _is_descending ? ~uint64_t{0} : 0,
      .shared = shared,
      .is_text = true,
      .nulls_first = _nulls_first,
    });
    if (_has_words) {
      parts.push_back({.source = {.words = _words.data()},
                       .range = WordRange::Of(_words.data(), _words.size())});
    }
    return Plan{TextValues{}, parts};
  }

  size_t Shared() const {
    const std::string* first = nullptr;
    size_t shared = 0;
    for (const auto& text : _texts) {
      if (text && !first) {
        first = &*text;
        shared = text->size();
      } else if (text) {
        shared = irs::ordering::SharedBytes(*first, *text, 0,
                                            std::min(shared, text->size()));
      }
    }
    return shared;
  }

  bool Less(size_t lhs, size_t rhs) const {
    const auto& left = _texts[lhs];
    const auto& right = _texts[rhs];
    if (!left || !right) {
      if (left.has_value() != right.has_value()) {
        return left.has_value() != _nulls_first;
      }
    } else if (const int order = left->compare(*right); order != 0) {
      return (order < 0) != _is_descending;
    }
    return _has_words && _words[lhs] < _words[rhs];
  }

 private:
  static std::string RandomText(Rng& rng, size_t size) {
    static constexpr std::string_view kLetters{"01234567\0\x01\xFF", 11};
    const size_t letters = 1 + rng() % kLetters.size();
    std::string text;
    for (; size != 0; --size) {
      text.push_back(kLetters[rng() % letters]);
    }
    return text;
  }

  void Refer() {
    _strings.clear();
    for (const auto& text : _texts) {
      const std::string_view bytes = text ? *text : std::string_view{};
      _strings.emplace_back(bytes.data(), static_cast<uint32_t>(bytes.size()));
    }
  }

  bool _is_descending;
  bool _nulls_first;
  bool _has_words;
  std::vector<std::optional<std::string>> _texts;
  std::vector<duckdb::string_t> _strings;
  std::vector<uint64_t> _words;
};

class TextPieces {
 public:
  using Item = WordRow;
  using Keys = TextTable::Plan::Keys;

  TextPieces(const TextTable& table, const TextTable::Plan& plan, size_t rows)
    : _size{table.Size()}, _plan{plan}, _rows{rows} {}

  Keys SortKeys() const { return _plan.SortKeys(); }
  size_t Depth() const { return 0; }
  size_t Inputs() const { return (_size + _rows - 1) / _rows; }
  size_t Known(size_t input) const {
    return std::min(_rows, _size - input * _rows);
  }
  Item At(size_t input, size_t row) const {
    Item item;
    Load(input, 0, row, 1, &item);
    return item;
  }
  size_t Load(size_t input, size_t, size_t begin, size_t count,
              Item* to) const {
    const size_t size = std::min(count, Known(input) - begin);
    for (size_t i = 0; i < size; ++i) {
      to[i].row = input * _rows + begin + i;
    }
    SortKeys().Load(to, size, 0);
    return size;
  }
  bool Continues(const Item& before, const Item& after) const {
    return after.row == before.row + 1;
  }

 private:
  size_t _size;
  const TextTable::Plan& _plan;
  size_t _rows;
};

TEST(OrderingTest, SharedBytesEndAtTheFirstDifference) {
  Rng rng{14};
  for (size_t round = 0; round != 20'000; ++round) {
    SCOPED_TRACE(round);
    std::string left(rng() % 40, 'a');
    std::string right(rng() % 40, 'a');
    const size_t size = std::min(left.size(), right.size());
    for (std::string* text : {&left, &right}) {
      if (!text->empty() && rng() % 4 != 0) {
        (*text)[rng() % text->size()] = static_cast<char>('b' + rng() % 2);
      }
    }
    size_t shared = 0;
    while (shared < size && left[shared] == right[shared]) {
      ++shared;
    }
    const size_t known = rng() % (shared + 1);
    const size_t wanted = known + rng() % (size - known + 1);
    ASSERT_EQ(irs::ordering::SharedBytes(left, right, known, wanted),
              std::min(shared, wanted));
  }
}

std::string RandomBytes(Rng& rng, size_t longest) {
  constexpr std::string_view kBytes{"\0ab\x7F\xFF", 5};
  std::string text(rng() % 3 == 0 ? longest : rng() % (longest + 1), 'a');
  for (size_t i = rng() % (text.size() + 1); i < text.size(); ++i) {
    text[i] = kBytes[rng() % kBytes.size()];
  }
  return text;
}

TEST(OrderingTest, TheHeadOfAKeyIsItsNextEightBytes) {
  Rng rng{22};
  for (size_t round = 0; round != 20'000; ++round) {
    SCOPED_TRACE(round);
    const std::string text = RandomBytes(rng, 20);
    const std::vector<irs::byte_type> bytes{text.begin(), text.end()};
    const size_t skip = rng() % 24;
    uint64_t head = 0;
    for (size_t i = 0; i < sizeof(head); ++i) {
      head = head << 8 | (skip + i < bytes.size() ? bytes[skip + i] : 0);
    }
    ASSERT_EQ(irs::HeadAt({bytes.data(), bytes.size()}, skip), head);
  }
}

template<size_t Words>
void CheckPackedTexts(Rng& rng) {
  SCOPED_TRACE(Words);
  constexpr size_t kLongest = Words * sizeof(uint64_t) - 1;
  static_assert(irs::ordering::WordsOfTexts(kLongest) == Words);
  static_assert(irs::ordering::WordsOfTexts(kLongest + 1) == Words + 1);
  for (size_t round = 0; round != 20'000; ++round) {
    const std::string left = RandomBytes(rng, kLongest);
    const std::string right = RandomBytes(rng, kLongest);
    const auto pack = [](const std::string& text) {
      return irs::ordering::PackText<Words>(duckdb::string_t{text});
    };
    const auto packed = pack(left);
    ASSERT_EQ(packed <=> pack(right), left <=> right);
    std::string bytes(sizeof(packed), 'x');
    for (size_t i = 0; i < Words; ++i) {
      absl::big_endian::Store64(bytes.data() + i * sizeof(uint64_t), packed[i]);
    }
    std::string wanted = left;
    wanted.resize(sizeof(packed) - 1);
    ASSERT_EQ(bytes, wanted + static_cast<char>(left.size()));
  }
}

TEST(OrderingTest, PackedTextsKeepTheirOrderAndTheirBytes) {
  Rng rng{23};
  CheckPackedTexts<1>(rng);
  CheckPackedTexts<2>(rng);
  CheckPackedTexts<3>(rng);
  CheckPackedTexts<4>(rng);
}

void CheckTextSort(const TextTable& table, size_t shared) {
  const size_t n = table.Size();
  const auto plan = table.MakePlan(shared);
  std::vector<WordRow> items(2 * n);
  for (size_t row = 0; row < n; ++row) {
    items[row].row = row;
  }
  plan.SortKeys().Load(items.data(), n, 0);
  const WordRow* const sorted = irs::ordering::RadixSort(
    items.data(), items.data() + n, n, plan.SortKeys());
  std::vector<size_t> order;
  for (size_t i = 0; i < n; ++i) {
    order.push_back(sorted[i].row);
  }
  ASSERT_TRUE(absl::c_is_sorted(
    order, [&](size_t lhs, size_t rhs) { return table.Less(lhs, rhs); }));
  absl::c_sort(order);
  for (size_t i = 0; i < n; ++i) {
    ASSERT_EQ(order[i], i);
  }
}

TEST(OrderingTest, TextsAreSortedFromTheFirstByteThatDiffers) {
  Rng rng{15};
  for (size_t round = 0; round != 800; ++round) {
    SCOPED_TRACE(round);
    const size_t n = 1 + (round % 200 == 0 ? 450'000 : RandomSize(rng, round));
    const TextTable table{rng, n};
    ASSERT_NO_FATAL_FAILURE(CheckTextSort(table, rng() % (table.Shared() + 1)));
  }
}

TEST(OrderingTest, ManyTextsWithTheSameStartAreSorted) {
  Rng rng{24};
  constexpr size_t kRows = irs::ordering::tuning::kTwoPassItems + 60'000;
  const auto letters = [&](size_t size) {
    std::string text;
    for (; size != 0; --size) {
      text.push_back(static_cast<char>('b' + rng() % 20));
    }
    return text;
  };
  std::vector<std::optional<std::string>> mostly_one;
  std::vector<std::optional<std::string>> few_starts;
  for (size_t row = 0; row < kRows; ++row) {
    mostly_one.emplace_back(
      row % 16 == 0 ? letters(12) : "the same text of more than two words");
    few_starts.emplace_back("azzzzzzz" + letters(11));
    few_starts.back()->front() = static_cast<char>('a' + rng() % 3);
  }
  few_starts[kRows / 2] = "ezzzzzzz and more";
  ASSERT_NO_FATAL_FAILURE(CheckTextSort(TextTable{std::move(mostly_one)}, 0));
  ASSERT_NO_FATAL_FAILURE(CheckTextSort(TextTable{std::move(few_starts)}, 0));
}

TEST(OrderingTest, SelectionOfTextsThatAgreeEverLongerEnds) {
  std::vector<std::optional<std::string>> texts;
  for (size_t row = 0; row < 60; ++row) {
    texts.emplace_back(std::string(7 * row, 'a') + 'b');
  }
  const TextTable table{std::move(texts)};
  const auto plan = table.MakePlan(0);
  for (const size_t nth : {0, 5, 40, 59}) {
    SCOPED_TRACE(nth);
    std::vector<WordRow> items(table.Size());
    for (size_t row = 0; row < items.size(); ++row) {
      items[row].row = row;
    }
    plan.SortKeys().Load(items.data(), items.size(), 0);
    irs::ordering::SelectRows(items.data(), items.size(), nth, plan.SortKeys());
    ASSERT_EQ(items[nth].row, items.size() - 1 - nth);
    for (size_t i = 0; i < items.size(); ++i) {
      ASSERT_EQ(i < nth, table.Less(items[i].row, items[nth].row));
    }
  }
}

TEST(OrderingTest, AMergeOfTextsKeepsEqualRowsInTheOrderOfItsInputs) {
  Rng rng{16};
  for (size_t round = 0; round != 300; ++round) {
    SCOPED_TRACE(round);
    const size_t n = 1 + (round % 30 == 0 ? 60'000 : rng() % 5000);
    const size_t rows = 1 + rng() % (round % 2 == 0 ? 200 : 4000);
    TextTable table{rng, n};
    table.SortPieces(rows);
    const auto plan = table.MakePlan(rng() % (table.Shared() + 1));
    TextPieces pieces{table, plan, rows};
    std::vector<size_t> order;
    irs::ordering::SortedMerge<TextPieces> merge{pieces};
    merge.Run(
      [&](size_t input, size_t begin, size_t count) {
        for (size_t row = begin; row < begin + count; ++row) {
          order.push_back(input * rows + row);
        }
      },
      [&](std::span<const WordRow> items) {
        for (const WordRow& item : items) {
          order.push_back(item.row);
        }
      });
    ASSERT_EQ(order.size(), n);
    for (size_t i = 1; i < n; ++i) {
      ASSERT_FALSE(table.Less(order[i], order[i - 1]));
      ASSERT_TRUE(table.Less(order[i - 1], order[i]) ||
                  order[i - 1] < order[i]);
    }
  }
}

std::vector<Run> RunsOfFewKeys(Rng& rng, size_t inputs, size_t rows,
                               size_t distinct) {
  std::vector<Run> runs(inputs);
  for (Run& run : runs) {
    for (size_t row = 0; row < rows; ++row) {
      run.push_back({rng() % distinct, rng() % 3});
    }
    absl::c_sort(run);
  }
  return runs;
}

TEST(OrderingTest, EqualRowsAreSharedOutBetweenTheRoundsOfAMerge) {
  Rng rng{17};
  constexpr size_t kRound = irs::ordering::tuning::kRoundRows;
  for (const size_t inputs : {20, 100, 3000, 9000}) {
    for (const size_t distinct : {1, 2, 5}) {
      SCOPED_TRACE(inputs);
      SCOPED_TRACE(distinct);
      const auto runs =
        RunsOfFewKeys(rng, inputs, 10 * kRound / inputs, distinct);
      MergedOrder order{runs};
      PagedRuns source{runs, 0};
      ASSERT_NO_FATAL_FAILURE(order.TakeAll(source, {}));
      ASSERT_NO_FATAL_FAILURE(order.ExpectEverything());

      irs::ordering::SortedMerge<PagedRuns> merge{source};
      size_t most = 0;
      merge.Run([](size_t, size_t, size_t) {},
                [&](std::span<const WordRow> items) {
                  most = std::max(most, items.size());
                });
      EXPECT_LE(most, 3 * irs::ordering::RoundRows(inputs));
    }
  }
}

using Border = irs::ordering::Border<WordRow>;
using Sample = irs::ordering::Sample<WordRow>;

std::vector<Border> BordersOf(const PagedRuns& runs, size_t parts,
                              size_t step) {
  std::vector<Sample> samples;
  for (size_t run = 0; run < runs.Inputs(); ++run) {
    for (size_t row = run % step; row < runs.Size(run); row += step) {
      samples.push_back({{runs.At(run, row), run, row}, step});
    }
  }
  return irs::ordering::ChooseBorders<WordRow>(samples, parts,
                                               runs.SortKeys().LessFrom(0));
}

class BorderedRuns : public PagedRuns {
 public:
  BorderedRuns(const std::vector<Run>& runs, std::vector<Border> borders)
    : PagedRuns{runs, 0}, _borders{std::move(borders)} {}

  std::vector<Border> Borders() const { return _borders; }

 private:
  std::vector<Border> _borders;
};

TEST(OrderingTest, RoundsWithoutRowsAreSkipped) {
  Rng rng{29};
  for (size_t round = 0; round != 50; ++round) {
    SCOPED_TRACE(round);
    const auto runs = RandomRuns(rng, 1);
    std::vector<Border> borders;
    for (const Border& border :
         BordersOf(PagedRuns{runs, 0}, 1 + rng() % 9, 1 + rng() % 50)) {
      borders.insert(borders.end(), 1 + rng() % 3, border);
    }
    BorderedRuns source{runs, std::move(borders)};
    MergedOrder order{runs};
    ASSERT_NO_FATAL_FAILURE(order.TakeAll(source, {}));
    ASSERT_NO_FATAL_FAILURE(order.ExpectEverything());
  }
}

TEST(OrderingTest, BordersCutSamplesIntoEvenParts) {
  Rng rng{11};
  for (size_t round = 0; round != 300; ++round) {
    SCOPED_TRACE(round);
    const size_t parts = 1 + rng() % 20;
    const size_t most = rng() % 2 ? 1 : 100;
    const auto words = RandomWords(rng, 1 + rng() % 500);
    std::vector<Sample> samples;
    size_t total = 0;
    size_t heaviest = 0;
    for (size_t row = 0; row < words.size(); ++row) {
      const size_t rows = 1 + rng() % most;
      samples.push_back({{{words[row], row}, rng() % 4, row}, rows});
      total += rows;
      heaviest = std::max(heaviest, rows);
    }
    const auto less = [](const WordRow& lhs, const WordRow& rhs) {
      return lhs.word < rhs.word;
    };
    const auto before = irs::ordering::BorderOrder(less);
    const auto borders =
      irs::ordering::ChooseBorders<WordRow>(samples, parts, less);
    ASSERT_LT(borders.size(), parts);
    ASSERT_TRUE(absl::c_is_sorted(borders, before));
    std::vector<size_t> rows(borders.size() + 1);
    for (const Sample& sample : samples) {
      rows[absl::c_upper_bound(borders, sample.border, before) -
           borders.begin()] += sample.rows;
    }
    ASSERT_LE(std::ranges::max(rows), total / parts + heaviest + 1);
  }
}

TEST(OrderingTest, PartsOfAMergeFollowEachOther) {
  Rng rng{8};
  for (size_t round = 0; round != 200; ++round) {
    SCOPED_TRACE(round);
    const auto runs = RandomRuns(rng, round);
    PagedRuns source{runs, 0};
    const auto borders = BordersOf(source, 1 + rng() % 9, 1 + rng() % 50);
    const auto before =
      irs::ordering::BorderOrder(source.SortKeys().LessFrom(0));
    MergedOrder order{runs};
    std::vector<size_t> begins(runs.size());
    for (size_t part = 0; part <= borders.size(); ++part) {
      std::vector<RunSlice> slices;
      for (size_t run = 0; run < runs.size(); ++run) {
        const size_t end =
          part == borders.size()
            ? runs[run].size()
            : irs::PartitionIndex(0, runs[run].size(), [&](size_t row) {
                return before({source.At(run, row), run, row}, borders[part]);
              });
        ASSERT_LE(begins[run], end);
        slices.push_back({run, std::exchange(begins[run], end), end});
      }
      SlicedRuns sliced{source, slices};
      ASSERT_NO_FATAL_FAILURE(order.TakeAll(sliced, slices));
    }
    ASSERT_NO_FATAL_FAILURE(order.ExpectEverything());
  }
}

}  // namespace
