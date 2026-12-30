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
#include <iterator>
#include <optional>
#include <random>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/border.hpp"
#include "iresearch/utils/sort/key_plan.hpp"
#include "iresearch/utils/sort/key_sorter.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"
#include "iresearch/utils/sort/rearrange.hpp"
#include "iresearch/utils/sort/select.hpp"
#include "iresearch/utils/sort/sorted_merge.hpp"
#include "iresearch/utils/sort/text_words.hpp"
#include "iresearch/utils/sort/top_k.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/utils/string/string.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::ordering::CachedWord;
using irs::ordering::InlineWords;
using irs::ordering::KeyBits;
using irs::ordering::WordRange;
using irs::ordering::WordRow;

using Rng = std::mt19937_64;

constexpr size_t kSplitRows = (size_t{1} << 19) + 60'000;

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
    irs::ordering::UnstableSort(std::span{data, n}, less);
  });
  for (const size_t spare_size : {items.size(), items.size() / 3, size_t{0}}) {
    SCOPED_TRACE(spare_size);
    CheckSort(items, less, [&](T* data, size_t n) {
      Guarded<T> spare{{items.begin(), items.begin() + spare_size}};
      const T* const sorted =
        irs::ordering::RadixSort(data, spare.Items(), n, keys);
      ASSERT_TRUE(spare.IsIntact());
      if (sorted != data) {
        std::copy_n(sorted, n, data);
      }
    });
  }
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
    ASSERT_NO_FATAL_FAILURE(CheckSorts(
      words, irs::ordering::OneWord{std::identity{}}, std::less<>{}));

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
        words, irs::ordering::OneWord{std::identity{}}, std::less<>{}));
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
      words, irs::ordering::OneWord{std::identity{}}, std::less<>{}));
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
  for (const size_t repeated : {1, 256}) {
    SCOPED_TRACE(repeated);
    std::vector<KeyAndPlace> rows(kSplitRows);
    for (size_t row = 0; row < kSplitRows; ++row) {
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
  for (const size_t rows :
       {kSplitRows, irs::ordering::kMostSpareItems + kSplitRows}) {
    for (const uint64_t varying :
         {~uint64_t{0}, uint64_t{0b101}, uint64_t{0x3F} << 40}) {
      SCOPED_TRACE(absl::StrCat(rows, " rows, bits ", varying));
      std::vector<uint64_t> words(rows);
      absl::c_generate(words, [&] { return rng() & varying; });
      ASSERT_NO_FATAL_FAILURE(CheckSorts(
        words, irs::ordering::OneWord{std::identity{}}, std::less<>{}));
    }
  }
}

TEST(OrderingTest, WordsWithAnyNumberOfVaryingBitsAreSorted) {
  Rng rng{36};
  for (const size_t rows : {300, 700, 1500, 3000, 20000, 600000}) {
    for (uint32_t bits = 1; bits <= 64; bits += rows < 20000 ? 1 : 9) {
      SCOPED_TRACE(absl::StrCat(rows, " rows, ", bits, " bits"));
      std::vector<uint64_t> words(rows);
      absl::c_generate(words, [&] { return rng() >> (64 - bits); });
      ASSERT_NO_FATAL_FAILURE(CheckSorts(
        words, irs::ordering::OneWord{std::identity{}}, std::less<>{}));
    }
  }
}

struct ByKeyInOrder : irs::ordering::OneWordKeys {
  static constexpr bool kOrdersTiedWords = true;

  uint64_t Word(const KeyAndPlace& row, size_t) const { return row.key; }
  bool Tied(const KeyAndPlace& lhs, const KeyAndPlace& rhs) const {
    return lhs.key == rhs.key;
  }
  auto LessFrom(size_t) const {
    return [](const KeyAndPlace& lhs, const KeyAndPlace& rhs) {
      return std::tie(lhs.key, lhs.place) < std::tie(rhs.key, rhs.place);
    };
  }
};

TEST(OrderingTest, ItemsWithTheSameWordStayInOrderWithRoomForAll) {
  Rng rng{37};
  irs::ordering::SortBuffer<KeyAndPlace, irs::ordering::kSpareForAll> buffer;
  for (const size_t rows : {200, 3000, 100000, 600000, 1500000}) {
    for (const size_t keys : {rows / 100, rows / 3, rows}) {
      for (const bool falls : {false, true}) {
        SCOPED_TRACE(absl::StrCat(rows, " rows, ", keys, " keys ", falls));
        KeyAndPlace* const items = buffer.Start(rows);
        for (size_t i = 0; i != rows; ++i) {
          items[i] = {falls ? (rows - i) * keys / rows : rng() % keys, i};
        }
        const auto sorted = buffer.Sort(rows, ByKeyInOrder{});
        ASSERT_TRUE(absl::c_is_sorted(sorted, ByKeyInOrder{}.LessFrom(0)));
      }
    }
  }
}

TEST(OrderingTest, FewLongStretchesOfManyItemsArePutTogether) {
  constexpr size_t kRows = irs::ordering::kMostSpareItems + 200'000;
  Rng rng{38};
  std::vector<KeyAndPlace> rows(kRows);
  for (const size_t stretches : {2, 3, 7, 12, 40}) {
    for (const uint64_t values : {uint64_t{1000}, ~uint64_t{0}}) {
      for (const bool has_late_rows : {false, true}) {
        SCOPED_TRACE(
          absl::StrCat(stretches, " of ", values, " values, ", has_late_rows));
        for (size_t row = 0; row < kRows; ++row) {
          rows[row] = {rng() % values, row};
        }
        for (size_t i = 0; i < stretches; ++i) {
          const size_t begin = has_late_rows
                                 ? (i == 0 ? 0 : kRows - (stretches - i) * 500)
                                 : i * kRows / stretches;
          const size_t end = has_late_rows ? kRows - (stretches - i - 1) * 500
                                           : (i + 1) * kRows / stretches;
          const auto part = std::span{rows}.subspan(begin, end - begin);
          absl::c_sort(part);
          if (i % 3 == 1) {
            absl::c_reverse(part);
          }
        }
        ASSERT_NO_FATAL_FAILURE(
          CheckSorts(rows, irs::ordering::OneWord{[](const KeyAndPlace& row) {
                       return row.key;
                     }},
                     [](const KeyAndPlace& lhs, const KeyAndPlace& rhs) {
                       return lhs.key < rhs.key;
                     }));
      }
    }
  }
}

struct CountingKeys : irs::ordering::OneWordKeys {
  explicit CountingKeys(size_t& count) : compared{&count} {}

  uint64_t Word(uint64_t item, size_t) const { return item; }

  auto LessFrom(size_t) const {
    return [compared = compared](uint64_t lhs, uint64_t rhs) {
      ++*compared;
      return lhs < rhs;
    };
  }

  size_t* compared;
};

TEST(OrderingTest, FallingItemsAreTurnedAroundInOnePass) {
  constexpr size_t kRows = 100'000;
  for (const size_t rows_per_value : {1, 2, 3, 60}) {
    SCOPED_TRACE(rows_per_value);
    std::vector<uint64_t> words(kRows);
    for (size_t row = 0; row < kRows; ++row) {
      words[row] = (kRows - row) / rows_per_value;
    }
    size_t compared = 0;
    std::vector<uint64_t> spare(kRows);
    const uint64_t* const sorted = irs::ordering::RadixSort(
      words.data(), std::span{spare}, kRows, CountingKeys{compared});
    EXPECT_EQ(words.data(), sorted);
    EXPECT_TRUE(absl::c_is_sorted(words));
    EXPECT_GE(2 * kRows, compared);
  }
}

TEST(OrderingTest, ManySeriesAreMergedOnlyWhereTheyHardlyInterleave) {
  constexpr size_t kItems = 10'000;
  constexpr size_t kSeries = 10;
  constexpr size_t kLength = kItems / kSeries;
  std::vector<uint64_t> items(kItems);
  std::vector<uint64_t> spare(kItems);
  const auto joined = [&](size_t distance) {
    for (size_t i = 0; i < kItems; ++i) {
      const size_t series = (3 * (i / kLength)) % kSeries;
      items[i] = series * distance + i % kLength;
    }
    return irs::ordering::JoinOrderedPieces(
      items.data(), std::span{spare}, kItems,
      irs::ordering::OneWord{std::identity{}});
  };
  EXPECT_EQ(nullptr, joined(1));
  for (const size_t distance : {kLength - 10, kLength, 2 * kLength}) {
    const uint64_t* const sorted = joined(distance);
    ASSERT_NE(nullptr, sorted);
    EXPECT_TRUE(std::is_sorted(sorted, sorted + kItems));
  }
}

TEST(OrderingTest, TwoSeriesAreMergedInLittleRoom) {
  constexpr size_t kMostItems = 100'000;
  Rng rng{47};
  const auto less = [](const KeyAndPlace& lhs, const KeyAndPlace& rhs) {
    return lhs.key < rhs.key;
  };
  std::vector<KeyAndPlace> spare(kMostItems);
  for (size_t round = 0; round != 400; ++round) {
    const size_t n = 1 + rng() % (round % 2 == 0 ? 500 : kMostItems);
    const auto first =
      std::array<size_t, 4>{rng() % (n + 1), rng() % (n / 50 + 1),
                            n - rng() % (n / 50 + 1), n / 2}[round % 4];
    const uint64_t values = uint64_t{1} << (1 + rng() % 30);
    const uint64_t distance =
      std::array{uint64_t{0}, values / 2, values, 3 * values}[rng() % 4];
    const bool falls = rng() % 2 == 0;
    SCOPED_TRACE(absl::StrCat(n, " items, ", first, " first, ", values,
                              " values, ", distance, " apart, ", falls));
    std::vector<KeyAndPlace> items(n);
    for (size_t i = 0; i != n; ++i) {
      items[i] = {rng() % values + ((i < first) == falls ? distance : 0), i};
    }
    const auto middle = items.begin() + static_cast<ptrdiff_t>(first);
    std::stable_sort(items.begin(), middle, less);
    std::stable_sort(middle, items.end(), less);
    auto expected = items;
    absl::c_stable_sort(expected, less);
    irs::ordering::MergeTwo<KeyAndPlace>(std::span{items}.first(first),
                                         std::span{items}.subspan(first),
                                         spare.data(), less);
    ASSERT_TRUE(std::equal(expected.begin(), expected.end(), spare.begin()));
    irs::ordering::MergeNeighbours(
      std::span{items}, first,
      std::span{spare}.first(irs::ordering::kLeastMergeRoom), less);
    ASSERT_EQ(expected, items);
  }
}

TEST(OrderingTest, ALongStretchBehindUnorderedItemsIsFound) {
  constexpr size_t kRows = 100'000;
  Rng rng{39};
  std::vector<uint64_t> words(kRows);
  absl::c_iota(words, uint64_t{1} << 20);
  std::generate_n(words.begin(), 100, [&] { return rng() % (2 * kRows); });
  size_t compared = 0;
  const CountingKeys keys{compared};
  std::vector<uint64_t> spare(kRows);
  const uint64_t* const sorted =
    irs::ordering::RadixSort(words.data(), std::span{spare}, kRows, keys);
  EXPECT_EQ(spare.data(), sorted);
  EXPECT_TRUE(std::is_sorted(sorted, sorted + kRows));
  EXPECT_LE(kRows, compared);
  EXPECT_GE(2 * kRows, compared);
}

TEST(OrderingTest, NearlyOrderedItemsTakeFewComparisons) {
  constexpr size_t kItems = 100'000;
  std::vector<uint64_t> items(kItems);
  absl::c_iota(items, uint64_t{0});
  for (const size_t place : {10'000, 50'000, 99'998}) {
    std::swap(items[place], items[place + 1]);
  }
  size_t compared = 0;
  irs::ordering::UnstableSort(std::span{items},
                              [&](uint64_t lhs, uint64_t rhs) {
                                ++compared;
                                return lhs < rhs;
                              });
  EXPECT_TRUE(absl::c_is_sorted(items));
  EXPECT_GE(kItems + 100, compared);
}

TEST(OrderingTest, ItemsWithAFewFarOutOfPlaceTakeFewComparisons) {
  constexpr size_t kItems = 100'000;
  Rng rng{41};
  for (const uint64_t items_per_value : {1, 100}) {
    for (const bool falls : {false, true}) {
      SCOPED_TRACE(absl::StrCat(items_per_value, falls ? " falling" : ""));
      std::vector<uint64_t> items(kItems);
      for (size_t i = 0; i < kItems; ++i) {
        items[falls ? kItems - 1 - i : i] = i / items_per_value;
      }
      for (size_t i = 0; i != 10; ++i) {
        std::swap(items[rng() % kItems], items[rng() % kItems]);
      }
      size_t compared = 0;
      irs::ordering::UnstableSort(std::span{items},
                                  [&](uint64_t lhs, uint64_t rhs) {
                                    ++compared;
                                    return lhs < rhs;
                                  });
      EXPECT_TRUE(absl::c_is_sorted(items));
      EXPECT_GE(8 * kItems, compared);
    }
  }
}

TEST(OrderingTest, ABufferSortsWhatItWasFilledWith) {
  Rng rng{26};
  irs::ordering::SortBuffer<KeyAndPlace> buffer;
  size_t most = 0;
  for (size_t round = 0; round != 200; ++round) {
    SCOPED_TRACE(round);
    const auto words = RandomWords(rng, RandomSize(rng, round));
    const size_t n = words.size();
    KeyAndPlace* const items = buffer.Start(n);
    for (size_t i = 0; i < n; ++i) {
      items[i] = {words[i], i};
    }
    const auto sorted = buffer.Sort(
      n,
      irs::ordering::OneWord{[](const KeyAndPlace& row) { return row.key; }});
    ASSERT_EQ(sorted.size(), n);
    std::vector<bool> seen(n);
    for (size_t i = 0; i < n; ++i) {
      ASSERT_EQ(sorted[i].key, words[sorted[i].place]);
      ASSERT_TRUE(i == 0 || sorted[i - 1].key <= sorted[i].key);
      ASSERT_FALSE(seen[sorted[i].place]);
      seen[sorted[i].place] = true;
    }
    most = std::max(most, n);
    ASSERT_EQ(buffer.Bytes(), buffer.BytesFor(most));
  }
}

TEST(OrderingTest, ABufferThatGrowsHoldsNoMoreThanItNeeds) {
  irs::ordering::SortBuffer<uint64_t> buffer;
  for (const size_t most : {100'000, 150'000, 1'200'000, 1'500'000}) {
    buffer.Start(most);
    EXPECT_EQ(buffer.BytesFor(most), buffer.Bytes());
  }
}

TEST(OrderingTest, ALongSortCanBeStopped) {
  struct Stopped {};
  constexpr size_t kRows = 3'000'000;
  Rng rng{34};
  std::vector<uint64_t> words(kRows);
  absl::c_generate(words, rng);
  irs::ordering::SortBuffer<uint64_t> buffer;
  const auto sort = [&](irs::ordering::StopCheck check_stop) {
    absl::c_copy(words, buffer.Start(kRows));
    return buffer.Sort(kRows, irs::ordering::OneWord{std::identity{}},
                       check_stop);
  };
  size_t checks = 0;
  ASSERT_TRUE(absl::c_is_sorted(sort([&] { ++checks; })));
  EXPECT_GE(checks, 200);
  const auto stop = [&] {
    if (--checks == 100) {
      throw Stopped{};
    }
  };
  EXPECT_THROW(sort(stop), Stopped);
  EXPECT_EQ(100, checks);
  EXPECT_EQ(Sorted(words),
            Sorted(std::vector(buffer.Items(), buffer.Items() + kRows)));
}

TEST(OrderingTest, ScatteredRowsStayBelowTheirBound) {
  for (const size_t rows : {1, 2, 3, 1000, 1'000'000}) {
    SCOPED_TRACE(rows);
    std::vector<size_t> quarters(4);
    for (size_t input = 0; input < 1000; ++input) {
      const size_t row = irs::ordering::ScatteredRow(input, rows);
      ASSERT_LT(row, rows);
      ++quarters[4 * row / rows];
    }
    if (rows >= 1000) {
      EXPECT_GT(std::ranges::min(quarters), 200);
    }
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
      irs::ordering::UnstableSort(std::span{work.Data(), n}, less);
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

class KeyValues {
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

using KeyPlan = irs::ordering::KeyPlan<KeyValues>;
using KeyParts = std::vector<irs::ordering::KeyPart<KeyValues::Source>>;
using KeySorter = irs::ordering::KeySorter<KeyValues>;

KeyParts PartsOf(std::span<const std::vector<uint64_t>> columns) {
  KeyParts parts;
  for (const auto& words : columns) {
    parts.push_back({.source = {.words = words.data()},
                     .range = WordRange::Of(words.data(), words.size())});
  }
  return parts;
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
  KeyParts KeyPartsOfAll() const {
    return PartsOf(std::span{_columns}.first(_parts));
  }

  Key Of(uint64_t row) const {
    Key key{};
    for (size_t part = 0; part < _parts; ++part) {
      key[part] = _columns[part][row];
    }
    return key;
  }

  KeyPlan::Keys Keys() const { return _plan->SortKeys(); }

  std::vector<WordRow> Items() const {
    std::vector<WordRow> items;
    for (size_t row = 0; row < _columns[0].size(); ++row) {
      items.push_back(Keys().ItemOf(row));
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
    }
    _plan.emplace(KeyValues{}, KeyPartsOfAll());
  }

  size_t _parts;
  std::array<std::vector<uint64_t>, 3> _columns;
  std::optional<KeyPlan> _plan;
};

TEST(OrderingTest, PackedBitsOfSomeRowsGiveTheirBitsAmongAllRows) {
  Rng rng{21};
  for (size_t round = 0; round != 3000; ++round) {
    SCOPED_TRACE(round);
    const size_t n = 2 + rng() % 200;
    const size_t some = 1 + rng() % n;
    std::array<std::vector<uint64_t>, 3> columns;
    std::vector<WordRange> of_all;
    std::vector<WordRange> of_some;
    for (size_t part = 0; part < columns.size(); ++part) {
      columns[part] = RandomWords(rng, n);
      if (rng() % 2 == 0) {
        absl::c_sort(columns[part]);
      }
      of_all.push_back(WordRange::Of(columns[part].data(), n));
      of_some.push_back(WordRange::Of(columns[part].data(), some));
    }
    const KeyBits all{of_all, 64};
    const KeyBits own{of_some, 64};
    const auto packed_by = [&](const KeyBits& bits, size_t row) {
      uint64_t packed = 0;
      for (const KeyBits::Field& field : bits.Level(0)) {
        packed |= field.Of(columns[field.word][row]);
      }
      return packed;
    };
    for (size_t row = 0; row < some; ++row) {
      const uint64_t packed = packed_by(own, row);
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
      ASSERT_EQ(bits, packed_by(all, row)) << row;
    }
  }
}

void CheckPositions(const KeyTable& table, size_t begin, size_t end,
                    KeySorter& sorter) {
  std::vector<uint32_t> order(end - begin);
  irs::ordering::SortBuffers buffers;
  const bool was_in_order = sorter.Sort(begin, end, order.data(), buffers);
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
    KeySorter sorter{KeyValues{}, table.KeyPartsOfAll(), n};
    for (size_t part = 0; part != 12; ++part) {
      const size_t begin = part == 0 ? 0 : rng() % n;
      const size_t most = part < 4 ? n - begin : std::min(n - begin, part);
      const size_t end = part == 0 ? n : begin + rng() % (most + 1);
      ASSERT_NO_FATAL_FAILURE(CheckPositions(table, begin, end, sorter));
    }
  }
}

TEST(OrderingTest, PositionsOfManyShortPartsInARowAreSorted) {
  Rng rng{31};
  constexpr size_t kRows = 5000;
  for (size_t round = 0; round != 200; ++round) {
    SCOPED_TRACE(round);
    const KeyTable table{rng, kRows};
    KeySorter sorter{KeyValues{}, table.KeyPartsOfAll(), kRows};
    const size_t most = 1 + rng() % 10;
    for (size_t begin = 0; begin != kRows;) {
      const size_t rows = rng() % 100 == 0 ? 1 + rng() % 700 : 1 + rng() % most;
      const size_t end = std::min(begin + rows, kRows);
      ASSERT_NO_FATAL_FAILURE(CheckPositions(table, begin, end, sorter));
      begin = end;
    }
  }
}

TEST(OrderingTest, PositionsOfManyRowsAreSorted) {
  Rng rng{27};
  constexpr size_t kRows = 150'000;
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
      KeySorter sorter{KeyValues{}, table.KeyPartsOfAll(), kRows};
      ASSERT_NO_FATAL_FAILURE(CheckPositions(table, 0, kRows, sorter));
    }
  }
}

TEST(OrderingTest, PositionsOfEqualRowsStayAsTheyAre) {
  for (const size_t n : {0, 1, 2, 20, 600, 40'000}) {
    for (const size_t parts : {1, 2}) {
      SCOPED_TRACE(absl::StrCat(n, " rows of ", parts, " words"));
      const std::vector<std::vector<uint64_t>> columns(
        parts, std::vector<uint64_t>(n, 7));
      std::vector<uint32_t> order(n);
      irs::ordering::SortBuffers buffers;
      ASSERT_TRUE(KeySorter(KeyValues{}, PartsOf(columns), n)
                    .Sort(0, n, order.data(), buffers));
      for (size_t i = 0; i < n; ++i) {
        ASSERT_EQ(order[i], i);
      }
    }
  }
}

TEST(OrderingTest, PositionsOfFallingRowsStayInOrderAmongEqualKeys) {
  constexpr size_t kRows = 5000;
  constexpr uint64_t kFar = uint64_t{1} << 40;
  for (const size_t rows_per_key : {1, 2, 7, 700}) {
    for (const size_t keys_per_word : {1, 50}) {
      SCOPED_TRACE(absl::StrCat(rows_per_key, " rows per key, ", keys_per_word,
                                " keys per word"));
      std::vector<std::vector<uint64_t>> columns(2,
                                                 std::vector<uint64_t>(kRows));
      for (size_t row = 0; row < kRows; ++row) {
        const size_t key = (kRows - 1 - row) / rows_per_key;
        columns[0][row] = key / keys_per_word * kFar;
        columns[1][row] = key % keys_per_word * kFar;
      }
      std::vector<uint32_t> order(kRows);
      irs::ordering::SortBuffers buffers;
      KeySorter(KeyValues{}, PartsOf(columns), kRows)
        .Sort(0, kRows, order.data(), buffers);
      ASSERT_TRUE(absl::c_is_sorted(order, [&](uint32_t lhs, uint32_t rhs) {
        return std::tuple{columns[0][lhs], columns[1][lhs], lhs} <
               std::tuple{columns[0][rhs], columns[1][rhs], rhs};
      }));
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
    std::vector<std::vector<uint64_t>> columns;
    for (size_t part = 0; part < parts; ++part) {
      columns.push_back(FewValues(rng, n, part == 0 ? distinct : 2,
                                  are_neighbours, percent, rare));
    }
    std::vector<uint16_t> order(n);
    irs::ordering::SortBuffers buffers;
    KeySorter{KeyValues{}, PartsOf(columns), n}.Sort(0, n, order.data(),
                                                     buffers);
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
      std::vector<uint32_t> order(kRows);
      irs::ordering::SortBuffers buffers;
      KeySorter{KeyValues{}, PartsOf({&words, 1}), kRows}.Sort(
        0, kRows, order.data(), buffers);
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

TEST(OrderingTest, SortsOfRowsReadTheWholeKeyAndKeepItsFirstWord) {
  Rng rng{33};
  for (size_t round = 0; round != 800; ++round) {
    SCOPED_TRACE(round);
    const size_t n = 1 + RandomSize(rng, round);
    std::vector<Key> few_starts(n);
    const std::array distinct{1 + rng() % 9, 1 + rng() % 40};
    for (Key& key : few_starts) {
      key = {rng() % distinct[0] * 0x9E3779B97F4A7C15,
             rng() % distinct[1] * 0xD1B54A32D192ED03, rng()};
    }
    for (const KeyTable& table : {KeyTable{rng, n}, KeyTable{few_starts}}) {
      const auto wanted = table.SortedKeys();
      auto items = table.Items();
      irs::ordering::RadixSortInPlace(std::span{items}, table.Keys());
      for (size_t i = 0; i < n; ++i) {
        ASSERT_EQ(wanted[i], table.Of(items[i].row));
        ASSERT_EQ(table.Keys().ItemOf(items[i].row).word, items[i].word);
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
    std::vector<KeyAndPlace> rows(n);
    for (size_t row = 0; row < n; ++row) {
      rows[row] = {words[row], row};
    }
    irs::ordering::Select(rows.data(), n, nth,
                          [](const KeyAndPlace& lhs, const KeyAndPlace& rhs) {
                            return lhs.key < rhs.key;
                          });
    ASSERT_EQ(rows[nth].key, sorted[nth]);
    for (size_t row = 0; row < n; ++row) {
      ASSERT_EQ(rows[row].key, words[rows[row].place]);
      ASSERT_TRUE(row < nth ? rows[row].key <= sorted[nth]
                            : rows[row].key >= sorted[nth]);
    }
  }
}

TEST(OrderingTest, SelectionAmongFewRowsTakesFewerComparisonsThanTheirSort) {
  constexpr size_t kRounds = 1000;
  constexpr size_t kRows = 32;
  Rng rng{42};
  size_t compared = 0;
  std::array<KeyAndPlace, kRows> rows;
  for (size_t round = 0; round != kRounds; ++round) {
    for (size_t row = 0; row < kRows; ++row) {
      rows[row] = {rng(), row};
    }
    irs::ordering::Select(rows.data(), kRows, kRows / 2,
                          [&](const KeyAndPlace& lhs, const KeyAndPlace& rhs) {
                            ++compared;
                            return lhs.key < rhs.key;
                          });
  }
  EXPECT_GE(4 * kRows * kRounds, compared);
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
      ASSERT_EQ(items[i].word, table.Keys().ItemOf(items[i].row).word);
      const Key key = table.Of(items[i].row);
      ASSERT_TRUE(i < nth ? key <= keys[nth] : key >= keys[nth]);
    }
  }
}

TEST(OrderingTest, SelectionEndsWhateverTheComparisonAnswers) {
  constexpr size_t kItems = 20'000;
  Rng rng{40};
  for (const size_t nth : {size_t{0}, size_t{700}, kItems / 2, kItems - 1}) {
    SCOPED_TRACE(nth);
    std::vector<uint32_t> values(kItems, kItems);
    uint32_t next = 0;
    uint32_t candidate = 0;
    size_t compared = 0;
    const auto less = [&](uint32_t lhs, uint32_t rhs) {
      ++compared;
      if (values[lhs] == kItems && values[rhs] == kItems) {
        values[lhs == candidate ? lhs : rhs] = next++;
      }
      if (values[lhs] == kItems) {
        candidate = lhs;
      } else if (values[rhs] == kItems) {
        candidate = rhs;
      }
      return values[lhs] < values[rhs];
    };
    std::vector<uint32_t> items(kItems);
    absl::c_iota(items, uint32_t{0});
    irs::ordering::Select(items.data(), kItems, nth, std::cref(less));
    EXPECT_GE(40 * kItems, compared);
    const uint32_t selected = values[items[nth]];
    for (size_t i = 0; i < kItems; ++i) {
      ASSERT_TRUE(i < nth ? values[items[i]] <= selected
                          : values[items[i]] >= selected)
        << i;
    }
    ASSERT_EQ(kItems, std::set<uint32_t>(items.begin(), items.end()).size());
  }
}

TEST(OrderingTest, RowsOfManyRanksAreSelectedAtOnce) {
  Rng rng{41};
  for (size_t round = 0; round != 300; ++round) {
    SCOPED_TRACE(round);
    const size_t n = 1 + rng() % (round % 4 == 0 ? 5000 : 60);
    const KeyTable table{rng, n};
    const auto keys = table.SortedKeys();
    std::vector<size_t> ranks;
    for (size_t rank = rng() % 3; rank < n; rank += 1 + rng() % (n / 4 + 1)) {
      ranks.push_back(rank);
    }
    auto items = table.Items();
    irs::ordering::SelectEach(items.data(), n, ranks, table.Keys());
    std::set<uint64_t> rows;
    size_t begin = 0;
    for (const size_t rank : ranks) {
      ASSERT_EQ(table.Of(items[rank].row), keys[rank]);
      for (size_t i = begin; i < rank; ++i) {
        ASSERT_LE(table.Of(items[i].row), keys[rank]);
        ASSERT_TRUE(begin == 0 || table.Of(items[i].row) >= keys[begin - 1]);
      }
      begin = rank + 1;
    }
    for (const WordRow& item : items) {
      ASSERT_EQ(item.word, table.Keys().ItemOf(item.row).word);
      rows.insert(item.row);
    }
    ASSERT_EQ(n, rows.size());
  }
}

TEST(OrderingTest, TopValuesKnowTheWorstKeptValueAfterEveryValue) {
  Rng rng{10};
  for (size_t round = 0; round != 300; ++round) {
    SCOPED_TRACE(round);
    const size_t k = 1 + rng() % (round % 10 == 0 ? 500 : 20);
    const auto words = RandomWords(rng, rng() % 3000);
    irs::ordering::TopValues<uint64_t> top{k};
    std::vector<uint64_t> best;
    for (const uint64_t word : words) {
      const bool enters = best.size() < k || word > best.back();
      ASSERT_EQ(top.Admits(word), enters);
      if (enters) {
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
    ASSERT_TRUE(absl::c_is_permutation(top.Values(), best));
    ASSERT_TRUE(absl::c_equal(top.Finish(), best));
    top.Restart(1);
    ASSERT_EQ(top.Size(), 0);
  }
}

TEST(OrderingTest, AnItemTakesItsPlaceBeforeOrBehindEqualOnes) {
  struct Item {
    int key;
    int id;
  };
  const auto better = [](const Item& lhs, const Item& rhs) {
    return lhs.key < rhs.key;
  };
  const std::vector<Item> kept{{9, 0}, {5, 1}, {5, 2}, {5, 3}, {5, 4}};
  const Item added{5, 5};
  auto first = kept;
  irs::ordering::ReplaceWorst(std::span{first}, added, better);
  EXPECT_EQ(added.id, first.front().id);
  auto last = kept;
  irs::ordering::ReplaceWorst<irs::ordering::AmongEqual::Last>(std::span{last},
                                                               added, better);
  EXPECT_EQ(added.key, last.front().key);
  for (const Item& before : std::span{last}.first(last.size() / 2)) {
    EXPECT_NE(added.id, before.id);
  }
}

TEST(OrderingTest, ItemsMoveInPlaceIntoAnyOrder) {
  struct Texts {
    using Item = std::string;

    Item Get(size_t at) const { return items[at]; }
    void Set(size_t at, const Item& item) const { items[at] = item; }
    void Prefetch(size_t) const {}

    std::string* items;
  };
  const auto check = [](std::string_view kind, std::vector<uint64_t> sources) {
    SCOPED_TRACE(absl::StrCat(kind, " of ", sources.size()));
    std::vector<std::string> items(sources.size());
    for (size_t i = 0; i != items.size(); ++i) {
      items[i] = absl::StrCat("item ", i);
    }
    std::vector<std::string> expected;
    expected.reserve(sources.size());
    for (auto& source : sources) {
      expected.push_back(items[static_cast<uint32_t>(source)]);
    }
    irs::ordering::RearrangeInPlace(std::span{sources}, Texts{items.data()});
    ASSERT_EQ(expected, items);
  };
  Rng rng{31};
  for (const size_t size : {0, 1, 2, 3, 15, 16, 17, 18, 100, 1000, 20000}) {
    std::vector<uint64_t> same(size);
    absl::c_iota(same, uint64_t{0});
    check("the same order", same);
    auto turned = same;
    absl::c_reverse(turned);
    check("the opposite order", turned);
    auto next = same;
    if (size != 0) {
      absl::c_rotate(next, next.begin() + 1);
    }
    check("one long chain", next);
    for (auto& source : next) {
      source |= rng() << 32;
    }
    check("one long chain with keys above", next);
    auto swapped = same;
    for (size_t i = 0; i + 1 < size; i += 2) {
      std::swap(swapped[i], swapped[i + 1]);
    }
    check("neighbours swapped", swapped);
    for (size_t round = 0; round != 20; ++round) {
      auto random = same;
      absl::c_shuffle(random, rng);
      check("any order", random);
    }
  }
}

TEST(OrderingTest, ItemsAreVisitedFromTheBestDownUntilEnoughAreSeen) {
  Rng rng{43};
  for (size_t round = 0; round != 300; ++round) {
    const size_t n = RandomSize(rng, round);
    const size_t sorted_at_once = 1 + rng() % (round % 2 == 0 ? 10 : 2000);
    const size_t enough = 1 + rng() % (n + 10);
    SCOPED_TRACE(absl::StrCat(enough, " of ", n, ", ", sorted_at_once));
    auto words = RandomWords(rng, n);
    auto wanted = words;
    absl::c_sort(wanted, std::greater<>{});
    wanted.resize(std::min(n, enough));
    std::vector<uint64_t> seen;
    irs::ordering::VisitBest(std::span{words}, sorted_at_once, std::greater<>{},
                             [&](uint64_t word) {
                               seen.push_back(word);
                               return seen.size() != enough;
                             });
    ASSERT_EQ(wanted, seen);
  }
}

TEST(OrderingTest, BestValuesOfSeveralRunsAreTheBestOfAll) {
  Rng rng{17};
  for (size_t round = 0; round != 500; ++round) {
    const bool are_distinct = rng() % 2 != 0;
    const size_t k = 1 + rng() % (round % 2 == 0 ? 5 : 200);
    const size_t runs = 1 + rng() % 5;
    const uint64_t values = 1 + rng() % 500;
    SCOPED_TRACE(absl::StrCat(k, " of ", values, " values in ", runs, " runs",
                              are_distinct ? ", distinct" : ""));
    irs::ordering::BestValues<uint64_t> all{k, are_distinct};
    std::vector<uint64_t> expected;
    for (size_t run = 0; run != runs; ++run) {
      irs::ordering::BestValues<uint64_t> best{k, are_distinct};
      for (size_t i = rng() % 1000; i != 0; --i) {
        const uint64_t value = rng() % values;
        best.Add(value);
        expected.push_back(value);
      }
      all.Add(best);
      absl::c_sort(expected, std::greater<>{});
      if (are_distinct) {
        expected.erase(std::unique(expected.begin(), expected.end()),
                       expected.end());
      }
      if (const auto* known = all.KnownWorst()) {
        ASSERT_LE(k, expected.size());
        ASSERT_LE(*known, expected[k - 1]);
      }
      if (const auto* near = all.NearWorst()) {
        const size_t missed = k / 8;
        ASSERT_LE(*near, expected[k - 1]);
        ASSERT_GE(*near, expected[std::min(k + missed, expected.size()) - 1]);
      }
      const auto* const worst = all.Worst();
      ASSERT_EQ(expected.size() >= k, worst != nullptr);
      if (worst) {
        ASSERT_EQ(expected[k - 1], *worst);
      }
    }
    all.Restart(1);
    ASSERT_EQ(nullptr, all.Worst());
    all.Add(3);
    ASSERT_EQ(3, *all.KnownWorst());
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

class RunRows {
 public:
  explicit RunRows(const std::vector<Run>& runs) : _runs{&runs} {}

  static uint64_t Place(size_t run, size_t row) { return run << 32 | row; }
  static size_t RunOf(uint64_t place) { return place >> 32; }
  static size_t RowOf(uint64_t place) { return place & 0xFFFFFFFF; }

  uint64_t Word(uint64_t place, size_t depth) const {
    return (*_runs)[RunOf(place)][RowOf(place)][depth];
  }
  void Load(WordRow* items, size_t n, size_t depth) const {
    for (size_t i = 0; i < n; ++i) {
      items[i].word = Word(items[i].row, depth);
    }
  }
  bool ReadsTextAfter(size_t) const { return false; }
  void Prefetch(const WordRow*, size_t, size_t) const {}
  size_t Next(const WordRow&, size_t depth) const { return depth + 1; }
  size_t SharedDepth(const WordRow*, size_t, size_t depth) const {
    return depth;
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

  PagedRuns(const std::vector<Run>& runs, size_t page, size_t round_rows)
    : _runs{&runs},
      _page{page},
      _round_rows{round_rows},
      _known(runs.size()),
      _kept(runs.size()) {
    for (size_t run = 0; page == 0 && run < runs.size(); ++run) {
      _known[run] = runs[run].size();
    }
  }

  Keys SortKeys() const { return Keys{RunRows{*_runs}}; }
  size_t Inputs() const { return _runs->size(); }
  size_t RoundRows() const { return _round_rows; }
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

 private:
  const std::vector<Run>* _runs;
  size_t _page;
  size_t _round_rows;
  std::vector<size_t> _known;
  std::vector<size_t> _kept;
};

class RunsReadAhead : public PagedRuns {
 public:
  static constexpr size_t kRowsPerRead = 64;

  RunsReadAhead(const std::vector<Run>& runs, size_t ahead, size_t round_rows)
    : PagedRuns{runs, 0, round_rows}, _ahead{ahead} {}

  size_t HeldEnd(size_t run, size_t begin) const {
    return std::min(Size(run), begin + kRowsPerRead + _ahead);
  }

  std::optional<irs::ordering::Border<WordRow>> Ahead(size_t run, size_t begin,
                                                      size_t row) const {
    EXPECT_LT(begin, Size(run));
    EXPECT_LT(begin, row);
    const size_t last = std::min(row, begin + _ahead);
    if (last >= Size(run)) {
      return std::nullopt;
    }
    return irs::ordering::Border<WordRow>{At(run, last), run, last};
  }

 private:
  size_t _ahead;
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
  size_t Inputs() const { return _slices.size(); }
  size_t RoundRows() const { return _runs.RoundRows(); }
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

 private:
  PagedRuns& _runs;
  std::vector<RunSlice> _slices;
};

template<typename Source, typename OnStretch, typename OnItems>
void MergeAll(Source& source, OnStretch on_stretch, OnItems on_items) {
  typename irs::ordering::SortedMerge<Source>::Buffers buffers;
  irs::ordering::SortedMerge<Source> merge{source, buffers};
  for (auto rows = merge.Next(); !rows.Empty(); rows = merge.Next()) {
    if (rows.count != 0) {
      on_stretch(rows.input, rows.begin, rows.count);
    } else {
      on_items(rows.items);
    }
  }
}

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
    MergeAll(
      source,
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

size_t RandomRoundRows(Rng& rng) { return size_t{4} << rng() % 14; }

TEST(OrderingTest, AMergeKeepsEqualRowsInTheOrderOfItsInputs) {
  Rng rng{7};
  for (size_t round = 0; round != 300; ++round) {
    SCOPED_TRACE(round);
    const auto runs = RandomRuns(rng, round);
    PagedRuns source{runs, rng() % 2 ? 0 : 1 + rng() % 300,
                     RandomRoundRows(rng)};
    MergedOrder order{runs};
    ASSERT_NO_FATAL_FAILURE(order.TakeAll(source, {}));
    ASSERT_NO_FATAL_FAILURE(order.ExpectEverything());
  }
}

TEST(OrderingTest, AMergeThatReadsAheadKeepsEqualRowsInTheOrderOfItsInputs) {
  Rng rng{8};
  for (size_t round = 0; round != 300; ++round) {
    SCOPED_TRACE(round);
    const auto runs = RandomRuns(rng, round);
    RunsReadAhead source{runs, 1 + rng() % 300, RandomRoundRows(rng)};
    MergedOrder order{runs};
    ASSERT_NO_FATAL_FAILURE(order.TakeAll(source, {}));
    ASSERT_NO_FATAL_FAILURE(order.ExpectEverything());
  }
}

class TextTable {
 public:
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

  KeyPlan MakePlan(size_t shared) const {
    KeyParts parts;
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
    return KeyPlan{KeyValues{}, parts};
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
      if (!left != !right) {
        return !left == _nulls_first;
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
  using Keys = KeyPlan::Keys;

  TextPieces(const TextTable& table, const KeyPlan& plan, size_t rows)
    : _size{table.Size()}, _plan{plan}, _rows{rows} {}

  Keys SortKeys() const { return _plan.SortKeys(); }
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

 private:
  size_t _size;
  const KeyPlan& _plan;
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
  for (const size_t spare : {n, n / 8}) {
    SCOPED_TRACE(spare);
    std::vector<WordRow> items(n + spare);
    for (size_t row = 0; row < n; ++row) {
      items[row].row = row;
    }
    plan.SortKeys().Load(items.data(), n, 0);
    const WordRow* const sorted = irs::ordering::RadixSort(
      items.data(), std::span{items}.subspan(n), n, plan.SortKeys());
    std::vector<size_t> order;
    for (size_t i = 0; i < n; ++i) {
      order.push_back(sorted[i].row);
      ASSERT_EQ(plan.SortKeys().ItemOf(sorted[i].row).word, sorted[i].word);
    }
    ASSERT_TRUE(absl::c_is_sorted(
      order, [&](size_t lhs, size_t rhs) { return table.Less(lhs, rhs); }));
    absl::c_sort(order);
    for (size_t i = 0; i < n; ++i) {
      ASSERT_EQ(order[i], i);
    }
  }
}

TEST(OrderingTest, TextsAreSortedFromTheFirstByteThatDiffers) {
  Rng rng{15};
  for (size_t round = 0; round != 800; ++round) {
    SCOPED_TRACE(round);
    const size_t n =
      1 + (round % 200 == 0 ? kSplitRows : RandomSize(rng, round));
    const TextTable table{rng, n};
    ASSERT_NO_FATAL_FAILURE(CheckTextSort(table, rng() % (table.Shared() + 1)));
  }
}

TEST(OrderingTest, ManyTextsWithTheSameStartAreSorted) {
  Rng rng{24};
  const auto letters = [&](size_t size) {
    std::string text;
    for (; size != 0; --size) {
      text.push_back(static_cast<char>('b' + rng() % 20));
    }
    return text;
  };
  std::vector<std::optional<std::string>> mostly_one;
  std::vector<std::optional<std::string>> few_starts;
  for (size_t row = 0; row < kSplitRows; ++row) {
    mostly_one.emplace_back(
      row % 16 == 0 ? letters(12) : "the same text of more than two words");
    few_starts.emplace_back("azzzzzzz" + letters(11));
    few_starts.back()->front() = static_cast<char>('a' + rng() % 3);
  }
  few_starts[kSplitRows / 2] = "ezzzzzzz and more";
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
    MergeAll(
      pieces,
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
  for (const size_t inputs : {20, 100, 3000, 9000}) {
    for (const size_t distinct : {1, 2, 5}) {
      SCOPED_TRACE(inputs);
      SCOPED_TRACE(distinct);
      const size_t round_rows = irs::ordering::RoundRows(
        inputs, 2 * sizeof(WordRow), irs::ordering::kLeastCachedBytes);
      const auto runs =
        RunsOfFewKeys(rng, inputs, 10 * round_rows / inputs, distinct);
      MergedOrder order{runs};
      PagedRuns source{runs, 0, round_rows};
      ASSERT_NO_FATAL_FAILURE(order.TakeAll(source, {}));
      ASSERT_NO_FATAL_FAILURE(order.ExpectEverything());

      size_t most = 0;
      MergeAll(
        source, [](size_t, size_t, size_t) {},
        [&](std::span<const WordRow> items) {
          most = std::max(most, items.size());
        });
      EXPECT_LE(most, 3 * round_rows);
    }
  }
}

using Border = irs::ordering::Border<WordRow>;
using Sample = irs::ordering::Sample<WordRow>;

irs::TrackedVector<Border> BordersOf(const PagedRuns& runs, size_t parts,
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
    : PagedRuns{runs, 0, 100}, _borders{std::move(borders)} {}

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
         BordersOf(PagedRuns{runs, 0, 100}, 1 + rng() % 9, 1 + rng() % 50)) {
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
    PagedRuns source{runs, 0, RandomRoundRows(rng)};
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
