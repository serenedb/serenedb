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

#include <absl/container/flat_hash_map.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iresearch/common/allocator.hpp>
#include <iresearch/storage/arena_allocator.hpp>
#include <iresearch/utils/frequent_items.hpp>
#include <limits>
#include <random>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "tests_shared.hpp"

namespace {

using irs::FrequentItems;

using Counts = absl::flat_hash_map<uint64_t, uint64_t>;
using Values = std::vector<uint64_t>;

std::string TextOf(uint64_t value) {
  return std::to_string(value) + std::string(value % 5 * (value % 7), 'x');
}

class Counter {
 public:
  Counter(uint32_t limit, bool has_text)
    : _arena{duckdb::Allocator::DefaultAllocator()} {
    _items.Initialize(limit, has_text);
  }

  void Add(std::span<const uint64_t> values) {
    std::vector<uint64_t> ids;
    ids.reserve(values.size());
    for (const auto value : values) {
      ids.push_back(FrequentItems::IdOf(value));
      ++_counts[value];
    }
    std::string text;
    _items.Add(
      ids.data(), nullptr, ids.size(),
      [&](size_t row) {
        text = TextOf(values[row]);
        return duckdb::string_t{std::string_view{text}};
      },
      _arena);
    _total += values.size();
  }

  void Add(uint64_t value, uint64_t weight) {
    const auto id = FrequentItems::IdOf(value);
    if (!_items.TryAdd(id, weight)) {
      const auto text = TextOf(value);
      _items.Admit(id, weight, duckdb::string_t{std::string_view{text}},
                   _arena);
    }
    _counts[value] += weight;
    _total += weight;
  }

  void Merge(const Counter& other, bool take) {
    _items.Merge(other._items, take, _arena);
    for (const auto& [value, count] : other._counts) {
      _counts[value] += count;
    }
    _total += other._total;
  }

  const FrequentItems& Items() const { return _items; }

  duckdb::ArenaAllocator& Arena() { return _arena; }

  uint64_t Total() const { return _total; }

  uint64_t Threshold() const {
    uint64_t threshold = 0;
    for (uint32_t cell = 0; cell != _items.TailSize(); ++cell) {
      threshold = std::max(threshold, _items.TailCount(cell));
    }
    return threshold;
  }

  void CheckBounds(uint64_t error) const {
    for (const auto& [value, count] : _counts) {
      const auto id = FrequentItems::IdOf(value);
      ASSERT_LE(count, _items.UpperBound(id)) << value;
      ASSERT_GE(count + error, _items.UpperBound(id)) << value;
    }
    for (uint32_t at = 0; at != _items.Size(); ++at) {
      const auto value = FrequentItems::ValueOf(_items.Id(at));
      ASSERT_TRUE(_counts.contains(value)) << value;
      ASSERT_EQ(_items.Count(at), _items.UpperBound(_items.Id(at)));
    }
  }

  void CheckTexts() const {
    for (uint32_t at = 0; at != _items.Size(); ++at) {
      const auto value = FrequentItems::ValueOf(_items.Id(at));
      ASSERT_EQ(TextOf(value), _items.Text(at).GetString());
    }
  }

  void CheckExact() const {
    ASSERT_TRUE(_items.Exact());
    ASSERT_EQ(_counts.size(), _items.Size());
    ASSERT_NO_FATAL_FAILURE(CheckBounds(0));
  }

 private:
  duckdb::ArenaAllocator _arena;
  FrequentItems _items{};
  Counts _counts;
  uint64_t _total = 0;
};

std::vector<std::pair<std::string, Values>> Streams(size_t count) {
  std::mt19937_64 random{42};
  std::uniform_real_distribution<double> uniform{0, 1};
  const auto generate = [&](auto&& next) {
    Values values;
    values.reserve(count);
    for (size_t i = 0; i != count; ++i) {
      values.push_back(next(i));
    }
    return values;
  };
  std::vector<std::pair<std::string, Values>> streams;
  streams.emplace_back("all distinct", generate([](size_t i) { return i; }));
  streams.emplace_back(
    "skewed", generate([&](size_t) {
      return static_cast<uint64_t>(std::exp(uniform(random) * std::log(1e6)));
    }));
  streams.emplace_back("frequent and unique", generate([](size_t i) {
                         return i % 10 == 0 ? i % 100 / 10 : 1000 + i;
                       }));
  streams.emplace_back("sorted runs",
                       generate([](size_t i) { return i / 50; }));
  streams.emplace_back("in turns",
                       generate([](size_t i) { return i * 7919 % 3001; }));
  streams.emplace_back("frequent at the end", generate([&](size_t i) {
                         return i < count * 9 / 10 ? 10 + i : i % 10;
                       }));
  return streams;
}

}  // namespace

TEST(frequent_items_test, ids_restore_their_values) {
  std::mt19937_64 random{42};
  for (const uint64_t value : {uint64_t{0}, uint64_t{1}, ~uint64_t{0}}) {
    EXPECT_EQ(value, FrequentItems::ValueOf(FrequentItems::IdOf(value)));
  }
  for (size_t i = 0; i != 1000; ++i) {
    const uint64_t value = random();
    EXPECT_EQ(value, FrequentItems::ValueOf(FrequentItems::IdOf(value)));
  }
}

TEST(frequent_items_test, few_values_are_counted_exactly) {
  for (const auto has_text : {false, true}) {
    for (const size_t distinct : {1, 7, 8, 9, 31, 32, 33, 128, 129, 256}) {
      Counter counter{10, has_text};
      Values values;
      for (size_t i = 0; i != 20 * distinct; ++i) {
        values.push_back(i * i % distinct);
        values.push_back(i % distinct);
      }
      counter.Add(values);
      ASSERT_NO_FATAL_FAILURE(counter.CheckExact()) << distinct;
      if (has_text) {
        ASSERT_NO_FATAL_FAILURE(counter.CheckTexts()) << distinct;
      }
    }
  }
}

TEST(frequent_items_test, more_items_keep_more_values_exact) {
  EXPECT_EQ(256, FrequentItems::CountersFor(1));
  EXPECT_EQ(256, FrequentItems::CountersFor(64));
  EXPECT_EQ(512, FrequentItems::CountersFor(65));
  EXPECT_EQ(1U << 22, FrequentItems::CountersFor(FrequentItems::kMaxLimit));
  Counter counter{1000, false};
  Values values;
  for (uint64_t value = 0; value != 4096; ++value) {
    values.insert(values.end(), 1 + value % 3, value);
  }
  counter.Add(values);
  ASSERT_NO_FATAL_FAILURE(counter.CheckExact());
}

TEST(frequent_items_test, counts_of_many_values_stay_within_bounds) {
  for (const auto& [name, values] : Streams(200'000)) {
    SCOPED_TRACE(name);
    for (const auto has_text : {false, true}) {
      Counter counter{10, has_text};
      const std::span all{values};
      for (size_t first = 0; first < all.size(); first += 2048) {
        counter.Add(
          all.subspan(first, std::min<size_t>(2048, all.size() - first)));
      }
      const auto& items = counter.Items();
      ASSERT_FALSE(items.Exact());
      const auto counters = FrequentItems::CountersFor(10);
      ASSERT_LE(items.Size(), counters);
      ASSERT_GE(items.Size(), counters / 2);
      ASSERT_LE(counter.Threshold(), 2 * counter.Total() / counters);
      ASSERT_NO_FATAL_FAILURE(counter.CheckBounds(counter.Threshold()));
      if (has_text) {
        ASSERT_NO_FATAL_FAILURE(counter.CheckTexts());
      }
    }
  }
}

TEST(frequent_items_test, frequent_values_are_found_among_unique_ones) {
  Counter counter{10, false};
  Values values;
  for (size_t i = 0; i != 1'000'000; ++i) {
    values.push_back(i % 100 < 10 ? i % 100 : 1000 + i);
  }
  counter.Add(values);
  const auto& items = counter.Items();
  std::vector<std::pair<uint64_t, uint64_t>> found;
  for (uint32_t at = 0; at != items.Size(); ++at) {
    found.emplace_back(items.Count(at), FrequentItems::ValueOf(items.Id(at)));
  }
  std::sort(found.rbegin(), found.rend());
  for (size_t i = 0; i != 10; ++i) {
    EXPECT_LT(found[i].second, 10);
    EXPECT_LE(10'000, found[i].first);
    EXPECT_GE(10'000 + counter.Threshold(), found[i].first);
  }
}

TEST(frequent_items_test, weights_count_as_repeated_values) {
  Counter weighted{5, true};
  Counter repeated{5, true};
  for (uint64_t value = 0; value != 200; ++value) {
    weighted.Add(value, 1 + value % 4);
    repeated.Add(Values(1 + value % 4, value));
  }
  ASSERT_NO_FATAL_FAILURE(weighted.CheckExact());
  ASSERT_NO_FATAL_FAILURE(repeated.CheckExact());
}

TEST(frequent_items_test, counts_may_exceed_32_bits) {
  constexpr auto kLarge = uint64_t{1} << 33;
  Counter counter{1, false};
  for (uint64_t value = 0; value != 2000; ++value) {
    counter.Add(value, kLarge + value);
  }
  ASSERT_FALSE(counter.Items().Exact());
  for (uint64_t value = 0; value != 3000; ++value) {
    counter.Add(value, 1);
  }
  ASSERT_LT(uint64_t{std::numeric_limits<uint32_t>::max()},
            counter.Threshold());
  ASSERT_NO_FATAL_FAILURE(counter.CheckBounds(counter.Threshold()));

  Counter other{1, false};
  for (uint64_t value = 1000; value != 4000; ++value) {
    other.Add(value, kLarge);
  }
  const auto error = counter.Threshold() + other.Threshold();
  counter.Merge(other, false);
  ASSERT_NO_FATAL_FAILURE(counter.CheckBounds(error + counter.Threshold()));
}

TEST(frequent_items_test, merged_few_values_stay_exact) {
  for (const auto take : {false, true}) {
    for (const auto has_text : {false, true}) {
      Counter small{10, has_text};
      Counter large{10, has_text};
      small.Add(Values{1, 1, 2, 300});
      Values values;
      for (uint64_t i = 0; i != 1000; ++i) {
        values.push_back(i % 200);
      }
      large.Add(values);
      Counter merged{10, has_text};
      merged.Add(Values{5});
      merged.Merge(small, take);
      merged.Merge(large, take);
      ASSERT_NO_FATAL_FAILURE(merged.CheckExact());
      merged.Add(values);
      ASSERT_NO_FATAL_FAILURE(merged.CheckExact());
      if (has_text) {
        ASSERT_NO_FATAL_FAILURE(merged.CheckTexts());
      }
      if (!take) {
        ASSERT_NO_FATAL_FAILURE(small.CheckExact());
        ASSERT_NO_FATAL_FAILURE(large.CheckExact());
      }
    }
  }
}

TEST(frequent_items_test, merged_many_values_stay_within_bounds) {
  constexpr size_t kParts = 5;
  for (const auto& [name, values] : Streams(200'000)) {
    SCOPED_TRACE(name);
    for (const auto take : {false, true}) {
      std::vector<Counter> parts;
      parts.reserve(kParts + 1);
      for (size_t part = 0; part != kParts; ++part) {
        parts.emplace_back(10, true);
      }
      parts.emplace_back(10, true).Add(Values{1, 2, 3, 4'000'000});
      for (size_t i = 0; i != values.size(); ++i) {
        parts[i % kParts].Add(std::span{values}.subspan(i, 1));
      }
      uint64_t error = 0;
      for (const auto& part : parts) {
        error += part.Threshold();
      }
      Counter merged{10, true};
      merged.Add(Values{7, 7, 5'000'000});
      for (const auto& part : parts) {
        merged.Merge(part, take);
        ASSERT_LE(merged.Items().Size(), FrequentItems::CountersFor(10));
      }
      ASSERT_NO_FATAL_FAILURE(merged.CheckBounds(error + merged.Threshold()));
      ASSERT_NO_FATAL_FAILURE(merged.CheckTexts());
      merged.Add(values);
      ASSERT_NO_FATAL_FAILURE(merged.CheckBounds(error + merged.Threshold()));
      ASSERT_NO_FATAL_FAILURE(merged.CheckTexts());
    }
  }
}

TEST(frequent_items_test, a_restored_state_has_the_same_counts) {
  for (const auto& [name, values] : Streams(50'000)) {
    SCOPED_TRACE(name);
    for (const size_t count : {size_t{100}, values.size()}) {
      Counter counter{10, true};
      counter.Add(std::span{values}.first(count));
      const auto& items = counter.Items();

      duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
      FrequentItems restored{};
      restored.Initialize(items.Limit(), true);
      std::vector<uint64_t> tail;
      for (uint32_t cell = 0; cell != items.TailSize(); ++cell) {
        tail.push_back(items.TailCount(cell));
      }
      if (!tail.empty()) {
        restored.RestoreTail(tail, arena);
      }
      for (uint32_t at = 0; at != items.Size(); ++at) {
        restored.Restore(items.Id(at), items.Count(at), items.Text(at), arena);
      }

      ASSERT_EQ(items.Exact(), restored.Exact());
      ASSERT_EQ(items.Size(), restored.Size());
      ASSERT_EQ(items.TailSize(), restored.TailSize());
      for (uint32_t at = 0; at != items.Size(); ++at) {
        ASSERT_EQ(items.Id(at), restored.Id(at));
        ASSERT_EQ(items.Count(at), restored.Count(at));
        ASSERT_EQ(items.Text(at).GetString(), restored.Text(at).GetString());
      }
      for (uint32_t cell = 0; cell != items.TailSize(); ++cell) {
        ASSERT_EQ(items.TailCount(cell), restored.TailCount(cell));
      }
    }
  }
}
