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

#include <limits>
#include <random>
#include <vector>

#include "iresearch/types/date.hpp"
#include "server/function/series.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::interval_t;
using duckdb::Series;
using duckdb::timestamp_t;
using duckdb::timestamp_tz_t;

constexpr int64_t kHour = duckdb::Interval::MICROS_PER_HOUR;
constexpr int64_t kDay = duckdb::Interval::MICROS_PER_DAY;

template<typename STEP>
std::vector<int64_t> Walk(STEP&& add, typename std::decay_t<STEP>::Type value,
                          typename std::decay_t<STEP>::Type end,
                          const interval_t& step, bool inclusive) {
  const duckdb::SeriesEnd last{end, step, inclusive};
  std::vector<int64_t> values;
  for (; !last.Reached(value); value = add(value, step)) {
    values.push_back(value.value);
  }
  return values;
}

std::vector<int64_t> Values(const Series& series) {
  std::vector<int64_t> values(series.count);
  series.Write(0, series.count, values.data());
  return values;
}

TEST(series_test, integers_up_and_down) {
  const auto of = [](int64_t start, int64_t end, int64_t step, bool inclusive) {
    return Values(Series::Of(start, end, step, inclusive));
  };
  const std::vector<int64_t> none;
  ASSERT_EQ((std::vector<int64_t>{1, 4, 7}), of(1, 10, 3, false));
  ASSERT_EQ((std::vector<int64_t>{1, 4, 7, 10}), of(1, 10, 3, true));
  ASSERT_EQ((std::vector<int64_t>{10, 6, 2}), of(10, 1, -4, true));
  ASSERT_EQ((std::vector<int64_t>{5}), of(5, 5, 7, true));
  ASSERT_EQ(none, of(5, 5, 7, false));
  ASSERT_EQ(none, of(1, 10, -1, true));
  ASSERT_EQ(none, of(10, 1, 1, true));
  ASSERT_EQ(none, of(1, 10, 0, true));
}

TEST(series_test, integers_at_the_ends_of_the_range) {
  constexpr auto kMin = std::numeric_limits<int64_t>::min();
  constexpr auto kMax = std::numeric_limits<int64_t>::max();
  constexpr auto kAll = std::numeric_limits<uint64_t>::max();
  ASSERT_EQ((std::vector<int64_t>{kMax - 1, kMax}),
            Values(Series::Of(kMax - 1, kMax, 1, true)));
  ASSERT_EQ((std::vector<int64_t>{kMin + 3, kMin + 1}),
            Values(Series::Of(kMin + 3, kMin, -2, true)));
  ASSERT_EQ((std::vector<int64_t>{kMin, -1, kMax - 1}),
            Values(Series::Of(kMin, kMax, kMax, false)));
  ASSERT_EQ(kAll, Series::Of(kMin, kMax, 1, false).count);
  ASSERT_EQ(kAll, Series::Of(kMin, kMax, 1, true).count);
  ASSERT_EQ(1, Series::Of(0, kMin, kMin, false).count);
  ASSERT_EQ(2, Series::Of(0, kMin, kMin, true).count);
}

TEST(series_test, even_steps_match_the_walk) {
  std::mt19937_64 rng{3};
  duckdb::TimestampStep add{nullptr};
  for (int i = 0; i != 2000; ++i) {
    const interval_t step{0, static_cast<int32_t>(rng() % 9) - 4,
                          static_cast<int64_t>(rng() % (2 * kDay)) - kDay};
    int64_t micros = 0;
    ASSERT_TRUE(duckdb::TimestampStep::TryMicros(step, micros));
    const timestamp_t start(static_cast<int64_t>(rng() % (kDay * 36500)));
    const timestamp_t end(start.value +
                          micros * static_cast<int64_t>(rng() % 50) +
                          static_cast<int64_t>(rng() % 3) - 1);
    for (const bool inclusive : {false, true}) {
      const auto series = duckdb::TryEvenSeries<duckdb::TimestampStep>(
        start, end, step, inclusive);
      ASSERT_EQ(micros != 0, series.has_value());
      if (series) {
        ASSERT_EQ(Walk(add, start, end, step, inclusive), Values(*series));
      }
    }
  }
}

TEST(series_test, days_in_a_zone_are_not_even) {
  const duckdb::ICUDateFunc::BindData zone("Europe/Berlin", "gregorian");
  duckdb::ZonedStep add{&zone};
  const timestamp_tz_t noon(
    duckdb::Date::Epoch(duckdb::Date::FromDate(2024, 3, 30)) *
      duckdb::Interval::MICROS_PER_SEC +
    11 * kHour);
  const timestamp_tz_t end(noon.value + 3 * kDay);
  const interval_t day{0, 1, 0};
  ASSERT_FALSE(duckdb::TryEvenSeries<duckdb::ZonedStep>(noon, end, day, false));
  ASSERT_EQ((std::vector<int64_t>{noon.value, noon.value + kDay - kHour,
                                  noon.value + 2 * kDay - kHour,
                                  noon.value + 3 * kDay - kHour}),
            Walk(add, noon, end, day, false));
  const interval_t hours{0, 0, 24 * kHour};
  const auto even =
    duckdb::TryEvenSeries<duckdb::ZonedStep>(noon, end, hours, false);
  ASSERT_TRUE(even);
  ASSERT_EQ(Walk(add, noon, end, hours, false), Values(*even));
}

}  // namespace
