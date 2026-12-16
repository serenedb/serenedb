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

#include <iresearch/common/exception.hpp>
#include <iresearch/common/limits.hpp>
#include <iresearch/common/operator/add.hpp>
#include <iresearch/common/operator/multiply.hpp>
#include <iresearch/common/operator/subtract.hpp>
#include <iresearch/common/types/date.hpp>
#include <iresearch/common/types/datetime.hpp>
#include <iresearch/common/types/hugeint.hpp>
#include <iresearch/common/types/interval.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/common/types/uhugeint.hpp>
#include <limits>
#include <random>
#include <string>
#include <type_traits>
#include <vector>

#include "tests_shared.hpp"

namespace {

template<typename T>
using Wide =
  std::conditional_t<std::is_signed_v<T>, __int128, unsigned __int128>;

template<typename T>
std::vector<T> Operands() {
  constexpr auto kMin = std::numeric_limits<T>::min();
  constexpr auto kMax = std::numeric_limits<T>::max();
  std::vector<T> values;
  if (sizeof(T) == 1) {
    for (int value = kMin; value <= kMax; ++value) {
      values.push_back(static_cast<T>(value));
    }
    return values;
  }
  for (int bit = 0; bit <= std::numeric_limits<T>::digits; ++bit) {
    for (int delta = -1; delta <= 1; ++delta) {
      const auto magnitude = (static_cast<__int128>(1) << bit) + delta;
      if (magnitude <= kMax) {
        values.push_back(static_cast<T>(magnitude));
      }
      if (-magnitude >= kMin) {
        values.push_back(static_cast<T>(-magnitude));
      }
    }
  }
  std::mt19937_64 rng{42};
  for (int i = 0; i < 64; ++i) {
    values.push_back(static_cast<T>(rng() >> (rng() % 64)));
  }
  return values;
}

template<typename T, typename Try>
void CheckAgainstExact(auto exact) {
  const auto values = Operands<T>();
  for (const T left : values) {
    for (const T right : values) {
      const Wide<T> expected = exact(Wide<T>{left}, Wide<T>{right});
      const bool fits = expected >= std::numeric_limits<T>::min() &&
                        expected <= std::numeric_limits<T>::max();
      T result = 0;
      ASSERT_EQ(fits, Try::Operation(left, right, result))
        << "left=" << +left << " right=" << +right;
      if (fits) {
        ASSERT_EQ(static_cast<T>(expected), result)
          << "left=" << +left << " right=" << +right;
      }
    }
  }
}

template<typename T>
void CheckInteger() {
  ASSERT_NO_FATAL_FAILURE((CheckAgainstExact<T, duckdb::TryAddOperator>(
    [](Wide<T> left, Wide<T> right) { return left + right; })));
  ASSERT_NO_FATAL_FAILURE((CheckAgainstExact<T, duckdb::TrySubtractOperator>(
    [](Wide<T> left, Wide<T> right) { return left - right; })));
  ASSERT_NO_FATAL_FAILURE((CheckAgainstExact<T, duckdb::TryMultiplyOperator>(
    [](Wide<T> left, Wide<T> right) { return left * right; })));
}

template<typename T>
void CheckWideBounds() {
  const auto min = duckdb::NumericLimits<T>::Minimum();
  const auto max = duckdb::NumericLimits<T>::Maximum();
  const T zero{0};
  const T one{1};
  const T two{2};
  T result;

  ASSERT_TRUE(duckdb::TryAddOperator::Operation(max - one, one, result));
  ASSERT_TRUE(result == max);
  ASSERT_FALSE(duckdb::TryAddOperator::Operation(max, one, result));

  ASSERT_TRUE(duckdb::TrySubtractOperator::Operation(min + one, one, result));
  ASSERT_TRUE(result == min);
  ASSERT_FALSE(duckdb::TrySubtractOperator::Operation(min, one, result));

  ASSERT_TRUE(duckdb::TryMultiplyOperator::Operation(max, one, result));
  ASSERT_TRUE(result == max);
  ASSERT_TRUE(duckdb::TryMultiplyOperator::Operation(max, zero, result));
  ASSERT_TRUE(result == zero);
  ASSERT_FALSE(duckdb::TryMultiplyOperator::Operation(max, two, result));
}

}  // namespace

TEST(checked_arithmetic_test, signed_integers_match_exact_arithmetic) {
  ASSERT_NO_FATAL_FAILURE(CheckInteger<int8_t>());
  ASSERT_NO_FATAL_FAILURE(CheckInteger<int16_t>());
  ASSERT_NO_FATAL_FAILURE(CheckInteger<int32_t>());
  ASSERT_NO_FATAL_FAILURE(CheckInteger<int64_t>());
}

TEST(checked_arithmetic_test, unsigned_integers_match_exact_arithmetic) {
  ASSERT_NO_FATAL_FAILURE(CheckInteger<uint8_t>());
  ASSERT_NO_FATAL_FAILURE(CheckInteger<uint16_t>());
  ASSERT_NO_FATAL_FAILURE(CheckInteger<uint32_t>());
  ASSERT_NO_FATAL_FAILURE(CheckInteger<uint64_t>());
}

TEST(checked_arithmetic_test, wide_integers_stop_at_their_bounds) {
  ASSERT_NO_FATAL_FAILURE(CheckWideBounds<duckdb::hugeint_t>());
  ASSERT_NO_FATAL_FAILURE(CheckWideBounds<duckdb::uhugeint_t>());
}

TEST(checked_arithmetic_test, date_plus_days_stays_finite) {
  constexpr auto kLast = std::numeric_limits<int32_t>::max() - 1;
  duckdb::date_t result;

  ASSERT_TRUE(
    duckdb::TryAddOperator::Operation(duckdb::date_t{10}, int32_t{-3}, result));
  ASSERT_EQ(7, result.days);
  ASSERT_TRUE(duckdb::TryAddOperator::Operation(duckdb::date_t{kLast - 1},
                                                int32_t{1}, result));
  ASSERT_EQ(kLast, result.days);
  ASSERT_FALSE(duckdb::TryAddOperator::Operation(duckdb::date_t{kLast},
                                                 int32_t{1}, result));
  ASSERT_FALSE(duckdb::TryAddOperator::Operation(duckdb::date_t{kLast},
                                                 int32_t{2}, result));
  ASSERT_FALSE(duckdb::TryAddOperator::Operation(duckdb::date_t{-kLast},
                                                 int32_t{-1}, result));
  ASSERT_FALSE(duckdb::TryAddOperator::Operation(duckdb::date_t{-kLast},
                                                 int32_t{-3}, result));

  ASSERT_TRUE(duckdb::TryAddOperator::Operation(duckdb::date_t::infinity(),
                                                int32_t{-5}, result));
  ASSERT_EQ(duckdb::date_t::infinity(), result);
  ASSERT_TRUE(duckdb::TryAddOperator::Operation(duckdb::date_t::ninfinity(),
                                                int32_t{5}, result));
  ASSERT_EQ(duckdb::date_t::ninfinity(), result);
}

TEST(checked_arithmetic_test, timestamp_from_date_and_time_stays_in_range) {
  constexpr int32_t kLastDay = 106751991;
  constexpr int64_t kLastTime = 14454775806;
  constexpr auto kMax = std::numeric_limits<int64_t>::max();
  duckdb::timestamp_t result;

  ASSERT_EQ(86400000005, duckdb::Timestamp::FromDatetime(duckdb::date_t{1},
                                                         duckdb::dtime_t{5})
                           .value);
  ASSERT_EQ(-86400000000 + 7, duckdb::Timestamp::FromDatetime(
                                duckdb::date_t{-1}, duckdb::dtime_t{7})
                                .value);
  ASSERT_TRUE(duckdb::Timestamp::TryFromDatetime(
    duckdb::date_t{kLastDay}, duckdb::dtime_t{kLastTime}, result));
  ASSERT_EQ(kMax - 1, result.value);
  ASSERT_FALSE(duckdb::Timestamp::TryFromDatetime(
    duckdb::date_t{kLastDay}, duckdb::dtime_t{kLastTime + 1}, result));
  ASSERT_FALSE(duckdb::Timestamp::TryFromDatetime(
    duckdb::date_t{kLastDay}, duckdb::dtime_t{kLastTime + 2}, result));
  ASSERT_FALSE(duckdb::Timestamp::TryFromDatetime(duckdb::date_t{kLastDay + 1},
                                                  duckdb::dtime_t{0}, result));
  ASSERT_TRUE(duckdb::Timestamp::TryFromDatetime(duckdb::date_t{-kLastDay},
                                                 duckdb::dtime_t{0}, result));
  ASSERT_EQ(-9223372022400000000, result.value);
  ASSERT_FALSE(duckdb::Timestamp::TryFromDatetime(duckdb::date_t{-kLastDay - 1},
                                                  duckdb::dtime_t{0}, result));
  ASSERT_SQL_ERROR(duckdb::Timestamp::FromDatetime(duckdb::date_t{kLastDay + 1},
                                                   duckdb::dtime_t{0}),
                   ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
}

TEST(checked_arithmetic_test, timestamp_from_epoch_stays_in_range) {
  constexpr auto kMax = std::numeric_limits<int64_t>::max();

  ASSERT_EQ(1000000,
            duckdb::Timestamp::FromEpochSecondsPossiblyInfinite(1).value);
  ASSERT_EQ(-2000000, duckdb::Timestamp::FromEpochSeconds(-2).value);
  ASSERT_EQ(
    9223372036854000000,
    duckdb::Timestamp::FromEpochSecondsPossiblyInfinite(9223372036854).value);
  ASSERT_SQL_ERROR(
    duckdb::Timestamp::FromEpochSecondsPossiblyInfinite(9223372036855),
    ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
  ASSERT_SQL_ERROR(
    duckdb::Timestamp::FromEpochSecondsPossiblyInfinite(-9223372036855),
    ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
  ASSERT_EQ(duckdb::timestamp_t::infinity(),
            duckdb::Timestamp::FromEpochSecondsPossiblyInfinite(kMax));
  ASSERT_EQ(duckdb::timestamp_t::ninfinity(),
            duckdb::Timestamp::FromEpochSecondsPossiblyInfinite(-kMax));

  ASSERT_EQ(1000, duckdb::Timestamp::FromEpochMsPossiblyInfinite(1).value);
  ASSERT_EQ(-2000, duckdb::Timestamp::FromEpochMs(-2).value);
  ASSERT_EQ(
    9223372036854775000,
    duckdb::Timestamp::FromEpochMsPossiblyInfinite(9223372036854775).value);
  ASSERT_SQL_ERROR(
    duckdb::Timestamp::FromEpochMsPossiblyInfinite(9223372036854776),
    ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
  ASSERT_EQ(duckdb::timestamp_t::infinity(),
            duckdb::Timestamp::FromEpochMsPossiblyInfinite(kMax));
  ASSERT_EQ(duckdb::timestamp_t::ninfinity(),
            duckdb::Timestamp::FromEpochMsPossiblyInfinite(-kMax));
}

TEST(checked_arithmetic_test, interval_invert_stops_at_the_minimum) {
  constexpr auto kMin32 = std::numeric_limits<int32_t>::min();
  constexpr auto kMin64 = std::numeric_limits<int64_t>::min();

  const auto inverted = duckdb::Interval::Invert({1, -2, 3});
  ASSERT_EQ(-1, inverted.months);
  ASSERT_EQ(2, inverted.days);
  ASSERT_EQ(-3, inverted.micros);
  const auto extreme =
    duckdb::Interval::Invert({kMin32 + 1, kMin32 + 1, kMin64 + 1});
  ASSERT_EQ(std::numeric_limits<int32_t>::max(), extreme.months);
  ASSERT_EQ(std::numeric_limits<int32_t>::max(), extreme.days);
  ASSERT_EQ(std::numeric_limits<int64_t>::max(), extreme.micros);

  ASSERT_SQL_ERROR(duckdb::Interval::Invert({kMin32, 0, 0}),
                   ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
  ASSERT_SQL_ERROR(duckdb::Interval::Invert({0, kMin32, 0}),
                   ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
  ASSERT_SQL_ERROR(duckdb::Interval::Invert({0, 0, kMin64}),
                   ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);

  const auto message = [](duckdb::interval_t interval) -> std::string {
    try {
      duckdb::Interval::Invert(interval);
    } catch (const irs::SqlException& e) {
      return e.Message();
    }
    return {};
  };
  ASSERT_TRUE(message({kMin32, kMin32, kMin64})
                .contains("Interval days value out of range"));
  ASSERT_TRUE(message({kMin32, 0, kMin64})
                .contains("Interval micros value out of range"));
  ASSERT_TRUE(
    message({kMin32, 0, 0}).contains("Interval months value out of range"));
}

TEST(checked_arithmetic_test, timestamp_difference_stays_in_range) {
  constexpr auto kMax = std::numeric_limits<int64_t>::max();

  const auto forward = duckdb::Interval::GetDifference(
    duckdb::timestamp_t{172800000005}, duckdb::timestamp_t{0});
  ASSERT_EQ(0, forward.months);
  ASSERT_EQ(2, forward.days);
  ASSERT_EQ(5, forward.micros);
  const auto backward = duckdb::Interval::GetDifference(
    duckdb::timestamp_t{0}, duckdb::timestamp_t{86400000001});
  ASSERT_EQ(0, backward.months);
  ASSERT_EQ(-1, backward.days);
  ASSERT_EQ(-1, backward.micros);

  ASSERT_SQL_ERROR(duckdb::Interval::GetDifference(
                     duckdb::timestamp_t{kMax - 1}, duckdb::timestamp_t{-10}),
                   ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
  ASSERT_SQL_ERROR(duckdb::Interval::GetDifference(
                     duckdb::timestamp_t::infinity(), duckdb::timestamp_t{0}),
                   ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
  ASSERT_SQL_ERROR(duckdb::Interval::GetDifference(
                     duckdb::timestamp_t{0}, duckdb::timestamp_t::ninfinity()),
                   ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
}

TEST(checked_arithmetic_test, timestamp_plus_interval_at_the_fast_path_bounds) {
  constexpr int64_t kDay = 86400000000;
  constexpr auto kMax = std::numeric_limits<int64_t>::max();
  constexpr auto kFar = (int64_t{1} << 62) + 12345;
  constexpr int32_t kLastDay = 106751991;
  const auto add = [](int64_t micros, duckdb::interval_t interval) {
    return duckdb::Interval::Add(duckdb::timestamp_t{micros}, interval).value;
  };

  ASSERT_EQ(kDay + 5, add(0, {0, 1, 5}));
  ASSERT_EQ(-kDay - 5, add(0, {0, -1, -5}));
  ASSERT_EQ(duckdb::timestamp_t::infinity(),
            duckdb::Interval::Add(duckdb::timestamp_t::infinity(), {0, 1, 0}));
  ASSERT_EQ(duckdb::timestamp_t::ninfinity(),
            duckdb::Interval::Add(duckdb::timestamp_t::ninfinity(), {1, 0, 0}));

  ASSERT_EQ(11016 * kDay + 7, add(10987 * kDay + 7, {1, 0, 0}));
  ASSERT_EQ(10987 * kDay + 7, add(11016 * kDay + 7, {-1, 2, 0}));

  ASSERT_EQ(kFar + kDay, add(kFar, {0, 1, 0}));
  ASSERT_EQ(-kFar - kDay, add(-kFar, {0, -1, 0}));
  ASSERT_EQ((int64_t{1} << 62) + 5,
            add((int64_t{1} << 62) - kDay + 5, {0, 1, 0}));
  ASSERT_EQ(-(int64_t{1} << 62), add(-(int64_t{1} << 62) + 7, {0, 0, -7}));

  ASSERT_SQL_ERROR(add(0, {0, std::numeric_limits<int32_t>::max(), 0}),
                   ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
  ASSERT_SQL_ERROR(add(0, {0, kLastDay, kMax}),
                   ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
  ASSERT_SQL_ERROR(add(kMax - 1, {0, 1, 0}),
                   ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
  ASSERT_SQL_ERROR(add(kMax - 1, {0, 0, 1}),
                   ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
}
