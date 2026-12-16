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
#include <iresearch/common/operator/cast_operators.hpp>
#include <iresearch/common/operator/multiply.hpp>
#include <iresearch/common/operator/subtract.hpp>
#include <iresearch/common/types/date.hpp>
#include <iresearch/common/types/datetime.hpp>
#include <iresearch/common/types/hugeint.hpp>
#include <iresearch/common/types/interval.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/common/types/uhugeint.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <limits>
#include <random>
#include <string>
#include <string_view>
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

template<typename Source, typename Target>
int64_t CastTimestamp(int64_t value) {
  return duckdb::Cast::Operation<Source, Target>(Source{value}).value;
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

TEST(checked_arithmetic_test, wide_integers_name_their_operands_on_failure) {
  using duckdb::Hugeint;
  using duckdb::hugeint_t;
  using duckdb::Uhugeint;
  using duckdb::uhugeint_t;
  const auto message = [](auto&& call) -> std::string {
    try {
      call();
    } catch (const duckdb::OutOfRangeException& e) {
      return e.what();
    }
    return {};
  };
  const auto min = duckdb::NumericLimits<hugeint_t>::Minimum();
  const auto max = duckdb::NumericLimits<hugeint_t>::Maximum();
  const auto umax = duckdb::NumericLimits<uhugeint_t>::Maximum();
  const std::string min_text = "-170141183460469231731687303715884105728";
  const std::string max_text = "170141183460469231731687303715884105727";
  const std::string umax_text = "340282366920938463463374607431768211455";

  ASSERT_TRUE(Hugeint::Add(max - hugeint_t{1}, hugeint_t{1}) == max);
  ASSERT_TRUE(Hugeint::Subtract(min + hugeint_t{1}, hugeint_t{1}) == min);
  ASSERT_TRUE(Hugeint::Multiply(hugeint_t{-3}, hugeint_t{7}) == hugeint_t{-21});
  ASSERT_TRUE(Hugeint::Divide(hugeint_t{-21}, hugeint_t{7}) == hugeint_t{-3});
  ASSERT_TRUE(Hugeint::Modulo(hugeint_t{-22}, hugeint_t{7}) == hugeint_t{-1});
  ASSERT_TRUE(Hugeint::Negate(max) == min + hugeint_t{1});

  ASSERT_TRUE(
    message([&] {
      Hugeint::Add(max, hugeint_t{1});
    }).contains("Overflow in HUGEINT addition: " + max_text + " + 1"));
  ASSERT_TRUE(
    message([&] {
      Hugeint::Subtract(min, hugeint_t{1});
    }).contains("Underflow in HUGEINT subtraction: " + min_text + " - 1"));
  ASSERT_TRUE(
    message([&] {
      Hugeint::Multiply(max, hugeint_t{2});
    }).contains("Overflow in HUGEINT multiplication: " + max_text + " * 2"));
  ASSERT_TRUE(message([&] {
                Hugeint::Divide(hugeint_t{1}, hugeint_t{0});
              }).contains("Division of HUGEINT by zero: 1 / 0"));
  ASSERT_TRUE(
    message([&] {
      Hugeint::Divide(min, hugeint_t{-1});
    }).contains("Overflow in HUGEINT division: " + min_text + " / -1"));
  ASSERT_TRUE(message([&] {
                Hugeint::Modulo(hugeint_t{1}, hugeint_t{0});
              }).contains("Modulo of HUGEINT by zero: 1 % 0"));
  ASSERT_TRUE(message([&] {
                Hugeint::Modulo(min, hugeint_t{-1});
              }).contains("Overflow in HUGEINT modulo: " + min_text + " % -1"));
  ASSERT_TRUE(message([&] {
                Hugeint::Negate(min);
              }).contains("Negation of HUGEINT is out of range!"));

  ASSERT_TRUE(Uhugeint::Add(umax - uhugeint_t{1}, uhugeint_t{1}) == umax);
  ASSERT_TRUE(Uhugeint::Subtract(uhugeint_t{1}, uhugeint_t{1}) ==
              uhugeint_t{0});
  ASSERT_TRUE(Uhugeint::Multiply(uhugeint_t{3}, uhugeint_t{7}) ==
              uhugeint_t{21});
  ASSERT_TRUE(Uhugeint::Divide(uhugeint_t{21}, uhugeint_t{7}) == uhugeint_t{3});
  ASSERT_TRUE(Uhugeint::Modulo(uhugeint_t{22}, uhugeint_t{7}) == uhugeint_t{1});

  ASSERT_TRUE(
    message([&] {
      Uhugeint::Add(umax, uhugeint_t{1});
    }).contains("Overflow in UHUGEINT addition: " + umax_text + " + 1"));
  ASSERT_TRUE(message([&] {
                Uhugeint::Subtract(uhugeint_t{0}, uhugeint_t{1});
              }).contains("Underflow in UHUGEINT subtraction: 0 - 1"));
  ASSERT_TRUE(
    message([&] {
      Uhugeint::Multiply(umax, uhugeint_t{2});
    }).contains("Overflow in UHUGEINT multiplication: " + umax_text + " * 2"));
  ASSERT_TRUE(message([&] {
                Uhugeint::Divide(uhugeint_t{1}, uhugeint_t{0});
              }).contains("Division of UHUGEINT by zero: 1 / 0"));
  ASSERT_TRUE(message([&] {
                Uhugeint::Modulo(uhugeint_t{1}, uhugeint_t{0});
              }).contains("Modulo of UHUGEINT by zero: 1 % 0"));
}

TEST(checked_arithmetic_test, time_of_a_timestamp_wraps_at_midnight) {
  constexpr int64_t kDay = 86400000000;
  constexpr int64_t kDayNs = 86400000000000;
  const auto message = [](auto&& call) -> std::string {
    try {
      call();
    } catch (const duckdb::ConversionException& e) {
      return e.what();
    }
    return {};
  };

  ASSERT_EQ(5, duckdb::Timestamp::GetTime(duckdb::timestamp_t{kDay + 5}).value);
  ASSERT_EQ(0, duckdb::Timestamp::GetTime(duckdb::timestamp_t{-kDay}).value);
  ASSERT_EQ(kDay - 5,
            duckdb::Timestamp::GetTime(duckdb::timestamp_t{-5}).value);
  ASSERT_EQ(kDay - 1,
            duckdb::Timestamp::GetTime(duckdb::timestamp_t{-kDay - 1}).value);
  ASSERT_TRUE(message([] {
                duckdb::Timestamp::GetTime(duckdb::timestamp_t::infinity());
              }).contains("Can't get TIME of infinite TIMESTAMP"));
  ASSERT_TRUE(message([] {
                duckdb::Timestamp::GetTime(duckdb::timestamp_t::ninfinity());
              }).contains("Can't get TIME of infinite TIMESTAMP"));

  ASSERT_EQ(
    5, duckdb::Timestamp::GetTimeNs(duckdb::timestamp_ns_t{kDayNs + 5}).value);
  ASSERT_EQ(kDayNs - 5,
            duckdb::Timestamp::GetTimeNs(duckdb::timestamp_ns_t{-5}).value);
  ASSERT_TRUE(message([] {
                duckdb::Timestamp::GetTimeNs(
                  duckdb::timestamp_ns_t::infinity());
              }).contains("Can't get TIME_NS of infinite TIMESTAMP"));
  ASSERT_TRUE(message([] {
                duckdb::Timestamp::GetTimeNs(
                  duckdb::timestamp_ns_t::ninfinity());
              }).contains("Can't get TIME_NS of infinite TIMESTAMP"));
}

TEST(checked_arithmetic_test,
     coarse_timestamps_past_the_microsecond_range_have_no_date) {
  constexpr int64_t kMsPerDay = 86400000;
  constexpr int64_t kSecPerDay = 86400;
  constexpr int64_t kNsPerDay = 86400000000000;
  constexpr int64_t kMsPastRange = 9223372036854776;
  constexpr int64_t kSecPastRange = 9223372036855;
  constexpr std::string_view kMessage = "Could not convert Timestamp to DATE.";
  const auto message = [](auto&& call) -> std::string {
    try {
      call();
    } catch (const duckdb::ConversionException& e) {
      return e.what();
    }
    return {};
  };
  const auto date_of_ms = [](int64_t value) {
    return duckdb::Cast::Operation<duckdb::timestamp_ms_t, duckdb::date_t>(
             duckdb::timestamp_ms_t{value})
      .days;
  };
  const auto date_of_sec = [](int64_t value) {
    return duckdb::Cast::Operation<duckdb::timestamp_sec_t, duckdb::date_t>(
             duckdb::timestamp_sec_t{value})
      .days;
  };
  const auto date_of_ns = [](int64_t value) {
    return duckdb::Cast::Operation<duckdb::timestamp_ns_t, duckdb::date_t>(
             duckdb::timestamp_ns_t{value})
      .days;
  };

  ASSERT_EQ(1, date_of_ms(kMsPerDay));
  ASSERT_EQ(-1, date_of_ms(-1));
  ASSERT_TRUE(message([&] { date_of_ms(kMsPastRange); }).contains(kMessage));
  ASSERT_TRUE(message([&] { date_of_ms(-kMsPastRange); }).contains(kMessage));
  ASSERT_EQ(1, date_of_sec(kSecPerDay));
  ASSERT_EQ(-1, date_of_sec(-1));
  ASSERT_TRUE(message([&] { date_of_sec(kSecPastRange); }).contains(kMessage));
  ASSERT_TRUE(message([&] { date_of_sec(-kSecPastRange); }).contains(kMessage));
  ASSERT_EQ(1, date_of_ns(kNsPerDay));
  ASSERT_EQ(-1, date_of_ns(-kNsPerDay));

  const auto check_column = [&](duckdb::LogicalTypeId type, int64_t per_day,
                                int64_t past_range) {
    constexpr duckdb::idx_t kRows = 6;
    duckdb::Vector source(type, kRows);
    auto* values = duckdb::FlatVector::GetDataMutable<int64_t>(source);
    values[0] = 0;
    values[1] = -1;
    values[2] = past_range;
    values[3] = per_day;
    values[4] = -past_range;
    values[5] = 0;
    duckdb::FlatVector::SetNull(source, 5, true);

    duckdb::Vector target(duckdb::LogicalType::DATE, kRows);
    std::string error;
    ASSERT_FALSE(
      duckdb::VectorOperations::DefaultTryCast(source, target, kRows, &error));
    ASSERT_EQ(kMessage, error);
    const auto* dates = duckdb::FlatVector::GetData<duckdb::date_t>(target);
    ASSERT_FALSE(duckdb::FlatVector::IsNull(target, 0));
    ASSERT_EQ(0, dates[0].days);
    ASSERT_FALSE(duckdb::FlatVector::IsNull(target, 1));
    ASSERT_EQ(-1, dates[1].days);
    ASSERT_TRUE(duckdb::FlatVector::IsNull(target, 2));
    ASSERT_FALSE(duckdb::FlatVector::IsNull(target, 3));
    ASSERT_EQ(1, dates[3].days);
    ASSERT_TRUE(duckdb::FlatVector::IsNull(target, 4));
    ASSERT_TRUE(duckdb::FlatVector::IsNull(target, 5));

    duckdb::Vector thrown(duckdb::LogicalType::DATE, kRows);
    ASSERT_TRUE(message([&] {
                  duckdb::VectorOperations::DefaultCast(source, thrown, kRows);
                }).contains(kMessage));
  };
  check_column(duckdb::LogicalType::TIMESTAMP_MS, kMsPerDay, kMsPastRange);
  check_column(duckdb::LogicalType::TIMESTAMP_S, kSecPerDay, kSecPastRange);
}

TEST(checked_arithmetic_test,
     a_timestamp_changes_precision_or_names_the_failure) {
  constexpr int64_t kSec = 946684800;
  constexpr int64_t kMs = kSec * 1000;
  constexpr int64_t kUs = kMs * 1000;
  constexpr int64_t kNs = kUs * 1000;
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  constexpr std::string_view kMessage =
    "Could not convert Timestamp to higher precision.";
  const auto message = [](auto&& call) -> std::string {
    try {
      call();
    } catch (const duckdb::ConversionException& e) {
      return e.what();
    }
    return {};
  };
  using Us = duckdb::timestamp_t;
  using Ms = duckdb::timestamp_ms_t;
  using Ns = duckdb::timestamp_ns_t;
  using Sec = duckdb::timestamp_sec_t;

  ASSERT_EQ(kSec, (CastTimestamp<Us, Sec>(kUs)));
  ASSERT_EQ(kMs, (CastTimestamp<Us, Ms>(kUs)));
  ASSERT_EQ(kNs, (CastTimestamp<Us, Ns>(kUs)));
  ASSERT_TRUE(message([&] {
                CastTimestamp<Us, Ns>(kMax / 1000 + 1);
              }).contains(kMessage));

  ASSERT_EQ(kUs, (CastTimestamp<Ms, Us>(kMs)));
  ASSERT_TRUE(message([&] {
                CastTimestamp<Ms, Us>(kMax / 1000 + 1);
              }).contains(kMessage));
  ASSERT_EQ(kNs, (CastTimestamp<Ms, Ns>(kMs)));
  ASSERT_TRUE(message([&] {
                CastTimestamp<Ms, Ns>(kMax / 1000000 + 1);
              }).contains(kMessage));

  ASSERT_EQ(kUs, (CastTimestamp<Ns, Us>(kNs)));

  ASSERT_EQ(kMs, (CastTimestamp<Sec, Ms>(kSec)));
  ASSERT_TRUE(message([&] {
                CastTimestamp<Sec, Ms>(kMax / 1000 + 1);
              }).contains(kMessage));
  ASSERT_EQ(kUs, (CastTimestamp<Sec, Us>(kSec)));
  ASSERT_TRUE(message([&] {
                CastTimestamp<Sec, Us>(kMax / 1000000 + 1);
              }).contains(kMessage));
  ASSERT_EQ(kNs, (CastTimestamp<Sec, Ns>(kSec)));
  ASSERT_TRUE(message([&] {
                CastTimestamp<Sec, Ns>(kMax / 1000000000 + 1);
              }).contains(kMessage));

  const duckdb::string_t text{"2000-01-01 00:00:00"};
  ASSERT_EQ(
    kUs,
    (duckdb::Cast::Operation<duckdb::string_t, duckdb::timestamp_tz_t>(text))
      .value);
  ASSERT_EQ(
    kNs,
    (duckdb::Cast::Operation<duckdb::string_t, duckdb::timestamp_tz_ns_t>(text))
      .value);
}
