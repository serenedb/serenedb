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

#include <iresearch/common/limits.hpp>
#include <iresearch/common/operator/add.hpp>
#include <iresearch/common/operator/multiply.hpp>
#include <iresearch/common/operator/subtract.hpp>
#include <iresearch/common/types/date.hpp>
#include <iresearch/common/types/hugeint.hpp>
#include <iresearch/common/types/uhugeint.hpp>
#include <limits>
#include <random>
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
