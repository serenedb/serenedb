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

#include <gtest/gtest.h>

#include <limits>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/types/value_operations.hpp"

namespace {

using duckdb::LogicalType;
using duckdb::Value;
using duckdb::ValueOperations;

void ExpectAscending(const std::vector<Value>& values) {
  for (size_t i = 0; i < values.size(); ++i) {
    for (size_t j = 0; j < values.size(); ++j) {
      const auto& left = values[i];
      const auto& right = values[j];
      EXPECT_EQ(ValueOperations::NotDistinctFrom(left, right), i == j)
        << i << " " << j;
      EXPECT_EQ(ValueOperations::DistinctFrom(left, right), i != j);
      EXPECT_EQ(ValueOperations::DistinctGreaterThan(left, right), i > j)
        << i << " " << j;
      EXPECT_EQ(ValueOperations::DistinctLessThan(left, right), i < j);
      if (left.IsNull() || right.IsNull()) {
        continue;
      }
      EXPECT_EQ(ValueOperations::Equals(left, right), i == j);
      EXPECT_EQ(ValueOperations::GreaterThan(left, right), i > j);
      EXPECT_EQ(ValueOperations::GreaterThanEquals(left, right), i >= j);
      EXPECT_EQ(ValueOperations::LessThan(left, right), i < j);
      EXPECT_EQ(ValueOperations::LessThanEquals(left, right), i <= j);
    }
  }
}

Value List(std::vector<Value> values) {
  return Value::LIST(LogicalType::INTEGER, std::move(values));
}

Value Pair(Value first, Value second) {
  return Value::STRUCT({{"a", std::move(first)}, {"b", std::move(second)}});
}

TEST(value_operations_test, numbers) {
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  ExpectAscending({Value::INTEGER(-3), Value::INTEGER(0), Value::INTEGER(7),
                   Value(LogicalType::INTEGER)});
  ExpectAscending({Value::DOUBLE(-kInfinity), Value::DOUBLE(0),
                   Value::DOUBLE(kInfinity),
                   Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()),
                   Value(LogicalType::DOUBLE)});
}

TEST(value_operations_test, strings) {
  ExpectAscending({Value(""), Value("a"), Value("ab"), Value("b"),
                   Value("\xC3\xA9"), Value(LogicalType::VARCHAR)});
}

TEST(value_operations_test, lists_and_structs) {
  const Value null(LogicalType::INTEGER);
  const auto one = Value::INTEGER(1);
  const auto two = Value::INTEGER(2);
  ExpectAscending({List({}), List({one}), List({one, one}), List({one, two}),
                   List({one, null}), List({two}), List({null}),
                   Value(LogicalType::LIST(LogicalType::INTEGER))});
  ExpectAscending({Pair(one, one), Pair(one, two), Pair(one, null),
                   Pair(two, one), Pair(null, one), Pair(null, null)});
}

TEST(value_operations_test, null_has_no_plain_order) {
  const Value null(LogicalType::INTEGER);
  EXPECT_ANY_THROW(ValueOperations::Equals(null, Value::INTEGER(1)));
  EXPECT_ANY_THROW(ValueOperations::GreaterThan(Value::INTEGER(1), null));
}

}  // namespace
