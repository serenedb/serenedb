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

#include <cmath>
#include <iresearch/common/enums/order_type.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/storage/table/row_group_reorderer.hpp>
#include <limits>
#include <optional>
#include <vector>

namespace duckdb {
namespace {

using Keys = RowGroupOrderKeys;

TEST(RowGroupOrderKeysTest, TheValueBehindAKeyIsTheNextOne) {
  constexpr double kInfinity = std::numeric_limits<double>::infinity();
  constexpr double kNan = std::numeric_limits<double>::quiet_NaN();
  constexpr double kLargest = std::numeric_limits<double>::max();
  constexpr double kSmallest = std::numeric_limits<double>::denorm_min();
  constexpr uint64_t kAllBits = std::numeric_limits<uint64_t>::max();
  struct Case {
    Value value;
    std::optional<Value> above;
    std::optional<Value> below;
  };
  const std::vector<Case> cases{
    {Value::TINYINT(0), Value::TINYINT(1), Value::TINYINT(-1)},
    {Value::TINYINT(127), std::nullopt, Value::TINYINT(126)},
    {Value::TINYINT(-128), Value::TINYINT(-127), std::nullopt},
    {Value::USMALLINT(255), Value::USMALLINT(256), Value::USMALLINT(254)},
    {Value::INTEGER(-1), Value::INTEGER(0), Value::INTEGER(-2)},
    {Value::BIGINT(255), Value::BIGINT(256), Value::BIGINT(254)},
    {Value::BIGINT(std::numeric_limits<int64_t>::max()), std::nullopt,
     Value::BIGINT(std::numeric_limits<int64_t>::max() - 1)},
    {Value::UBIGINT(0), Value::UBIGINT(1), std::nullopt},
    {Value::UBIGINT(kAllBits), std::nullopt, Value::UBIGINT(kAllBits - 1)},
    {Value::UHUGEINT(NumericLimits<uhugeint_t>::Maximum()), std::nullopt,
     Value::UHUGEINT(NumericLimits<uhugeint_t>::Maximum() - 1)},
    {Value::HUGEINT(hugeint_t{0, std::numeric_limits<uint64_t>::max()}),
     Value::HUGEINT(hugeint_t{1, 0}),
     Value::HUGEINT(hugeint_t{0, std::numeric_limits<uint64_t>::max() - 1})},
    {Value::DECIMAL(int64_t{-100}, 12, 2), Value::DECIMAL(int64_t{-99}, 12, 2),
     Value::DECIMAL(int64_t{-101}, 12, 2)},
    {Value::DATE(date_t{10}), Value::DATE(date_t{11}), Value::DATE(date_t{9})},
    {Value::TIMESTAMP(timestamp_t{0}), Value::TIMESTAMP(timestamp_t{1}),
     Value::TIMESTAMP(timestamp_t{-1})},
    {Value::DOUBLE(1), Value::DOUBLE(std::nextafter(1.0, kInfinity)),
     Value::DOUBLE(std::nextafter(1.0, -kInfinity))},
    {Value::DOUBLE(-0.0), Value::DOUBLE(kSmallest), Value::DOUBLE(-kSmallest)},
    {Value::DOUBLE(kLargest), Value::DOUBLE(kInfinity),
     Value::DOUBLE(std::nextafter(kLargest, 0.0))},
    {Value::DOUBLE(kInfinity), Value::DOUBLE(kNan), Value::DOUBLE(kLargest)},
    {Value::DOUBLE(kNan), std::nullopt, Value::DOUBLE(kInfinity)},
    {Value::DOUBLE(-kInfinity), Value::DOUBLE(-kLargest), std::nullopt},
    {Value::FLOAT(1.5F),
     Value::FLOAT(std::nextafter(1.5F, std::numeric_limits<float>::max())),
     Value::FLOAT(std::nextafter(1.5F, 0.0F))},
  };
  for (const auto& [value, above, below] : cases) {
    const auto& type = value.type();
    SCOPED_TRACE(type.ToString() + " " + value.ToString());
    ASSERT_TRUE(Keys::HoldValuesOf(type));
    for (const auto order : {OrderType::ASCENDING, OrderType::DESCENDING}) {
      for (const auto nulls :
           {OrderByNullType::NULLS_FIRST, OrderByNullType::NULLS_LAST}) {
        const auto key = Keys::Get(value, order, nulls);
        EXPECT_TRUE(Value::NotDistinctFrom(
          value, Keys::ValueOf(key, type, order, nulls)));
        const auto behind = Keys::ValueBehind(key, type, order, nulls);
        const auto& next = order == OrderType::ASCENDING ? above : below;
        EXPECT_EQ(!next, behind.IsNull());
        if (next) {
          EXPECT_TRUE(Value::NotDistinctFrom(*next, behind))
            << behind.ToString();
          EXPECT_LT(key, Keys::Get(behind, order, nulls));
        }
      }
    }
  }
}

}  // namespace
}  // namespace duckdb
