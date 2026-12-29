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

#include <span>
#include <string>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/types/variant/shredding.hpp"
#include "iresearch/types/variant/shredding_stats.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/vector/flat.hpp"

namespace {

using namespace duckdb;

std::string ShreddedRoundTrip(std::span<const Value> values,
                              bool force_partial) {
  const auto count = values.size();
  Vector input{LogicalType::VARIANT(), count};
  for (size_t i = 0; i < count; ++i) {
    input.SetValue(i, values[i].DefaultCastAs(LogicalType::VARIANT()));
  }
  FlatVector::SetSize(input, count_t{count});

  VariantShreddingStats stats;
  stats.Update(input, count);
  const auto type = stats.GetShreddedType(force_partial);
  if (StructType::GetChildCount(type) != 2) {
    return "";
  }
  Vector shredded{type, count};
  VariantShredding::ShredVariantData(input, shredded, count);
  Vector output{LogicalType::VARIANT(), count};
  VariantUtils::UnshredVariantData(shredded, output, count);
  for (size_t i = 0; i < count; ++i) {
    EXPECT_EQ(output.GetValue(i).ToSQLString(),
              input.GetValue(i).ToSQLString());
  }
  return StructType::GetChildType(type, 1).ToString();
}

TEST(VariantShreddingStats, Types) {
  const Value null{LogicalType::VARIANT()};
  const auto type_of = [](const std::vector<Value>& values) {
    ShreddedRoundTrip(values, true);
    return ShreddedRoundTrip(values, false);
  };

  EXPECT_EQ(type_of({Value{true}, null, Value{false}, Value{false}}),
            "BOOLEAN");
  EXPECT_EQ(type_of({Value{1}, null, Value{2}}), "INTEGER");
  EXPECT_EQ(type_of({null, null}), "INTEGER");
  EXPECT_EQ(type_of({Value{true}, Value{false}, Value{"a"}, Value{"b"},
                     Value{"text that is not inlined"}, Value{true}}),
            "STRUCT(typed_value BOOLEAN, untyped_value_index UINTEGER)");
  EXPECT_EQ(type_of({Value::DECIMAL(int64_t{5}, 9, 2),
                     Value::DECIMAL(int64_t{7}, 9, 2)}),
            "DECIMAL(9,2)");
  EXPECT_EQ(type_of({Value::DECIMAL(int64_t{5}, 9, 2), null,
                     Value::DECIMAL(int64_t{7}, 9, 3)}),
            "");
  EXPECT_EQ(
    type_of({Value::LIST(LogicalType::BOOLEAN, {Value{true}, Value{false}}),
             Value::LIST(LogicalType::BOOLEAN, std::vector<Value>{})}),
    "STRUCT(typed_value BOOLEAN[])");
  EXPECT_EQ(
    type_of({Value::STRUCT({{"b", Value{true}}, {"a", Value{1}}}),
             Value::STRUCT({{"a", Value{2}}, {"b", Value{false}}}),
             Value::STRUCT({{"a", Value{3}}, {"c", Value{"x"}}})}),
    "STRUCT(typed_value STRUCT(a INTEGER, b STRUCT(typed_value BOOLEAN, "
    "untyped_value_index UINTEGER), c STRUCT(typed_value VARCHAR, "
    "untyped_value_index UINTEGER)), untyped_value_index UINTEGER)");
}

}  // namespace
