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

#pragma once

#include <cstdint>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/sort/key_columns.hpp"

namespace tests::sort {

using Row = std::vector<duckdb::Value>;

inline const duckdb::OrderModifiers kAscNullsLast{
  duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST};
inline const duckdb::OrderModifiers kAscNullsFirst{
  duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_FIRST};
inline const duckdb::OrderModifiers kDescNullsLast{
  duckdb::OrderType::DESCENDING, duckdb::OrderByNullType::NULLS_LAST};
inline const duckdb::OrderModifiers kDescNullsFirst{
  duckdb::OrderType::DESCENDING, duckdb::OrderByNullType::NULLS_FIRST};

struct Shape {
  std::string_view name;
  std::vector<duckdb::LogicalType> types;
  std::vector<duckdb::OrderModifiers> modifiers;
};

inline duckdb::Value RandomValue(const duckdb::LogicalType& type,
                                 std::mt19937_64& rng) {
  if (rng() % 8 == 0) {
    return duckdb::Value{type};
  }
  const auto v = static_cast<int64_t>(rng() % 50) - 25;
  switch (type.id()) {
    case duckdb::LogicalTypeId::BOOLEAN:
      return duckdb::Value::BOOLEAN(v > 0);
    case duckdb::LogicalTypeId::SMALLINT:
      return duckdb::Value::SMALLINT(static_cast<int16_t>(v));
    case duckdb::LogicalTypeId::INTEGER:
      return duckdb::Value::INTEGER(static_cast<int32_t>(v));
    case duckdb::LogicalTypeId::BIGINT:
      return duckdb::Value::BIGINT(v * 1'000'000'007);
    case duckdb::LogicalTypeId::HUGEINT:
      return duckdb::Value::HUGEINT(duckdb::hugeint_t{v});
    case duckdb::LogicalTypeId::DOUBLE:
      return duckdb::Value::DOUBLE(static_cast<double>(v) * 0.5);
    case duckdb::LogicalTypeId::INTERVAL: {
      const auto months = static_cast<int32_t>(rng() % 3);
      return duckdb::Value::INTERVAL(months,
                                     static_cast<int32_t>(v) - months * 30, 0);
    }
    case duckdb::LogicalTypeId::LIST: {
      std::vector<duckdb::Value> items;
      for (int64_t i = 0; i < (v + 25) % 4; ++i) {
        items.push_back(
          duckdb::Value::INTEGER(static_cast<int32_t>(rng() % 3)));
      }
      return duckdb::Value::LIST(duckdb::LogicalType::INTEGER, items);
    }
    default: {
      std::string value(rng() % 24, 'a');
      for (auto& c : value) {
        c = static_cast<char>('a' + rng() % 2);
      }
      return duckdb::Value{value};
    }
  }
}

inline int Compare(const Row& lhs, const Row& rhs, const Shape& shape) {
  for (size_t c = 0; c != lhs.size(); ++c) {
    const auto& l = lhs[c];
    const auto& r = rhs[c];
    const auto& modifiers = shape.modifiers[c];
    if (l.IsNull() || r.IsNull()) {
      if (l.IsNull() == r.IsNull()) {
        continue;
      }
      const bool nulls_first =
        modifiers.null_type == duckdb::OrderByNullType::NULLS_FIRST;
      return l.IsNull() == nulls_first ? -1 : 1;
    }
    const int cmp = l < r ? -1 : (r < l ? 1 : 0);
    if (cmp != 0) {
      return modifiers.order_type == duckdb::OrderType::DESCENDING ? -cmp : cmp;
    }
  }
  return 0;
}

inline std::vector<Shape> Shapes() {
  return {
    {"integer", {duckdb::LogicalType::INTEGER}, {kAscNullsLast}},
    {"boolean_smallint",
     {duckdb::LogicalType::BOOLEAN, duckdb::LogicalType::SMALLINT},
     {kDescNullsFirst, kAscNullsLast}},
    {"bigint", {duckdb::LogicalType::BIGINT}, {kDescNullsLast}},
    {"double_integer",
     {duckdb::LogicalType::DOUBLE, duckdb::LogicalType::INTEGER},
     {kAscNullsFirst, kDescNullsLast}},
    {"bigint_bigint",
     {duckdb::LogicalType::BIGINT, duckdb::LogicalType::BIGINT},
     {kAscNullsLast, kDescNullsFirst}},
    {"hugeint", {duckdb::LogicalType::HUGEINT}, {kDescNullsFirst}},
    {"interval_bigint",
     {duckdb::LogicalType::INTERVAL, duckdb::LogicalType::BIGINT},
     {kDescNullsLast, kAscNullsLast}},
    {"varchar", {duckdb::LogicalType::VARCHAR}, {kAscNullsLast}},
    {"varchar_bigint",
     {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BIGINT},
     {kDescNullsFirst, kAscNullsFirst}},
    {"bigint_list",
     {duckdb::LogicalType::BIGINT,
      duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER)},
     {kAscNullsFirst, kDescNullsLast}},
  };
}

inline std::vector<Row> RandomRows(const Shape& shape, size_t count,
                                   std::mt19937_64& rng) {
  std::vector<Row> rows(count);
  for (auto& row : rows) {
    for (const auto& type : shape.types) {
      row.push_back(RandomValue(type, rng));
    }
  }
  return rows;
}

}  // namespace tests::sort
