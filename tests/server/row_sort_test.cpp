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
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/sorting/row_sort.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/value.hpp>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace {

using Row = std::vector<duckdb::Value>;

const duckdb::OrderModifiers kAscNullsLast{duckdb::OrderType::ASCENDING,
                                           duckdb::OrderByNullType::NULLS_LAST};
const duckdb::OrderModifiers kAscNullsFirst{
  duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_FIRST};
const duckdb::OrderModifiers kDescNullsLast{
  duckdb::OrderType::DESCENDING, duckdb::OrderByNullType::NULLS_LAST};
const duckdb::OrderModifiers kDescNullsFirst{
  duckdb::OrderType::DESCENDING, duckdb::OrderByNullType::NULLS_FIRST};

struct Shape {
  std::string_view name;
  duckdb::vector<duckdb::LogicalType> types;
  duckdb::vector<duckdb::OrderModifiers> modifiers;
};

duckdb::Value RandomValue(const duckdb::LogicalType& type,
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
    default: {
      std::string value(rng() % 24, 'a');
      for (auto& c : value) {
        c = static_cast<char>('a' + rng() % 2);
      }
      return duckdb::Value{value};
    }
  }
}

int Compare(const Row& lhs, const Row& rhs, const Shape& shape) {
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

std::vector<Shape> Shapes() {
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
    {"varchar", {duckdb::LogicalType::VARCHAR}, {kAscNullsLast}},
    {"varchar_bigint",
     {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BIGINT},
     {kDescNullsFirst, kAscNullsFirst}},
  };
}

std::vector<Row> RandomRows(const Shape& shape, size_t count,
                            std::mt19937_64& rng) {
  std::vector<Row> rows(count);
  for (auto& row : rows) {
    for (const auto& type : shape.types) {
      row.push_back(RandomValue(type, rng));
    }
  }
  return rows;
}

void AppendRows(duckdb::RowSort& sort, const Shape& shape,
                std::span<const Row> rows) {
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(), shape.types);
  for (size_t first = 0; first < rows.size(); first += STANDARD_VECTOR_SIZE) {
    const auto n = std::min<size_t>(STANDARD_VECTOR_SIZE, rows.size() - first);
    chunk.Reset();
    for (size_t c = 0; c != shape.types.size(); ++c) {
      for (size_t r = 0; r != n; ++r) {
        chunk.data[c].Append(rows[first + r][c]);
      }
    }
    chunk.CheckCardinality(n);
    sort.Append(chunk);
  }
}

void ExpectOrdered(std::span<const duckdb::sel_t> order,
                   std::span<const Row> rows, const Shape& shape) {
  std::vector<duckdb::sel_t> seen{order.begin(), order.end()};
  absl::c_sort(seen);
  for (size_t i = 0; i != rows.size(); ++i) {
    ASSERT_EQ(seen[i], i);
  }
  for (size_t i = 1; i != rows.size(); ++i) {
    ASSERT_LE(Compare(rows[order[i - 1]], rows[order[i]], shape), 0)
      << "at " << i;
  }
}

TEST(RowSortTest, OrdersRowsByEveryKeyLayout) {
  constexpr size_t kRows = 2 * STANDARD_VECTOR_SIZE + 904;
  std::mt19937_64 rng{42};
  for (const auto& shape : Shapes()) {
    SCOPED_TRACE(shape.name);
    const auto rows = RandomRows(shape, kRows, rng);
    duckdb::RowSort sort{shape.types, shape.modifiers, kRows};
    AppendRows(sort, shape, rows);
    std::vector<duckdb::sel_t> order(kRows);
    sort.Sort(order);
    ExpectOrdered(order, rows, shape);
  }
}

TEST(RowSortTest, OneAppendOfSeveralVectorsOrdersEveryRow) {
  constexpr size_t kRows = 2 * STANDARD_VECTOR_SIZE + 904;
  std::mt19937_64 rng{44};
  for (const auto& shape : Shapes()) {
    SCOPED_TRACE(shape.name);
    const auto rows = RandomRows(shape, kRows, rng);
    duckdb::DataChunk chunk;
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(), shape.types,
                     kRows);
    for (size_t c = 0; c != shape.types.size(); ++c) {
      for (const auto& row : rows) {
        chunk.data[c].Append(row[c]);
      }
    }
    chunk.CheckCardinality(kRows);
    duckdb::RowSort sort{shape.types, shape.modifiers, kRows};
    sort.Append(chunk);
    std::vector<duckdb::sel_t> order(kRows);
    sort.Sort(order);
    ExpectOrdered(order, rows, shape);
  }
}

TEST(RowSortTest, MergedRunsOrderRowsByEveryKeyLayout) {
  constexpr size_t kRunRows[] = {1, 3000, STANDARD_VECTOR_SIZE, 517, 6000};
  constexpr size_t kMergeRows = 777;
  std::mt19937_64 rng{43};
  for (const auto& shape : Shapes()) {
    SCOPED_TRACE(shape.name);
    size_t total = 0;
    for (const auto run : kRunRows) {
      total += run;
    }
    const auto rows = RandomRows(shape, total, rng);
    duckdb::RowSort sort{shape.types, shape.modifiers, total};
    for (size_t first = 0; const auto run : kRunRows) {
      AppendRows(sort, shape, std::span{rows}.subspan(first, run));
      sort.SortRun();
      sort.SortRun();
      first += run;
    }
    std::vector<duckdb::sel_t> order(total);
    for (size_t merged = 0; merged != total;) {
      const auto want = std::min(kMergeRows, total - merged);
      ASSERT_EQ(want, sort.MergeRuns(std::span{order}.subspan(merged, want)));
      merged += want;
    }
    std::vector<duckdb::sel_t> rest(kMergeRows);
    EXPECT_EQ(0, sort.MergeRuns(rest));
    ExpectOrdered(order, rows, shape);
  }
}

TEST(RowSortTest, NoRowsMergeIntoNothing) {
  const auto shape = Shapes().front();
  duckdb::RowSort sort{shape.types, shape.modifiers, 4};
  sort.SortRun();
  std::vector<duckdb::sel_t> order(4);
  EXPECT_EQ(0, sort.MergeRuns(order));
  sort.Sort({});
}

}  // namespace
