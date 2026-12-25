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
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/sorting/key_columns.hpp>
#include <iresearch/common/sorting/row_order_check.hpp>
#include <iresearch/common/sorting/sorted_runs.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/value.hpp>
#include <numeric>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace {

using Row = std::vector<duckdb::Value>;

constexpr auto kOwnsText = irs::KeyColumns::TextOwner::Columns;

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
  std::vector<duckdb::LogicalType> types;
  std::vector<duckdb::OrderModifiers> modifiers;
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

void AppendRows(irs::KeyColumns& keys, const Shape& shape,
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
    keys.Append(chunk);
  }
}

void ExpectOrdered(std::span<const uint32_t> order, std::span<const Row> rows,
                   const Shape& shape) {
  std::vector<uint32_t> seen{order.begin(), order.end()};
  absl::c_sort(seen);
  for (size_t i = 0; i != rows.size(); ++i) {
    ASSERT_EQ(seen[i], i);
  }
  for (size_t i = 1; i != rows.size(); ++i) {
    ASSERT_LE(Compare(rows[order[i - 1]], rows[order[i]], shape), 0)
      << "at " << i;
  }
}

TEST(KeyColumnsTest, OrdersRowsByEveryKindOfKey) {
  constexpr size_t kRows = 2 * STANDARD_VECTOR_SIZE + 904;
  std::mt19937_64 rng{42};
  for (const auto& shape : Shapes()) {
    for (const size_t capacity : {size_t{0}, kRows}) {
      SCOPED_TRACE(shape.name);
      const auto rows = RandomRows(shape, kRows, rng);
      irs::KeyColumns keys{shape.types, shape.modifiers, capacity, kOwnsText};
      AppendRows(keys, shape, rows);
      std::vector<uint32_t> order(kRows);
      irs::KeyColumns::Sorter{keys}.Sort(0, kRows, order.data());
      ExpectOrdered(order, rows, shape);
    }
  }
}

TEST(KeyColumnsTest, NullsOfDifferentChunksAreEqual) {
  constexpr size_t kChunks = 4;
  const Shape shape{
    "bigint_bigint",
    {duckdb::LogicalType::BIGINT, duckdb::LogicalType::BIGINT},
    {kAscNullsLast, kAscNullsLast},
  };
  std::mt19937_64 rng{44};
  std::vector<Row> rows;
  for (size_t chunk = 0; chunk != kChunks; ++chunk) {
    for (size_t row = 0; row != STANDARD_VECTOR_SIZE; ++row) {
      const auto value = static_cast<int64_t>((kChunks - chunk) * 1000);
      rows.push_back({
        rng() % 2 == 0 ? duckdb::Value{duckdb::LogicalType::BIGINT}
                       : duckdb::Value::BIGINT(value),
        duckdb::Value::BIGINT(static_cast<int64_t>(rng() % 100)),
      });
    }
  }
  irs::KeyColumns keys{shape.types, shape.modifiers, 0, kOwnsText};
  AppendRows(keys, shape, rows);
  std::vector<uint32_t> order(rows.size());
  irs::KeyColumns::Sorter{keys}.Sort(0, rows.size(), order.data());
  ExpectOrdered(order, rows, shape);
}

TEST(KeyColumnsTest, AKeyTakesOneByteMoreThanItsValue) {
  for (const auto id :
       {duckdb::LogicalTypeId::BOOLEAN, duckdb::LogicalTypeId::TINYINT,
        duckdb::LogicalTypeId::USMALLINT, duckdb::LogicalTypeId::SMALLINT,
        duckdb::LogicalTypeId::DATE, duckdb::LogicalTypeId::FLOAT,
        duckdb::LogicalTypeId::BIGINT, duckdb::LogicalTypeId::TIMESTAMP,
        duckdb::LogicalTypeId::HUGEINT, duckdb::LogicalTypeId::INTERVAL,
        duckdb::LogicalTypeId::VARCHAR}) {
    const duckdb::LogicalType type{id};
    EXPECT_EQ(duckdb::GetTypeIdSize(type.InternalType()) + 1,
              irs::KeyColumns::ColumnBytes(type))
      << type.ToString();
  }
}

TEST(KeyColumnsTest, RoomForKeysGrowsRarely) {
  constexpr size_t kChunks = 100;
  constexpr size_t kMostPlaces = 16;
  const Shape shape{"bigint", {duckdb::LogicalType::BIGINT}, {kAscNullsLast}};
  std::vector<Row> rows;
  for (int64_t i = 0; i != 64; ++i) {
    rows.push_back({duckdb::Value::BIGINT(i)});
  }
  irs::KeyColumns keys{shape.types, shape.modifiers, 0, kOwnsText};
  absl::flat_hash_set<const void*> places;
  for (size_t i = 0; i != kChunks; ++i) {
    keys.MakeRoom(keys.Rows() + rows.size());
    places.insert(keys.KeyParts()[0].source.words);
    AppendRows(keys, shape, rows);
    EXPECT_TRUE(places.contains(keys.KeyParts()[0].source.words));
  }
  EXPECT_GE(kMostPlaces, places.size());
}

TEST(KeyColumnsTest, KeysOfOnlyNullsHaveNoNullPart) {
  const Shape shape{
    "bigint_bigint",
    {duckdb::LogicalType::BIGINT, duckdb::LogicalType::BIGINT},
    {kAscNullsLast, kDescNullsFirst},
  };
  std::vector<Row> rows;
  for (int64_t i = 0; i != 100; ++i) {
    rows.push_back({duckdb::Value{duckdb::LogicalType::BIGINT},
                    duckdb::Value::BIGINT(i * 7 % 100)});
  }
  rows.push_back({duckdb::Value::BIGINT(1), duckdb::Value::BIGINT(1)});
  irs::KeyColumns keys{shape.types, shape.modifiers, 0, kOwnsText};
  std::vector<uint32_t> order(rows.size());
  const auto check = [&](std::span<const Row> added, size_t parts) {
    AppendRows(keys, shape, added);
    EXPECT_EQ(parts, keys.KeyParts().size());
    const size_t size = keys.Rows();
    irs::KeyColumns::Sorter{keys}.Sort(0, size, order.data());
    ExpectOrdered(std::span{order}.first(size), std::span{rows}.first(size),
                  shape);
  };
  check(std::span{rows}.first(100), 2);
  check(std::span{rows}.last(1), 3);
}

TEST(KeyColumnsTest, TellsWhetherRowsWereInOrder) {
  const Shape shape{"bigint", {duckdb::LogicalType::BIGINT}, {kAscNullsLast}};
  std::vector<Row> rows;
  for (int64_t i = 0; i != 5000; ++i) {
    rows.push_back({duckdb::Value::BIGINT(i / 3)});
  }
  irs::KeyColumns keys{shape.types, shape.modifiers, rows.size(), kOwnsText};
  AppendRows(keys, shape, rows);
  std::vector<uint32_t> order(rows.size());
  EXPECT_TRUE(irs::KeyColumns::Sorter{keys}.Sort(0, rows.size(), order.data()));
  ExpectOrdered(order, rows, shape);
  keys.Clear();
  std::swap(rows.front(), rows.back());
  AppendRows(keys, shape, rows);
  EXPECT_FALSE(
    irs::KeyColumns::Sorter{keys}.Sort(0, rows.size(), order.data()));
  ExpectOrdered(order, rows, shape);
}

TEST(KeyColumnsTest, DroppedRowsLeaveTheirRanges) {
  constexpr size_t kChunks = 4;
  std::mt19937_64 rng{45};
  for (const auto& shape : Shapes()) {
    SCOPED_TRACE(shape.name);
    irs::KeyColumns kept{shape.types, shape.modifiers, 0, kOwnsText};
    irs::KeyColumns dropped{shape.types, shape.modifiers, 0, kOwnsText};
    for (size_t chunk = 0; chunk != kChunks; ++chunk) {
      const auto rows = RandomRows(shape, STANDARD_VECTOR_SIZE, rng);
      AppendRows(kept, shape, rows);
      AppendRows(dropped, shape, rows);
      dropped.DropRows();
      ASSERT_EQ(0, dropped.Rows());
    }
    const auto expected = kept.Ranges();
    const auto found = dropped.Ranges();
    ASSERT_EQ(expected.size(), found.size());
    for (size_t key = 0; key != expected.size(); ++key) {
      EXPECT_EQ(expected[key].has_null, found[key].has_null);
      EXPECT_EQ(expected[key].shared.has_text, found[key].shared.has_text);
      EXPECT_EQ(expected[key].shared.bytes, found[key].shared.bytes);
      for (size_t part = 0; part != expected[key].words.size(); ++part) {
        EXPECT_EQ(expected[key].words[part].least,
                  found[key].words[part].least);
        EXPECT_EQ(expected[key].words[part].most, found[key].words[part].most);
        EXPECT_EQ(expected[key].words[part].varying,
                  found[key].words[part].varying);
      }
    }
  }
}

TEST(RowOrderCheckTest, CountsTheStepsBetweenNeighbours) {
  std::mt19937_64 rng{47};
  for (const auto& shape : Shapes()) {
    std::vector<duckdb::column_t> columns(shape.types.size());
    absl::c_iota(columns, duckdb::column_t{0});
    for (size_t partition_keys = 0; partition_keys <= columns.size();
         ++partition_keys) {
      SCOPED_TRACE(
        absl::StrCat(shape.name, ", partition keys ", partition_keys));
      duckdb::RowOrderCheck check{shape.types, shape.modifiers, columns,
                                  partition_keys};
      const Shape partition{
        shape.name,
        {shape.types.begin(), shape.types.begin() + partition_keys},
        {shape.modifiers.begin(), shape.modifiers.begin() + partition_keys}};
      for (const size_t count :
           std::initializer_list<size_t>{1, 2, 700, STANDARD_VECTOR_SIZE}) {
        auto rows = RandomRows(shape, count, rng);
        for (size_t i = 1; i < count; i += 1 + rng() % 5) {
          rows[i] = rows[i - 1];
        }
        duckdb::DataChunk chunk;
        chunk.Initialize(duckdb::Allocator::DefaultAllocator(), shape.types);
        for (size_t c = 0; c != shape.types.size(); ++c) {
          for (const Row& row : rows) {
            chunk.data[c].Append(row[c]);
          }
        }
        chunk.CheckCardinality(count);
        check.Compare(chunk);
        duckdb::RowOrderCheck::Steps partitions;
        duckdb::RowOrderCheck::Steps orders;
        for (size_t i = 1; i < count; ++i) {
          const Row before{rows[i - 1].begin(),
                           rows[i - 1].begin() + partition_keys};
          const Row after{rows[i].begin(), rows[i].begin() + partition_keys};
          const int by_partition = Compare(before, after, partition);
          const int by_all = Compare(rows[i - 1], rows[i], shape);
          partitions.up += by_partition < 0;
          partitions.down += by_partition > 0;
          orders.up += by_partition == 0 && by_all < 0;
          orders.down += by_partition == 0 && by_all > 0;
          ASSERT_EQ(by_all == 0, check.IsPeer(i)) << i;
        }
        EXPECT_EQ(partitions.up, check.Partitions().up);
        EXPECT_EQ(partitions.down, check.Partitions().down);
        EXPECT_EQ(orders.up, check.Orders().up);
        EXPECT_EQ(orders.down, check.Orders().down);
      }
    }
  }
}

TEST(SortedRunsTest, MergedRunsOrderRowsByEveryKindOfKey) {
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
    irs::KeyColumns keys{shape.types, shape.modifiers, total, kOwnsText};
    irs::SortedRuns runs{keys, total};
    for (size_t first = 0; const auto run : kRunRows) {
      AppendRows(keys, shape, std::span{rows}.subspan(first, run));
      runs.SortRun();
      runs.SortRun();
      first += run;
    }
    std::vector<uint32_t> order(total);
    for (size_t merged = 0; merged != total;) {
      const auto want = std::min(kMergeRows, total - merged);
      ASSERT_EQ(want, runs.Merge(std::span{order}.subspan(merged, want)));
      merged += want;
    }
    std::vector<uint32_t> rest(kMergeRows);
    EXPECT_EQ(0, runs.Merge(rest));
    ExpectOrdered(order, rows, shape);
  }
}

TEST(SortTextsTest, TextsAreSortedInPlace) {
  std::mt19937_64 rng{44};
  constexpr size_t kAtOnce = size_t{1} << 20;
  for (const size_t n : {size_t{0}, size_t{1}, size_t{2}, size_t{5000},
                         kAtOnce + 1, 2 * kAtOnce + 7}) {
    SCOPED_TRACE(n);
    const std::string_view start = n == 5000 ? "a start of all texts, " : "";
    std::vector<std::string> bytes(n);
    for (auto& text : bytes) {
      text = absl::StrCat(start, rng() % (2 * n));
    }
    std::vector<duckdb::string_t> texts(bytes.begin(), bytes.end());
    irs::SortTextsInPlace(texts);
    absl::c_sort(bytes);
    ASSERT_TRUE(absl::c_equal(
      texts, bytes,
      [](const auto& lhs, const auto& rhs) { return lhs.AsView() == rhs; }));
    irs::SortTextsInPlace(texts);
    ASSERT_TRUE(absl::c_is_sorted(texts));
  }
}

TEST(SortedRunsTest, NoRowsMergeIntoNothing) {
  const auto shape = Shapes().front();
  irs::KeyColumns keys{shape.types, shape.modifiers, 4, kOwnsText};
  irs::SortedRuns runs{keys, 4};
  runs.SortRun();
  std::vector<uint32_t> order(4);
  EXPECT_EQ(0, runs.Merge(order));
  EXPECT_TRUE(irs::KeyColumns::Sorter{keys}.Sort(0, 0, order.data()));
}

}  // namespace
