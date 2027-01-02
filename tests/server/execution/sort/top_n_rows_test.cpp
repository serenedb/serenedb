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
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <iterator>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "server/execution/sort/key_boundary.hpp"
#include "server/execution/sort/keyed_rows.hpp"
#include "server/execution/sort/known_rows.hpp"
#include "server/execution/sort/top_n_rows.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/result_modifier.hpp"

namespace {

using duckdb::LogicalType;
using duckdb::Value;
using Rng = std::mt19937_64;

constexpr size_t kNumber = 1;
constexpr size_t kText = 2;
constexpr size_t kSpan = 3;
constexpr size_t kList = 4;

const std::vector<LogicalType> kTypes{
  LogicalType::UBIGINT, LogicalType::BIGINT, LogicalType::VARCHAR,
  LogicalType::INTERVAL, LogicalType::LIST(LogicalType::INTEGER)};

struct Order {
  size_t column;
  duckdb::OrderType type = duckdb::OrderType::ASCENDING;
  duckdb::OrderByNullType nulls = duckdb::OrderByNullType::NULLS_LAST;
};

struct Table {
  std::vector<std::unique_ptr<duckdb::DataChunk>> chunks;
  size_t rows = 0;
};

Value RandomValue(size_t column, Rng& rng, uint64_t distinct) {
  if (rng() % 13 == 0) {
    return Value{kTypes[column]};
  }
  const auto draw = static_cast<int64_t>(rng() % distinct);
  switch (column) {
    case kNumber:
      return Value::BIGINT(draw - 100);
    case kText:
      return Value{absl::StrCat(draw % 3 == 0 ? "a shared start " : "", draw)};
    case kSpan: {
      const auto months = static_cast<int32_t>(rng() % 2);
      return Value::INTERVAL(months,
                             static_cast<int32_t>(draw % 500) - 30 * months, 0);
    }
    default:
      return Value::LIST(LogicalType::INTEGER,
                         {Value::INTEGER(static_cast<int32_t>(draw % 7)),
                          Value::INTEGER(static_cast<int32_t>(draw % 1000))});
  }
}

Table MakeTable(size_t rows, uint64_t distinct, Rng& rng) {
  Table table{.chunks = {}, .rows = rows};
  for (size_t begin = 0; begin < rows; begin += STANDARD_VECTOR_SIZE) {
    const size_t count = std::min<size_t>(rows - begin, STANDARD_VECTOR_SIZE);
    auto chunk = std::make_unique<duckdb::DataChunk>();
    chunk->Initialize(duckdb::Allocator::DefaultAllocator(), kTypes);
    for (size_t row = 0; row != count; ++row) {
      chunk->data[0].SetValue(row, Value::UBIGINT(begin + row));
      for (size_t i = 1; i != kTypes.size(); ++i) {
        chunk->data[i].SetValue(row, RandomValue(i, rng, distinct));
      }
    }
    chunk->SetChildCardinality(count);
    table.chunks.push_back(std::move(chunk));
  }
  return table;
}

class TopN {
 public:
  TopN(const std::vector<Order>& orders, size_t limit)
    : _orders{orders},
      _columns{NodesOf(orders), kTypes, AllColumns(),
               irs::KeyedRows::Texts::Whole},
      _boundary{_columns.OrderTypes()[0], _columns.OrderModifiers()[0],
                nullptr},
      _known{limit, _boundary} {}

  void Add(const Table& table, size_t worker, size_t workers,
           size_t query_threads) {
    auto& allocator = duckdb::Allocator::DefaultAllocator();
    auto top = std::make_unique<irs::TopNRows>(
      allocator, _columns, irs::TopNRows::Texts::Copied, query_threads, _known);
    duckdb::SortKeyBoundaryFilter filter{allocator, _columns.OrderTypes(),
                                         _columns.OrderModifiers()};
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    for (size_t i = worker; i < table.chunks.size(); i += workers) {
      duckdb::DataChunk rows;
      rows.InitializeEmpty(kTypes);
      rows.Reference(*table.chunks[i]);
      auto keys = OrdersOf(rows);
      if (filter.Slice(_boundary, *keys, rows, sel)) {
        top->Add(rows, *keys);
      }
    }
    _merge.Add(std::move(top));
  }

  size_t CountBounds(const Table& table, size_t dropped_beside) {
    size_t bounds = 0;
    irs::Published<std::string>::Reader bound;
    irs::TopNRows top{duckdb::Allocator::DefaultAllocator(), _columns,
                      irs::TopNRows::Texts::Copied, 1, _known};
    for (const auto& chunk : table.chunks) {
      top.CountDropped(dropped_beside);
      top.Add(*chunk, *OrdersOf(*chunk));
      bounds += bound.Refresh(_boundary.Key());
    }
    return bounds;
  }

  std::optional<std::string> PublishCutOf(const Table& table) {
    const auto before = _boundary.Key().Newest();
    irs::TopNRows top{duckdb::Allocator::DefaultAllocator(), _columns,
                      irs::TopNRows::Texts::Copied, 1, _known};
    for (const auto& chunk : table.chunks) {
      top.Add(*chunk, *OrdersOf(*chunk));
    }
    top.Cut();
    EXPECT_EQ(before, _boundary.Key().Newest());
    EXPECT_FALSE(top.AreBestIn(_boundary));
    top.PublishCut();
    return _boundary.Key().Newest();
  }

  std::vector<uint64_t> Take() {
    const auto top = _merge.Take();
    const auto order = top->Sort();
    const auto* const ids = duckdb::FlatVector::GetData<uint64_t>(
      top->Rows().data[_columns.Output()[0]]);
    std::vector<uint64_t> rows;
    rows.reserve(order.size());
    for (const auto row : order) {
      rows.push_back(ids[row]);
    }
    return rows;
  }

  const irs::KeyedRows& Columns() const { return _columns; }

  std::unique_ptr<duckdb::DataChunk> Batch(const Table& table) const {
    auto batch = std::make_unique<duckdb::DataChunk>();
    _columns.Initialize(duckdb::Allocator::DefaultAllocator(), *batch);
    const auto& rows = *table.chunks.front();
    _columns.Fill(rows, *OrdersOf(rows), *batch);
    return batch;
  }

  std::vector<std::string> KeysOf(const Table& table) const {
    std::vector<std::string> keys;
    keys.reserve(table.rows);
    for (const auto& chunk : table.chunks) {
      auto orders = OrdersOf(*chunk);
      duckdb::Vector encoded{LogicalType::BLOB, chunk->size()};
      duckdb::CreateSortKeyHelpers::CreateSortKey(
        *orders, _columns.OrderModifiers(), encoded);
      const auto* const data =
        duckdb::FlatVector::GetData<duckdb::string_t>(encoded);
      for (size_t row = 0; row != chunk->size(); ++row) {
        keys.push_back(data[row].GetString());
      }
    }
    return keys;
  }

 private:
  static std::vector<duckdb::BoundOrderByNode> NodesOf(
    const std::vector<Order>& orders) {
    std::vector<duckdb::BoundOrderByNode> nodes;
    for (const auto& order : orders) {
      nodes.emplace_back(order.type, order.nulls,
                         std::make_unique<duckdb::BoundReferenceExpression>(
                           kTypes[order.column], order.column));
    }
    return nodes;
  }

  static std::vector<duckdb::idx_t> AllColumns() {
    std::vector<duckdb::idx_t> columns(kTypes.size());
    absl::c_iota(columns, 0);
    return columns;
  }

  std::unique_ptr<duckdb::DataChunk> OrdersOf(
    const duckdb::DataChunk& rows) const {
    auto keys = std::make_unique<duckdb::DataChunk>();
    keys->InitializeEmpty(_columns.OrderTypes());
    for (size_t i = 0; i != _orders.size(); ++i) {
      keys->data[i].Reference(rows.data[_orders[i].column]);
    }
    keys->SetChildCardinality(rows.size());
    return keys;
  }

  const std::vector<Order> _orders;
  const irs::KeyedRows _columns;
  duckdb::SortKeyBoundary _boundary;
  irs::KnownRows _known;
  irs::TopNMerge _merge;
};

void OnThreads(size_t threads, const auto& work) {
  std::vector<std::thread> workers;
  for (size_t i = 0; i != threads; ++i) {
    workers.emplace_back([&, i] { work(i); });
  }
  absl::c_for_each(workers, [](std::thread& worker) { worker.join(); });
}

void CheckRows(const Table& table, size_t limit, TopN& top) {
  const auto rows = top.Take();
  const auto keys = top.KeysOf(table);
  auto wanted = keys;
  absl::c_sort(wanted);
  wanted.resize(std::min(limit, table.rows));
  ASSERT_EQ(wanted.size(), rows.size());
  for (size_t i = 0; i != rows.size(); ++i) {
    ASSERT_EQ(wanted[i], keys[rows[i]]) << i;
  }
  auto distinct = rows;
  absl::c_sort(distinct);
  EXPECT_EQ(distinct.end(), std::ranges::unique(distinct).begin());
}

void CheckTopN(const Table& table, const std::vector<Order>& orders,
               size_t limit, size_t threads) {
  SCOPED_TRACE(absl::StrCat("limit ", limit, ", threads ", threads,
                            ", first order ", orders[0].column));
  TopN top{orders, limit};
  OnThreads(threads,
            [&](size_t worker) { top.Add(table, worker, threads, threads); });
  CheckRows(table, limit, top);
}

duckdb::SortKeyBoundary AscendingBoundary() {
  return {LogicalType::BIGINT,
          {duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST},
          nullptr};
}

using BoundReader = irs::Published<std::string>::Reader;

constexpr size_t kBounds = 100000;

std::string BoundKey(size_t i) {
  return absl::StrCat(absl::Dec(i, absl::kZeroPad8));
}

TEST(SortKeyBoundaryTest, EveryTighterBoundIsPublished) {
  auto boundary = AscendingBoundary();
  BoundReader newest;
  for (size_t i = kBounds; i != 0; --i) {
    const auto key = BoundKey(i);
    boundary.Update(duckdb::string_t{key});
    boundary.Update(duckdb::string_t{BoundKey(i + 1)});
    ASSERT_TRUE(newest.Refresh(boundary.Key()));
    ASSERT_EQ(key, *newest);
  }
}

TEST(SortKeyBoundaryTest, ThreadsSeeTighterBounds) {
  constexpr size_t kThreads = 4;
  auto boundary = AscendingBoundary();
  EXPECT_FALSE(boundary.Key().HasValue());
  OnThreads(kThreads, [&](size_t worker) {
    BoundReader newest;
    BoundReader without_waiting;
    std::string last = "~";
    for (size_t i = worker; i < kBounds; i += kThreads) {
      boundary.Update(duckdb::string_t{BoundKey(kBounds - i)});
      without_waiting.TryRefresh(boundary.Key());
      newest.Refresh(boundary.Key());
      ASSERT_TRUE(newest);
      ASSERT_LE(*newest, last);
      ASSERT_TRUE(!without_waiting || *newest <= *without_waiting);
      last = *newest;
    }
  });
  BoundReader without_waiting;
  EXPECT_TRUE(without_waiting.TryRefresh(boundary.Key()));
  EXPECT_EQ(*boundary.Key().Newest(), *without_waiting);
  EXPECT_FALSE(without_waiting.TryRefresh(boundary.Key()));
  EXPECT_LT(*boundary.Key().Newest(), BoundKey(kBounds / 32));
  boundary.Reset();
  EXPECT_FALSE(boundary.Key().HasValue());
  const auto widest = BoundKey(kBounds);
  boundary.Update(duckdb::string_t{widest});
  EXPECT_EQ(widest, *boundary.Key().Newest());
}

TEST(DynamicFilterTest, OnlyATighterValueReplacesTheLast) {
  struct Case {
    duckdb::ExpressionType comparison;
    int64_t tightest;
  };
  for (const auto& [comparison, tightest] :
       {Case{duckdb::ExpressionType::COMPARE_LESSTHAN, 3},
        Case{duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO, 3},
        Case{duckdb::ExpressionType::COMPARE_GREATERTHAN, 9},
        Case{duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO, 9}}) {
    duckdb::DynamicFilterData filter{comparison, LogicalType::BIGINT};
    for (const int64_t value : {5, 7, 3, 9, 4}) {
      filter.SetValue(Value::BIGINT(value));
    }
    filter.SetValue(Value{LogicalType::BIGINT});
    EXPECT_EQ(Value::BIGINT(tightest), filter.Constant().Newest());
    filter.Reset();
    EXPECT_FALSE(filter.Constant().HasValue());
    filter.SetValue(Value::BIGINT(6));
    EXPECT_EQ(Value::BIGINT(6), filter.Constant().Newest());
  }
}

TEST(SortKeyBoundaryTest, TheBoundOfAnEndedRunIsGone) {
  const auto filter = std::make_shared<duckdb::DynamicFilterData>(
    duckdb::ExpressionType::COMPARE_LESSTHAN, LogicalType::BIGINT);
  const duckdb::OrderModifiers modifiers{duckdb::OrderType::ASCENDING,
                                         duckdb::OrderByNullType::NULLS_LAST};
  for (const int64_t found : {5, 7}) {
    duckdb::SortKeyBoundary boundary{LogicalType::BIGINT, modifiers, filter};
    EXPECT_FALSE(filter->Constant().HasValue());
    duckdb::Vector value{Value::BIGINT(found), duckdb::count_t{1}};
    duckdb::Vector key{LogicalType::BLOB, 1};
    duckdb::CreateSortKeyHelpers::CreateSortKey(value, 1, modifiers, key);
    boundary.Update(duckdb::FlatVector::GetData<duckdb::string_t>(key)[0]);
    EXPECT_EQ(Value::BIGINT(found), filter->Constant().Newest());
  }
  EXPECT_FALSE(filter->Constant().HasValue());
}

TEST(SortKeyBoundaryTest, TheFilterEndsWithTheTightestBound) {
  constexpr size_t kThreads = 8;
  constexpr int64_t kValues = 20000;
  const auto filter = std::make_shared<duckdb::DynamicFilterData>(
    duckdb::ExpressionType::COMPARE_LESSTHAN, LogicalType::BIGINT);
  const duckdb::OrderModifiers modifiers{duckdb::OrderType::ASCENDING,
                                         duckdb::OrderByNullType::NULLS_LAST};
  for (size_t round = 0; round != 20; ++round) {
    SCOPED_TRACE(round);
    duckdb::SortKeyBoundary boundary{LogicalType::BIGINT, modifiers, filter};
    OnThreads(kThreads, [&](size_t worker) {
      duckdb::Vector value{LogicalType::BIGINT, 1};
      duckdb::Vector key{LogicalType::BLOB, 1};
      for (int64_t i = kValues - static_cast<int64_t>(worker); i > 0;
           i -= kThreads) {
        value.SetValue(0, Value::BIGINT(i));
        duckdb::CreateSortKeyHelpers::CreateSortKey(value, 1, modifiers, key);
        boundary.Update(duckdb::FlatVector::GetData<duckdb::string_t>(key)[0]);
      }
    });
    EXPECT_EQ(1, filter->Constant().Newest()->GetValue<int64_t>());
    boundary.Reset();
    EXPECT_FALSE(filter->Constant().HasValue());
  }
}

TEST(KnownRowsTest, TheBoundIsTheFirstKeyWithEnoughRows) {
  auto boundary = AscendingBoundary();
  irs::KnownRows known{16, boundary};
  const auto bound_after =
    [&](irs::TrackedVector<irs::KnownRows::Point> points) {
      known.Add(points);
      EXPECT_TRUE(points.empty());
      const auto bound = boundary.Key().Newest();
      return bound ? *bound : "none";
    };
  EXPECT_EQ("none", bound_after({{"m", 9}, {"x", 6}}));
  EXPECT_EQ("x", bound_after({{"z", 5}, {"p", 2}}));
  EXPECT_EQ("x", bound_after({{"y", 100}, {"x", 100}}));
  EXPECT_EQ("x", bound_after({{"n", 0}}));
  EXPECT_EQ("p", bound_after({{"b", 5}}));
  EXPECT_EQ("a", bound_after({{"a", 40}}));
  known.Reset();
  boundary.Reset();
  EXPECT_EQ("none", bound_after({{"c", 15}}));
  EXPECT_EQ("d", bound_after({{"d", 1}}));
}

TEST(KnownRowsTest, TheLastPointsOfEveryThreadCount) {
  constexpr size_t kThreads = 8;
  constexpr size_t kPoints = 2000;
  constexpr size_t kLimit = 3000;
  const auto key = [](size_t i) { return absl::StrCat(1000000 + i); };
  auto boundary = AscendingBoundary();
  irs::KnownRows known{kLimit, boundary};
  std::vector<std::thread> threads;
  for (size_t thread = 0; thread != kThreads; ++thread) {
    threads.emplace_back([&, thread] {
      irs::TrackedVector<irs::KnownRows::Point> points;
      for (size_t i = kPoints; i != 0; --i) {
        points.push_back({key((i - 1) * kThreads + thread), 1});
        if (i % 7 == 1) {
          known.Add(points);
          EXPECT_TRUE(points.empty());
        }
      }
    });
  }
  absl::c_for_each(threads, [](std::thread& thread) { thread.join(); });
  const auto bound = boundary.Key().Newest();
  ASSERT_TRUE(bound);
  EXPECT_GE(*bound, key(kLimit - 1));
  EXPECT_LE(*bound, key(kLimit - 1 + kLimit / 64 + 1));
}

TEST(BatchKeysTest, FirstRowsAndGroupsOfABatch) {
  constexpr auto kDescending = duckdb::OrderType::DESCENDING;
  constexpr auto kNullsFirst = duckdb::OrderByNullType::NULLS_FIRST;
  const std::vector<std::vector<Order>> orders{
    {{kNumber}},
    {{kNumber, kDescending, kNullsFirst}, {kText}},
    {{kText, kDescending}},
    {{kList}, {kNumber}},
  };
  Rng rng{17};
  for (const auto& order : orders) {
    for (const uint64_t distinct : {3, 400, 1'000'000}) {
      for (const size_t limit : {1, 10, 700, 5000}) {
        SCOPED_TRACE(absl::StrCat("order ", order[0].column, ", ", distinct,
                                  " values, limit ", limit));
        const auto table = MakeTable(STANDARD_VECTOR_SIZE, distinct, rng);
        const TopN top{order, limit};
        const auto keys = top.KeysOf(table);
        auto sorted = keys;
        absl::c_sort(sorted);
        const size_t kept = std::min(limit, keys.size());
        const auto batch = top.Batch(table);
        irs::BatchKeys of_batch{top.Columns(), limit};
        const auto key_of = [&](const irs::ordering::WordRow& item) {
          return keys[item.row];
        };

        const auto first = of_batch.SelectFirst(*batch);
        std::vector<std::string> selected;
        absl::c_transform(first, std::back_inserter(selected), key_of);
        absl::c_sort(selected);
        ASSERT_TRUE(std::equal(selected.begin(), selected.end(), sorted.begin(),
                               sorted.begin() + kept));

        std::vector<std::string> in_order;
        for (const auto row : of_batch.SortFirst(*batch, 0)) {
          in_order.push_back(keys[row]);
        }
        ASSERT_EQ(selected, in_order);

        const auto groups = of_batch.RowsOfFirstGroups(*batch);
        std::vector<std::string> of_groups;
        absl::c_transform(groups, std::back_inserter(of_groups), key_of);
        absl::c_sort(of_groups);
        ASSERT_TRUE(std::equal(of_groups.begin(), of_groups.end(),
                               sorted.begin(),
                               sorted.begin() + of_groups.size()));
        if (of_groups.size() != sorted.size()) {
          ASSERT_LT(of_groups.back(), sorted[of_groups.size()]);
          of_groups.erase(std::ranges::unique(of_groups).begin(),
                          of_groups.end());
          ASSERT_LT(limit, of_groups.size());
        }
      }
    }
  }
}

TEST(BatchKeysTest, GroupsAreToldApartByTheirWholeKey) {
  Rng rng{18};
  auto table = MakeTable(STANDARD_VECTOR_SIZE, 1'000'000, rng);
  auto& chunk = *table.chunks.front();
  for (size_t row = 0; row != chunk.size(); ++row) {
    chunk.data[kNumber].SetValue(row, Value::BIGINT(rng() % 2));
    chunk.data[kText].SetValue(
      row, Value{absl::StrCat("a shared start ", rng() % 100'000)});
  }
  for (const size_t second : {kText, kList}) {
    for (const size_t limit : {1, 10, 200}) {
      SCOPED_TRACE(absl::StrCat("second column ", second, ", limit ", limit));
      const TopN top{{{kNumber}, {second}}, limit};
      const auto batch = top.Batch(table);
      irs::BatchKeys of_batch{top.Columns(), limit};
      const auto groups = of_batch.RowsOfFirstGroups(*batch);
      EXPECT_LT(limit, groups.size());
      EXPECT_GE(4 * limit + 8, groups.size());
    }
  }
}

TEST(TopNRowsTest, KeepsTheFirstRowsOfAllThreads) {
  constexpr auto kDescending = duckdb::OrderType::DESCENDING;
  constexpr auto kNullsFirst = duckdb::OrderByNullType::NULLS_FIRST;
  const std::vector<std::vector<Order>> orders{
    {{kNumber}},
    {{kNumber, kDescending, kNullsFirst}, {kText}},
    {{kText, kDescending}, {kNumber}},
    {{kSpan}, {kNumber, kDescending}},
    {{kList, kDescending, kNullsFirst}, {kText}},
  };
  Rng rng{7};
  for (const uint64_t distinct : {5, 100000}) {
    const auto table = MakeTable(40000, distinct, rng);
    for (const auto& order : orders) {
      for (const size_t limit : {1, 10, 2048, 5000, 30000}) {
        CheckTopN(table, order, limit, 1);
        CheckTopN(table, order, limit, 5);
      }
    }
  }
}

TEST(TopNRowsTest, OneThreadMergesInputsWithDifferentRangesOfKeys) {
  constexpr size_t kInputs = 3;
  constexpr auto kDescending = duckdb::OrderType::DESCENDING;
  Rng rng{17};
  auto table = MakeTable(30000, 1000, rng);
  for (size_t i = 0; i != table.chunks.size(); ++i) {
    auto& chunk = *table.chunks[i];
    for (size_t row = 0; row != chunk.size(); ++row) {
      const auto scale = int64_t{1} << (12 * (i % kInputs) + i);
      const auto number = static_cast<int64_t>(rng() % 100) - 50;
      chunk.data[kNumber].SetValue(row, rng() % 50 == 0 && i % kInputs == 1
                                          ? Value{LogicalType::BIGINT}
                                          : Value::BIGINT(number * scale));
    }
  }
  const std::vector<std::vector<Order>> orders{
    {{kNumber}, {kText}},
    {{kNumber, kDescending}, {kSpan}},
    {{kText}, {kNumber, kDescending}},
  };
  for (const auto& order : orders) {
    for (const size_t limit : {1, 100, 2048, 20000}) {
      SCOPED_TRACE(absl::StrCat("limit ", limit, ", first ", order[0].column));
      TopN top{order, limit};
      for (size_t input = 0; input != kInputs; ++input) {
        top.Add(table, input, kInputs, 1);
      }
      CheckRows(table, limit, top);
    }
  }
}

TEST(TopNRowsTest, FewerRowsThanTheLimit) {
  Rng rng{8};
  for (const size_t rows : {1, 2047, 6000}) {
    const auto table = MakeTable(rows, 100, rng);
    CheckTopN(table, {{kText}, {kNumber}}, 10000, 4);
    CheckTopN(table, {{kNumber}}, rows, 4);
  }
}

Table EveryRowBetterThanAllBefore(size_t rows, Rng& rng) {
  auto table = MakeTable(rows, 10, rng);
  for (const auto& chunk : table.chunks) {
    for (size_t row = 0; row != chunk->size(); ++row) {
      const auto id = chunk->GetValue(0, row).GetValue<int64_t>();
      chunk->data[kNumber].SetValue(row, Value::BIGINT(-id));
    }
  }
  return table;
}

TEST(TopNRowsTest, RowsInTheOrderThatReplacesEveryRowKept) {
  Rng rng{9};
  const auto table = EveryRowBetterThanAllBefore(60000, rng);
  for (const size_t limit : {1, 100, 20000}) {
    CheckTopN(table, {{kNumber}}, limit, 1);
    CheckTopN(table, {{kNumber}}, limit, 3);
  }
}

TEST(TopNRowsTest, TheBoundMovesOftenOnlyWhereThatDropsRows) {
  constexpr size_t kRows = 200000;
  constexpr size_t kLimit = 20000;
  Rng rng{10};
  const auto rising = EveryRowBetterThanAllBefore(kRows, rng);
  EXPECT_LE((TopN{{{kNumber}}, kLimit}.CountBounds(rising, 0)), 20);
  EXPECT_GE((TopN{{{kNumber}}, kLimit}.CountBounds(rising, 500)), 26);
  const auto any = MakeTable(kRows, 1 << 30, rng);
  EXPECT_GE((TopN{{{kNumber}}, kLimit}.CountBounds(any, 0)), 26);
}

TEST(TopNRowsTest, ACutThatMetABusyBoundIsPublishedOnRequest) {
  if (!duckdb::FaultPoints::Arm("sort_key_boundary_is_busy")) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  constexpr size_t kLimit = 100;
  constexpr uint64_t kDistinct = 1 << 30;
  Rng rng{11};
  TopN top{{{kNumber}}, kLimit};
  EXPECT_FALSE(top.PublishCutOf(MakeTable(kLimit - 1, kDistinct, rng)));
  const auto table = MakeTable(50 * kLimit, kDistinct, rng);
  auto keys = top.KeysOf(table);
  absl::c_sort(keys);
  EXPECT_EQ(keys[kLimit - 1], top.PublishCutOf(table));
  EXPECT_EQ(keys[kLimit - 1],
            top.PublishCutOf(MakeTable(kLimit, kDistinct, rng)));
}

}  // namespace
