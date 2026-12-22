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
#include <iresearch/common/sorting/keyed_rows.hpp>
#include <iresearch/common/sorting/sort_key_boundary.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/interval.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/execution/group_limits.hpp>
#include <iresearch/execution/top_n_rows.hpp>
#include <iresearch/function/create_sort_key.hpp>
#include <iresearch/planner/bound_result_modifier.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <thread>
#include <vector>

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
      _limit{limit},
      _columns{NodesOf(orders), kTypes, AllColumns(),
               irs::KeyedRows::Texts::Whole},
      _boundary{_columns.OrderTypes()[0], _columns.OrderModifiers()[0],
                nullptr} {}

  void Add(const Table& table, size_t worker, size_t workers) {
    auto& allocator = duckdb::Allocator::DefaultAllocator();
    auto top =
      std::make_unique<irs::TopNRows>(allocator, _columns, _limit, _boundary);
    duckdb::SortKeyBoundaryFilter filter{allocator, _columns.OrderTypes(),
                                         _columns.OrderModifiers()};
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    for (size_t i = worker; i < table.chunks.size(); i += workers) {
      duckdb::DataChunk rows;
      rows.InitializeEmpty(kTypes);
      rows.Reference(*table.chunks[i]);
      auto keys = OrdersOf(rows);
      const auto passed = filter.Select(_boundary, *keys, false, sel);
      if (passed == 0) {
        continue;
      }
      if (passed != rows.size()) {
        keys->Slice(sel, passed);
        rows.Slice(sel, passed);
      }
      top->Add(rows, *keys);
      top->ShareQuantiles();
    }
    _merge.Add(std::move(top));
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
  const size_t _limit;
  const irs::KeyedRows _columns;
  duckdb::SortKeyBoundary _boundary;
  irs::PairwiseMerge<irs::TopNRows> _merge;
};

void OnThreads(size_t threads, const auto& work) {
  std::vector<std::thread> workers;
  for (size_t i = 0; i != threads; ++i) {
    workers.emplace_back([&, i] { work(i); });
  }
  absl::c_for_each(workers, [](std::thread& worker) { worker.join(); });
}

void CheckTopN(const Table& table, const std::vector<Order>& orders,
               size_t limit, size_t threads) {
  SCOPED_TRACE(absl::StrCat("limit ", limit, ", threads ", threads,
                            ", first order ", orders[0].column));
  TopN top{orders, limit};
  OnThreads(threads, [&](size_t worker) { top.Add(table, worker, threads); });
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

TEST(TopNRowsTest, FewerRowsThanTheLimit) {
  Rng rng{8};
  for (const size_t rows : {1, 2047, 6000}) {
    const auto table = MakeTable(rows, 100, rng);
    CheckTopN(table, {{kText}, {kNumber}}, 10000, 4);
    CheckTopN(table, {{kNumber}}, rows, 4);
  }
}

TEST(TopNRowsTest, RowsInTheOrderThatReplacesEveryRowKept) {
  Rng rng{9};
  auto table = MakeTable(60000, 10, rng);
  for (const auto& chunk : table.chunks) {
    for (size_t row = 0; row != chunk->size(); ++row) {
      const auto id = chunk->GetValue(0, row).GetValue<int64_t>();
      chunk->data[kNumber].SetValue(row, Value::BIGINT(-id));
    }
  }
  for (const size_t limit : {1, 100, 20000}) {
    CheckTopN(table, {{kNumber}}, limit, 1);
    CheckTopN(table, {{kNumber}}, limit, 3);
  }
}

TEST(FirstGroupsTest, EveryRowOfAsManyGroupsAsTheLimit) {
  Rng rng{10};
  for (const size_t distinct : {3, 700, 20000}) {
    std::vector<duckdb::hash_t> groups(distinct);
    absl::c_generate(groups, [&] { return rng() & ~uint64_t{1}; });
    std::vector<duckdb::hash_t> rows(200000);
    absl::c_generate(rows, [&] { return groups[rng() % distinct]; });
    irs::containers::FlatHashMap<duckdb::hash_t, size_t> sizes;
    for (const auto hash : rows) {
      ++sizes[hash];
    }
    for (const size_t limit : {1, 10, 1500, 30000}) {
      SCOPED_TRACE(absl::StrCat("groups ", distinct, ", limit ", limit));
      constexpr size_t kThreads = 6;
      irs::FirstGroups first{limit};
      std::vector<irs::containers::FlatHashMap<duckdb::hash_t, size_t>> found(
        kThreads);
      OnThreads(kThreads, [&](size_t worker) {
        duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
        for (size_t begin = worker * STANDARD_VECTOR_SIZE; begin < rows.size();
             begin += kThreads * STANDARD_VECTOR_SIZE) {
          const auto chunk = std::span{rows}.subspan(
            begin, std::min<size_t>(rows.size() - begin, STANDARD_VECTOR_SIZE));
          const size_t taken = first.Select(chunk, sel);
          for (size_t i = 0; i != taken; ++i) {
            const size_t row = taken == chunk.size() ? i : sel.get_index(i);
            ++found[worker][chunk[row]];
          }
        }
      });
      auto& all = found[0];
      for (size_t worker = 1; worker != kThreads; ++worker) {
        for (const auto& [hash, count] : found[worker]) {
          all[hash] += count;
        }
      }
      EXPECT_EQ(std::min(limit, sizes.size()), all.size());
      for (const auto& [hash, count] : all) {
        ASSERT_EQ(sizes[hash], count);
      }
    }
  }
}

}  // namespace
