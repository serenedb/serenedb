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
#include <absl/base/optimization.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/blocking_counter.h>
#include <absl/synchronization/mutex.h>
#include <absl/synchronization/notification.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <latch>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/buffer/temporary_compression.hpp"
#include "iresearch/io/buffer/temporary_file_manager.hpp"
#include "iresearch/io/buffer/temporary_memory_manager.hpp"
#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/context.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/partition_info.hpp"
#include "server/execution/sort/key_vectors.hpp"
#include "server/execution/sort/keyed_rows.hpp"
#include "server/execution/sort/partitioned_sort.hpp"
#include "server/execution/sort/row_format.hpp"
#include "server/execution/sort/row_merge.hpp"
#include "server/execution/sort/row_pieces.hpp"
#include "server/execution/sort/sort.hpp"
#include "server/execution/sort/sorted_rows.hpp"
#include "server/execution/sort/spilled_run.hpp"
#include "server/execution/thread_context.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"

namespace {

using duckdb::LogicalType;
using duckdb::Value;

struct Order {
  size_t column;
  duckdb::OrderType type;
  duckdb::OrderByNullType nulls;
};

struct Table {
  std::vector<LogicalType> types;
  std::vector<std::unique_ptr<duckdb::DataChunk>> chunks;
  size_t rows = 0;

  Value At(size_t row, size_t column) const {
    return chunks[row / STANDARD_VECTOR_SIZE]->GetValue(
      column, row % STANDARD_VECTOR_SIZE);
  }
};

const std::vector<LogicalType>& AllTypes() {
  static const std::vector<LogicalType> kTypes{
    LogicalType::BOOLEAN,
    LogicalType::TINYINT,
    LogicalType::UINTEGER,
    LogicalType::INTEGER,
    LogicalType::BIGINT,
    LogicalType::HUGEINT,
    LogicalType::UHUGEINT,
    LogicalType::FLOAT,
    LogicalType::DOUBLE,
    LogicalType::DATE,
    LogicalType::TIMESTAMP,
    LogicalType::INTERVAL,
    LogicalType::DECIMAL(18, 3),
    LogicalType::UUID,
    LogicalType::VARCHAR,
    LogicalType::BLOB,
    LogicalType::LIST(LogicalType::INTEGER),
    LogicalType::LIST(LogicalType::INTERVAL),
    LogicalType::STRUCT(
      {{"a", LogicalType::INTEGER}, {"b", LogicalType::VARCHAR}}),
    LogicalType::ARRAY(LogicalType::SMALLINT, 3),
  };
  return kTypes;
}

Value RandomValue(const LogicalType& type, std::mt19937_64& rng,
                  uint64_t distinct) {
  if (rng() % 11 == 0) {
    return Value{type};
  }
  const uint64_t draw = rng() % distinct;
  switch (type.id()) {
    case duckdb::LogicalTypeId::VARCHAR:
    case duckdb::LogicalTypeId::BLOB: {
      std::string text;
      if (draw % 3 == 0) {
        text.assign(40, 'x');
      }
      if (draw % 5 != 0) {
        text += std::to_string(draw * 2654435761U);
      }
      if (draw % 7 == 0) {
        text += '\1';
      }
      return type.id() == duckdb::LogicalTypeId::BLOB ? Value::BLOB_RAW(text)
                                                      : Value{text};
    }
    case duckdb::LogicalTypeId::FLOAT:
    case duckdb::LogicalTypeId::DOUBLE: {
      const double values[]{0.0, -0.0, std::numeric_limits<double>::infinity(),
                            -std::numeric_limits<double>::infinity(),
                            std::numeric_limits<double>::quiet_NaN()};
      const double value = draw % 6 == 0 ? values[draw / 6 % std::size(values)]
                                         : static_cast<double>(draw) - 1000.5;
      return type.id() == duckdb::LogicalTypeId::FLOAT
               ? Value::FLOAT(static_cast<float>(value))
               : Value::DOUBLE(value);
    }
    case duckdb::LogicalTypeId::BOOLEAN:
      return Value::BOOLEAN(draw % 2 != 0);
    case duckdb::LogicalTypeId::TINYINT:
      return Value::TINYINT(static_cast<int8_t>(draw));
    case duckdb::LogicalTypeId::DATE:
      return Value::DATE(duckdb::date_t{static_cast<int32_t>(draw) - 50000});
    case duckdb::LogicalTypeId::TIMESTAMP:
      return Value::TIMESTAMP(
        duckdb::timestamp_t{(static_cast<int64_t>(draw) - 5000) * 86400000001});
    case duckdb::LogicalTypeId::INTERVAL: {
      const auto months = static_cast<int32_t>(rng() % 3) - 1;
      const auto hours = static_cast<int32_t>(rng() % 2) * 24;
      const auto days = static_cast<int32_t>(draw % 1000) - 500;
      return Value::INTERVAL(months, days - months * 30 - hours / 24,
                             hours * duckdb::Interval::MICROS_PER_HOUR);
    }
    case duckdb::LogicalTypeId::HUGEINT:
      return Value::HUGEINT(duckdb::hugeint_t{
        static_cast<int64_t>(draw % 5) - 2, draw * 0x9E3779B97F4A7C15});
    case duckdb::LogicalTypeId::UHUGEINT:
      return Value::UHUGEINT(
        duckdb::uhugeint_t{draw % 5, draw * 0x9E3779B97F4A7C15});
    case duckdb::LogicalTypeId::UUID:
      return Value::UUID(duckdb::hugeint_t{
        static_cast<int64_t>(draw * 0x9E3779B97F4A7C15), draw});
    case duckdb::LogicalTypeId::DECIMAL:
      return Value::DECIMAL(static_cast<int64_t>(draw) - 1000, 18, 3);
    case duckdb::LogicalTypeId::LIST: {
      const auto& child = duckdb::ListType::GetChildType(type);
      std::vector<Value> values;
      for (uint64_t i = 0; i != draw % 4; ++i) {
        values.push_back(RandomValue(child, rng, 5));
      }
      return Value::LIST(child, std::move(values));
    }
    case duckdb::LogicalTypeId::ARRAY: {
      const auto& child = duckdb::ArrayType::GetChildType(type);
      std::vector<Value> values;
      for (size_t i = 0; i != duckdb::ArrayType::GetSize(type); ++i) {
        values.push_back(RandomValue(child, rng, 4));
      }
      return Value::ARRAY(child, std::move(values));
    }
    case duckdb::LogicalTypeId::STRUCT: {
      duckdb::child_list_t<Value> values;
      for (const auto& [name, child] :
           duckdb::StructType::GetChildTypes(type)) {
        values.emplace_back(name, RandomValue(child, rng, 9));
      }
      return Value::STRUCT(std::move(values));
    }
    case duckdb::LogicalTypeId::MAP: {
      const auto& key = duckdb::MapType::KeyType(type);
      const auto& value = duckdb::MapType::ValueType(type);
      std::vector<Value> keys;
      std::vector<Value> values;
      for (uint64_t i = 0; i != draw % 3; ++i) {
        keys.push_back(
          Value::BIGINT(static_cast<int64_t>(i)).DefaultCastAs(key));
        values.push_back(RandomValue(value, rng, 5));
      }
      return Value::MAP(key, value, std::move(keys), std::move(values));
    }
    default:
      return Value::BIGINT(static_cast<int64_t>(draw)).DefaultCastAs(type);
  }
}

template<typename ValueOf>
Table TableOf(std::vector<LogicalType> types, size_t rows, ValueOf value_of) {
  Table table{.types = std::move(types), .chunks = {}, .rows = rows};
  for (size_t begin = 0; begin < rows; begin += STANDARD_VECTOR_SIZE) {
    const size_t count = std::min<size_t>(rows - begin, STANDARD_VECTOR_SIZE);
    auto chunk = std::make_unique<duckdb::DataChunk>();
    chunk->Initialize(duckdb::Allocator::DefaultAllocator(), table.types);
    for (size_t row = 0; row != count; ++row) {
      chunk->data[0].SetValue(row, Value::UBIGINT(begin + row));
      for (size_t i = 1; i != table.types.size(); ++i) {
        chunk->data[i].SetValue(row, value_of(begin + row, i));
      }
    }
    chunk->SetChildCardinality(count);
    table.chunks.push_back(std::move(chunk));
  }
  return table;
}

Table MakeTable(const std::vector<LogicalType>& types, size_t rows,
                std::mt19937_64& rng) {
  std::vector<uint64_t> distinct;
  for (size_t i = 0; i != types.size(); ++i) {
    distinct.push_back(rng() % 3 == 0 ? 4 : 100000);
  }
  return TableOf(types, rows, [&](size_t, size_t i) {
    return RandomValue(types[i], rng, distinct[i]);
  });
}

std::unique_ptr<duckdb::BaseStatistics> StatisticsOf(const Table& table,
                                                     size_t column) {
  auto statistics = duckdb::BaseStatistics::CreateEmpty(table.types[column]);
  for (size_t row = 0; row != table.rows; ++row) {
    statistics.Merge(
      duckdb::BaseStatistics::FromConstant(table.At(row, column)));
  }
  return statistics.ToUnique();
}

Value BoundedText(const LogicalType& type, size_t longest, bool has_nulls,
                  std::mt19937_64& rng) {
  if (has_nulls && rng() % 7 == 0) {
    return Value{type};
  }
  const bool is_blob = type.id() == duckdb::LogicalTypeId::BLOB;
  const std::string_view bytes{"\0a\x7F\xFF", is_blob ? 4UL : 3UL};
  std::string text(rng() % 3 == 0 ? longest : rng() % (longest + 1), 'k');
  for (size_t i = rng() % (text.size() + 1); i < text.size(); ++i) {
    text[i] = bytes[rng() % bytes.size()];
  }
  return is_blob ? Value::BLOB_RAW(text) : Value{text};
}

Table LongTexts(size_t chunks) {
  std::mt19937_64 rng{27};
  return TableOf(
    {LogicalType::UBIGINT, LogicalType::BIGINT, LogicalType::VARCHAR},
    chunks * STANDARD_VECTOR_SIZE, [&](size_t, size_t i) {
      return i == 1 ? Value::BIGINT(static_cast<int64_t>(rng()))
                    : Value{std::string(250 + rng() % 100, 'x')};
    });
}

Table RepeatingTable(size_t rows, size_t period) {
  return TableOf({LogicalType::UBIGINT, LogicalType::BIGINT}, rows,
                 [&](size_t row, size_t) {
                   return Value::BIGINT(static_cast<int64_t>(row % period));
                 });
}

enum class Texts {
  LongStart,
  ShortStart,
  OnlyNulls,
  OneEmpty,
};

Table TextsOfEachThread(std::span<const Texts> threads, size_t chunks,
                        std::mt19937_64& rng) {
  return TableOf(
    {LogicalType::UBIGINT, LogicalType::VARCHAR, LogicalType::BIGINT},
    chunks * STANDARD_VECTOR_SIZE, [&](size_t row, size_t i) {
      const auto number = static_cast<int64_t>(rng() % 3000);
      if (i == 2) {
        return Value::BIGINT(number);
      }
      const size_t chunk = row / STANDARD_VECTOR_SIZE;
      switch (threads[chunk % threads.size()]) {
        case Texts::OnlyNulls:
          return Value{LogicalType::VARCHAR};
        case Texts::OneEmpty:
          if (row % STANDARD_VECTOR_SIZE == 7) {
            return Value{""};
          }
          [[fallthrough]];
        case Texts::LongStart:
          return Value{absl::StrCat("eu-west-1/", number)};
        case Texts::ShortStart:
          return Value{absl::StrCat("eu-", number)};
      }
      ABSL_UNREACHABLE();
    });
}

enum class Numbers {
  Same,
  Near,
  Any,
  OftenNull,
  OnlyNulls,
};

Table WideNumbersOfEachThread(std::span<const Numbers> threads, size_t chunks,
                              std::mt19937_64& rng) {
  std::vector<LogicalType> types{LogicalType::UBIGINT, LogicalType::BIGINT,
                                 LogicalType::BIGINT, LogicalType::VARCHAR};
  types.insert(types.end(), 8, LogicalType::HUGEINT);
  return TableOf(
    std::move(types), chunks * STANDARD_VECTOR_SIZE, [&](size_t row, size_t i) {
      if (i == 3) {
        return Value{absl::StrCat("a text longer than ", rng() % 3000)};
      }
      if (i > 3) {
        return Value::HUGEINT(static_cast<int64_t>(row + i));
      }
      const auto any = static_cast<int64_t>(rng());
      const size_t chunk = row / STANDARD_VECTOR_SIZE;
      switch (threads[(chunk + i) % threads.size()]) {
        case Numbers::Same:
          return Value::BIGINT(9);
        case Numbers::Near:
          return Value::BIGINT((int64_t{1} << 40) - 3 + any % 5);
        case Numbers::Any:
          return Value::BIGINT(any);
        case Numbers::OftenNull:
          return any % 2 == 0 ? Value{LogicalType::BIGINT} : Value::BIGINT(any);
        case Numbers::OnlyNulls:
          return Value{LogicalType::BIGINT};
      }
      ABSL_UNREACHABLE();
    });
}

Value Normalized(const Value& value) {
  if (value.IsNull()) {
    return value;
  }
  switch (value.type().id()) {
    case duckdb::LogicalTypeId::INTERVAL:
      return Value::INTERVAL(value.GetValue<duckdb::interval_t>().Normalize());
    case duckdb::LogicalTypeId::LIST: {
      std::vector<Value> values;
      for (const auto& child : duckdb::ListValue::GetChildren(value)) {
        values.push_back(Normalized(child));
      }
      return Value::LIST(duckdb::ListType::GetChildType(value.type()),
                         std::move(values));
    }
    default:
      return value;
  }
}

std::vector<std::string> KeysOf(const Table& table,
                                const std::vector<Order>& orders) {
  std::vector<std::string> keys;
  std::vector<LogicalType> types;
  std::vector<duckdb::OrderModifiers> modifiers;
  for (const auto& order : orders) {
    types.push_back(table.types[order.column]);
    modifiers.emplace_back(order.type, order.nulls);
  }
  for (const auto& chunk : table.chunks) {
    duckdb::DataChunk values;
    values.Initialize(duckdb::Allocator::DefaultAllocator(), types);
    for (size_t i = 0; i != orders.size(); ++i) {
      for (size_t row = 0; row != chunk->size(); ++row) {
        values.data[i].SetValue(
          row, Normalized(chunk->GetValue(orders[i].column, row)));
      }
    }
    values.SetChildCardinality(chunk->size());
    duckdb::Vector encoded{LogicalType::BLOB, chunk->size()};
    duckdb::CreateSortKeyHelpers::CreateSortKey(values, modifiers, encoded);
    const auto* const data =
      duckdb::FlatVector::GetData<duckdb::string_t>(encoded);
    for (size_t row = 0; row != chunk->size(); ++row) {
      keys.push_back(data[row].GetString());
    }
  }
  return keys;
}

class SortTest : public ::testing::Test {
 protected:
  static constexpr size_t kLeastPool = 8;

  void SetUp() final {
    if (_pool < kLeastPool) {
      Run(absl::StrCat("SET GLOBAL threads = ", kLeastPool));
    }
  }

  void TearDown() final {
    AlwaysSpill(false);
    Run("RESET memory_limit");
    Run("RESET threads");
    if (_pool < kLeastPool) {
      Run(absl::StrCat("SET GLOBAL threads = ", _pool));
    }
    _connection.context->config.verify_parallelism = false;
    EXPECT_EQ(0, Run("SELECT count(*) FROM sdb_temporary_files() "
                     "WHERE path LIKE '%sort_%'"));
  }

  int64_t Run(const std::string& sql) {
    auto result = _connection.Query(sql);
    EXPECT_FALSE(result->HasError()) << result->GetError();
    const auto chunk = result->HasError() ? nullptr : result->Fetch();
    return !chunk || chunk->size() == 0 || chunk->ColumnCount() == 0 ||
               !chunk->data[0].GetType().IsNumeric()
             ? 0
             : chunk->GetValue(0, 0).GetValue<int64_t>();
  }

  static void AlwaysSpill([[maybe_unused]] bool spills) {
#ifdef SDB_FAULT_INJECTION
    if (spills) {
      duckdb::FaultPoints::Arm("force_external");
    } else {
      duckdb::FaultPoints::Disarm("force_external");
    }
#endif
  }

  template<typename Work>
  void InMemoryAndThroughFiles(Work&& work) {
    for (const bool spills : {false, true}) {
      SCOPED_TRACE(spills ? "through files" : "in memory");
      AlwaysSpill(spills);
      work();
    }
  }

  void Check(const Table& table, const std::vector<Order>& orders,
             const std::vector<duckdb::idx_t>& projection, size_t threads) {
    InMemoryAndThroughFiles(
      [&] { CheckOnce(table, orders, projection, threads); });
  }

  static void ExpectWholeBatches(const Table& table, size_t batch_rows,
                                 const std::vector<size_t>& sizes) {
    ASSERT_EQ(irs::math::DivCeil64(table.rows, batch_rows), sizes.size());
    for (size_t batch = 0; batch != sizes.size(); ++batch) {
      ASSERT_EQ(std::min(batch_rows, table.rows - batch * batch_rows),
                sizes[batch])
        << batch;
    }
  }

  void CheckBatches(const Table& table, size_t batch_rows) {
    const std::vector<Order> orders{
      {1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};
    const auto sort = [&] {
      return SortTable(table, orders, {0, 1}, 3, batch_rows);
    };
    InMemoryAndThroughFiles([&] {
      CheckOnce(table, orders, {0, 1}, 3, batch_rows);
      ExpectWholeBatches(table, batch_rows, BatchSizes(sort(), table, 4));
      std::vector<size_t> sizes;
      ReadWithOneReader(sort(), table.types,
                        [&](duckdb::DataChunk& chunk, size_t batch) {
                          ASSERT_LE(sizes.size(), batch + 1);
                          sizes.resize(batch + 1);
                          sizes[batch] += chunk.size();
                        });
      ExpectWholeBatches(table, batch_rows, sizes);
    });
  }

  struct Sorted {
    std::unique_ptr<duckdb::Sort> sort;
    std::unique_ptr<duckdb::GlobalSinkState> sink;
    std::unique_ptr<duckdb::GlobalSourceState> source;
  };

  template<typename Work>
  void OnThreads(size_t threads, Work&& work) {
    auto& context = *_connection.context;
    std::vector<std::thread> workers;
    for (size_t i = 0; i != threads; ++i) {
      workers.emplace_back([&, i] {
        duckdb::ThreadContext thread{context};
        duckdb::ExecutionContext execution{context, thread, nullptr};
        work(i, execution);
      });
    }
    absl::c_for_each(workers, [](std::thread& worker) { worker.join(); });
  }

  std::vector<duckdb::BoundOrderByNode> NodesOf(
    const Table& table, const std::vector<Order>& orders) const {
    std::vector<duckdb::BoundOrderByNode> nodes;
    for (const auto& order : orders) {
      nodes.emplace_back(
        order.type, order.nulls,
        std::make_unique<duckdb::BoundReferenceExpression>(
          table.types[order.column], order.column),
        _has_statistics ? StatisticsOf(table, order.column) : nullptr);
    }
    return nodes;
  }

  Sorted SortTable(const Table& table, const std::vector<Order>& orders,
                   const std::vector<duckdb::idx_t>& projection, size_t threads,
                   duckdb::optional_idx batch_size = {},
                   std::optional<duckdb::SortTop> top = {}) {
    auto sorted = SinkTable(table, orders, projection, threads, std::move(top));
    sorted.source =
      sorted.sort->GetBatchedSourceState(*sorted.sink, batch_size);
    return sorted;
  }

  Sorted SinkTable(const Table& table, const std::vector<Order>& orders,
                   const std::vector<duckdb::idx_t>& projection, size_t threads,
                   std::optional<duckdb::SortTop> top = {}) {
    auto& context = *_connection.context;
    const auto nodes = NodesOf(table, orders);
    Sorted sorted;
    context.RunFunctionInTransaction([&] {
      sorted.sort = std::make_unique<duckdb::Sort>(context, nodes, table.types,
                                                   projection, top);
    });
    const auto& sort = *sorted.sort;
    sorted.sink = sort.GetGlobalSinkState(context, _expected_rows);
    absl::Notification first_is_done;
    OnThreads(threads, [&](size_t worker, duckdb::ExecutionContext& execution) {
      if (_first_thread_is_alone && worker != 0) {
        first_is_done.WaitForNotification();
      }
      _before_sink(worker);
      duckdb::InterruptState interrupt;
      auto local = sort.GetLocalSinkState(execution);
      for (size_t i = worker; i < table.chunks.size(); i += threads) {
        duckdb::DataChunk chunk;
        chunk.InitializeEmpty(table.types);
        chunk.Reference(*table.chunks[i]);
        duckdb::OperatorSinkInput input{*sorted.sink, *local, interrupt};
        sort.Sink(execution, chunk, input);
        _after_sink();
      }
      duckdb::OperatorSinkCombineInput input{*sorted.sink, *local, interrupt};
      sort.Combine(execution, input);
      if (worker == 0) {
        first_is_done.Notify();
      }
    });
    duckdb::InterruptState interrupt;
    duckdb::OperatorSinkFinalizeInput finalize{*sorted.sink, interrupt};
    sort.Finalize(context, finalize);
    return sorted;
  }

  std::unique_ptr<irs::SortedRows> MergeRows(const Sorted& sorted,
                                             size_t threads) {
    auto rows =
      sorted.sort->GetSortedRows(*_connection.context, *sorted.sink,
                                 sorted.sort->GetKeyRanges(*sorted.sink));
    OnThreads(threads,
              [&](size_t, duckdb::ExecutionContext&) { rows->Merge(); });
    return rows;
  }

  static Table RowsAndTheirPlaces() {
    constexpr size_t kRows = 60 * STANDARD_VECTOR_SIZE;
    std::mt19937_64 rng{24};
    std::vector<int64_t> places(kRows);
    absl::c_iota(places, int64_t{0});
    absl::c_shuffle(places, rng);
    const std::vector<LogicalType> types{
      LogicalType::UBIGINT, LogicalType::BIGINT, LogicalType::VARCHAR,
      LogicalType::LIST(LogicalType::VARCHAR)};
    return TableOf(types, kRows, [&](size_t row, size_t i) {
      return i == 1   ? Value::BIGINT(places[row])
             : i == 2 ? Value{std::string(100 + rng() % 300,
                                          static_cast<char>('a' + rng() % 26))}
                      : RandomValue(types[i], rng, 100000);
    });
  }

  void CheckPlaces(irs::SortedRows& rows, const Table& table, size_t threads) {
    ASSERT_EQ(table.rows, rows.Size());
    OnThreads(threads, [&](size_t worker, duckdb::ExecutionContext&) {
      constexpr size_t kCount = 50;
      std::mt19937_64 random{worker};
      irs::SortedRows::Reader reader{rows};
      irs::RowGatherer gatherer{rows.Format()};
      duckdb::DataChunk chunk;
      chunk.Initialize(duckdb::Allocator::DefaultAllocator(), table.types);
      for (size_t i = 0; i != 100; ++i) {
        reader.Forget();
        std::vector<size_t> wanted(kCount, random() % (table.rows - kCount));
        for (size_t at = 0; at != kCount; ++at) {
          wanted[at] = i % 2 == 0 ? wanted[0] + at : random() % table.rows;
          gatherer.Rows()[at] = reader.Row(wanted[at]);
        }
        chunk.Reset();
        gatherer.Gather(kCount, chunk);
        for (size_t at = 0; at != kCount; ++at) {
          ASSERT_EQ(wanted[at], chunk.GetValue(1, at).GetValue<int64_t>());
          const auto row = chunk.GetValue(0, at).GetValue<uint64_t>();
          for (const size_t column : {2, 3}) {
            ASSERT_EQ(table.At(row, column).ToString(),
                      chunk.GetValue(column, at).ToString());
          }
        }
      }
    });
  }

  size_t StoredBytes() {
    const auto files =
      duckdb::BufferManager::GetBufferManager(*_connection.context)
        .GetTemporaryFiles();
    return absl::c_accumulate(
      files, size_t{0}, [](size_t bytes, const auto& file) {
        return bytes + (file.path.contains("sort_") ? file.size : 0);
      });
  }

  std::vector<size_t> BatchSizes(const Sorted& sorted, const Table& table,
                                 size_t threads) {
    const auto& sort = *sorted.sort;
    absl::Mutex mutex;
    std::vector<size_t> sizes;
    OnThreads(threads, [&](size_t, duckdb::ExecutionContext& execution) {
      duckdb::InterruptState interrupt;
      auto local = sort.GetLocalSourceState(execution, *sorted.source);
      duckdb::OperatorSourceInput input{*sorted.source, *local, interrupt};
      duckdb::DataChunk chunk;
      chunk.Initialize(duckdb::Allocator::DefaultAllocator(), table.types);
      while (sort.GetData(execution, chunk, input) !=
             duckdb::SourceResultType::FINISHED) {
        const size_t batch =
          sort
            .GetPartitionData(execution, chunk, *sorted.source, *local,
                              duckdb::OperatorPartitionInfo::BatchIndex())
            .batch_index;
        {
          const absl::MutexLock lock{&mutex};
          sizes.resize(std::max(sizes.size(), batch + 1));
          sizes[batch] += chunk.size();
        }
        chunk.Reset();
      }
    });
    return sizes;
  }

  void CheckTop(const Table& table, const std::vector<Order>& orders,
                size_t threads, duckdb::idx_t offset, duckdb::idx_t limit) {
    SCOPED_TRACE(absl::StrCat("threads ", threads, ", offset ", offset,
                              ", limit ", limit));
    std::vector<duckdb::idx_t> all(table.types.size());
    absl::c_iota(all, duckdb::idx_t{0});
    const duckdb::SortTop top{offset, limit, nullptr};
    CheckOnce(table, orders, all, threads, {}, top);
    CheckOnce(table, orders, {0}, threads, STANDARD_VECTOR_SIZE, top);
  }

  void CheckOnce(const Table& table, const std::vector<Order>& orders,
                 const std::vector<duckdb::idx_t>& projection, size_t threads,
                 duckdb::optional_idx batch_size = {},
                 const std::optional<duckdb::SortTop>& top = {}) {
    CheckCollected(
      SortTable(table, orders, projection, threads, batch_size, top), table,
      orders, projection, threads, top);
  }

  void CheckCollected(const Sorted& sorted, const Table& table,
                      const std::vector<Order>& orders,
                      const std::vector<duckdb::idx_t>& projection,
                      size_t threads,
                      const std::optional<duckdb::SortTop>& top = {}) {
    auto& context = *_connection.context;
    const auto& sort = *sorted.sort;
    std::latch started{static_cast<std::ptrdiff_t>(threads)};
    OnThreads(threads, [&](size_t, duckdb::ExecutionContext& execution) {
      duckdb::InterruptState interrupt;
      auto local = sort.GetLocalSourceState(execution, *sorted.source);
      duckdb::OperatorSourceInput input{*sorted.source, *local, interrupt};
      started.arrive_and_wait();
      sort.MaterializeColumnData(execution, input);
    });
    duckdb::InterruptState interrupt;
    duckdb::ThreadContext thread{context};
    duckdb::ExecutionContext execution{context, thread, nullptr};
    auto local = sort.GetLocalSourceState(execution, *sorted.source);
    duckdb::OperatorSourceInput input{*sorted.source, *local, interrupt};
    ExpectSorted(table, KeysOf(table, orders), projection,
                 *sort.GetColumnData(input), top ? top->offset : 0,
                 top ? top->limit : table.rows);
  }

  template<typename Use>
  void ReadWithOneReader(const Sorted& sorted,
                         const std::vector<LogicalType>& types, Use&& use) {
    auto& context = *_connection.context;
    const auto& sort = *sorted.sort;
    duckdb::ThreadContext thread{context};
    duckdb::ExecutionContext execution{context, thread, nullptr};
    const auto local = sort.GetLocalSourceState(execution, *sorted.source);
    sort.ReadAhead(context, *sorted.source, *local);
    const auto signal = std::make_shared<duckdb::InterruptDoneSignalState>();
    duckdb::InterruptState interrupt{
      std::weak_ptr<duckdb::InterruptDoneSignalState>{signal}};
    duckdb::OperatorSourceInput input{*sorted.source, *local, interrupt};
    duckdb::DataChunk chunk;
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
    while (true) {
      chunk.Reset();
      const auto result = sort.GetData(execution, chunk, input);
      if (result == duckdb::SourceResultType::FINISHED) {
        return;
      }
      if (result == duckdb::SourceResultType::BLOCKED) {
        signal->Await();
        continue;
      }
      use(chunk,
          sort
            .GetPartitionData(execution, chunk, *sorted.source, *local,
                              duckdb::OperatorPartitionInfo::BatchIndex())
            .batch_index);
    }
  }

  void CheckOneReader(const Table& table, const std::vector<Order>& orders) {
    std::vector<duckdb::idx_t> all(table.types.size());
    absl::c_iota(all, duckdb::idx_t{0});
    InMemoryAndThroughFiles([&] {
      duckdb::ColumnDataCollection rows{duckdb::Allocator::DefaultAllocator(),
                                        table.types};
      ReadWithOneReader(
        SortTable(table, orders, all, 3), table.types,
        [&](duckdb::DataChunk& chunk, size_t) { rows.Append(chunk); });
      ExpectSorted(table, KeysOf(table, orders), all, rows, 0, table.rows);
    });
  }

  static void ExpectSorted(const Table& table,
                           const std::vector<std::string>& keys,
                           const std::vector<duckdb::idx_t>& projection,
                           const duckdb::ColumnDataCollection& sorted,
                           size_t offset, size_t limit) {
    auto wanted = keys;
    absl::c_sort(wanted);
    offset = std::min(offset, table.rows);
    ASSERT_EQ(std::min(limit, table.rows - offset), sorted.Count());
    std::vector<bool> seen(table.rows);
    size_t place = offset;
    for (auto& chunk : sorted.Chunks()) {
      for (size_t at = 0; at != chunk.size(); ++at) {
        const auto row = chunk.GetValue(0, at).GetValue<uint64_t>();
        ASSERT_LT(row, table.rows);
        ASSERT_FALSE(seen[row]) << row;
        seen[row] = true;
        ASSERT_EQ(wanted[place], keys[row]) << place;
        ++place;
        for (size_t i = 1; i != projection.size(); ++i) {
          ASSERT_EQ(table.At(row, projection[i]).ToString(),
                    chunk.GetValue(i, at).ToString());
        }
      }
    }
  }

  void ExpectStatisticsToStop(const Table& known, const Table& table) {
    auto& context = *_connection.context;
    const auto nodes = NodesOf(
      known,
      {{0, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST},
       {1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}});
    std::unique_ptr<duckdb::Sort> sort;
    context.RunFunctionInTransaction([&] {
      sort = std::make_unique<duckdb::Sort>(context, nodes, table.types,
                                            std::vector<duckdb::idx_t>{0, 1});
    });
    const auto sink = sort->GetGlobalSinkState(context, _expected_rows);
    duckdb::ThreadContext thread{context};
    duckdb::ExecutionContext execution{context, thread, nullptr};
    const auto local = sort->GetLocalSinkState(execution);
    duckdb::InterruptState interrupt;
    duckdb::OperatorSinkInput input{*sink, *local, interrupt};
    sort->Sink(execution, *known.chunks[0], input);
    EXPECT_THROW(sort->Sink(execution, *table.chunks[0], input),
                 irs::DataCorrupted);
  }

  duckdb::Connection _connection;
  const size_t _pool = irs::Runtime::Get().Scheduler().NumberOfThreads();
  bool _has_statistics = false;
  bool _first_thread_is_alone = false;
  duckdb::idx_t _expected_rows = 0;
  std::function<void(size_t)> _before_sink = [](size_t) {};
  std::function<void()> _after_sink = [] {};
};

TEST_F(SortTest, EveryTypeAloneInEveryDirection) {
  std::mt19937_64 rng{1};
  for (const auto& type : AllTypes()) {
    SCOPED_TRACE(type.ToString());
    const auto table = MakeTable({LogicalType::UBIGINT, type}, 5000, rng);
    for (const auto direction :
         {duckdb::OrderType::ASCENDING, duckdb::OrderType::DESCENDING}) {
      for (const auto nulls : {duckdb::OrderByNullType::NULLS_FIRST,
                               duckdb::OrderByNullType::NULLS_LAST}) {
        Check(table, {{1, direction, nulls}}, {0, 1}, 2);
      }
    }
  }
}

TEST_F(SortTest, RandomMixesOfColumnsAndProjections) {
  std::mt19937_64 rng{2};
  for (size_t round = 0; round != 60; ++round) {
    SCOPED_TRACE(round);
    std::vector<LogicalType> types{LogicalType::UBIGINT};
    const size_t columns = 1 + rng() % 9;
    for (size_t i = 0; i != columns; ++i) {
      types.push_back(AllTypes()[rng() % AllTypes().size()]);
    }
    std::vector<Order> orders;
    for (size_t i = 0, count = 1 + rng() % 4; i != count; ++i) {
      orders.push_back({1 + rng() % columns,
                        rng() % 2 ? duckdb::OrderType::ASCENDING
                                  : duckdb::OrderType::DESCENDING,
                        rng() % 2 ? duckdb::OrderByNullType::NULLS_FIRST
                                  : duckdb::OrderByNullType::NULLS_LAST});
    }
    std::vector<duckdb::idx_t> projection{0};
    for (size_t i = 1; i <= columns; ++i) {
      if (rng() % 2) {
        projection.push_back(i);
      }
    }
    _connection.context->config.verify_parallelism = rng() % 2 != 0;
    _has_statistics = rng() % 2 != 0;
    Check(MakeTable(types, 1 + rng() % 9000, rng), orders, projection,
          1 + rng() % 4);
  }
}

TEST_F(SortTest, ManyPiecesOfNarrowAndWideRows) {
  std::mt19937_64 rng{3};
  const std::vector<Order> orders{
    {1, duckdb::OrderType::DESCENDING, duckdb::OrderByNullType::NULLS_LAST},
    {2, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_FIRST}};
  const std::vector<LogicalType> narrow{
    LogicalType::UBIGINT, LogicalType::INTEGER, LogicalType::BIGINT};
  Check(MakeTable(narrow, 200000, rng), orders, {0, 1, 2}, 3);
  std::vector<LogicalType> wide{LogicalType::UBIGINT, LogicalType::INTEGER,
                                LogicalType::VARCHAR};
  wide.insert(wide.end(), 6, LogicalType::HUGEINT);
  wide.push_back(LogicalType::VARCHAR);
  Check(MakeTable(wide, 100000, rng), orders, {0, 2, 5, 9}, 3);
  const std::vector<LogicalType> wide_by_texts{
    LogicalType::UBIGINT, LogicalType::INTEGER, LogicalType::BIGINT,
    LogicalType::VARCHAR};
  Check(TableOf(wide_by_texts, 100000,
                [&](size_t row, size_t i) {
                  return i == 3
                           ? Value{absl::StrCat(std::string(100, 'x'), row)}
                           : RandomValue(wide_by_texts[i], rng, 100000);
                }),
        orders, {0, 1, 3}, 3);
}

TEST_F(SortTest, SmallPiecesAreJoinedMoreThanOnce) {
  constexpr size_t kJoinedOnce = 36 * STANDARD_VECTOR_SIZE;
  constexpr size_t kJoinedTwice = 350 * STANDARD_VECTOR_SIZE;
  Run("SET threads = 64");
  Run("SET memory_limit = '200MB'");
  _connection.context->config.verify_parallelism = true;
  std::mt19937_64 rng{21};
  const std::vector<Order> orders{
    {1, duckdb::OrderType::DESCENDING, duckdb::OrderByNullType::NULLS_FIRST}};
  const auto check = [&](std::vector<LogicalType> types, size_t numbers,
                         size_t rows) {
    SCOPED_TRACE(absl::StrCat(types.back().ToString(), ", ", numbers));
    types.insert(types.end(), numbers, LogicalType::HUGEINT);
    CheckOnce(MakeTable(types, rows, rng), orders, {0, 1}, 4);
  };
  check({LogicalType::UBIGINT, LogicalType::BIGINT}, 0, kJoinedTwice);
  check({LogicalType::UBIGINT, LogicalType::VARCHAR}, 0, kJoinedTwice);
  check({LogicalType::UBIGINT, LogicalType::BIGINT, LogicalType::VARCHAR}, 6,
        kJoinedOnce);
  check({LogicalType::UBIGINT, LogicalType::BIGINT, LogicalType::VARCHAR}, 32,
        kJoinedOnce);
  CheckOnce(RepeatingTable(kJoinedTwice, 100), orders, {0, 1}, 4);
  CheckOnce(
    MakeTable({LogicalType::UBIGINT}, kJoinedTwice, rng),
    {{0, duckdb::OrderType::DESCENDING, duckdb::OrderByNullType::NULLS_LAST}},
    {0}, 4);
}

TEST_F(SortTest, FarMoreRowsAreExpectedThanCome) {
  _expected_rows = std::numeric_limits<duckdb::idx_t>::max();
  std::mt19937_64 rng{22};
  const std::vector<Order> orders{
    {1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};
  for (const size_t rows : {0, 1, 5000, 400000}) {
    Check(MakeTable({LogicalType::UBIGINT, LogicalType::BIGINT}, rows, rng),
          orders, {0, 1}, 4);
  }
  Check(MakeTable({LogicalType::UBIGINT, LogicalType::VARCHAR}, 50000, rng),
        orders, {0, 1}, 4);
}

TEST_F(SortTest, RowsMovedWithTheirTexts) {
  std::mt19937_64 rng{10};
  const std::vector<LogicalType> types{
    LogicalType::UBIGINT, LogicalType::VARCHAR, LogicalType::HUGEINT,
    LogicalType::VARCHAR};
  const std::vector<Order> orders{
    {1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};
  Check(TableOf(types, 110000,
                [&](size_t row, size_t i) {
                  const auto number = static_cast<int64_t>(rng() % 50000);
                  return i == 2 ? Value::HUGEINT(static_cast<int64_t>(row))
                                : Value{absl::StrCat("a start that all share, ",
                                                     number, " and a rest")};
                }),
        orders, {0, 1, 3}, 1);
  Check(TableOf(types, 3000,
                [&](size_t row, size_t i) {
                  return i == 2
                           ? Value::HUGEINT(static_cast<int64_t>(row))
                           : Value{absl::StrCat(rng() % 1000, " and ",
                                                std::string(900 + row, 'y'))};
                }),
        orders, {0, 1, 3}, 2);
  constexpr size_t kLongTexts = 14;
  Check(TableOf({LogicalType::UBIGINT, LogicalType::VARCHAR},
                40 * STANDARD_VECTOR_SIZE,
                [&](size_t row, size_t) {
                  const size_t chunk = row / STANDARD_VECTOR_SIZE;
                  const std::string text = absl::StrCat(rng() % 1000000);
                  return Value{chunk % (kLongTexts + 1) == kLongTexts
                                 ? text + std::string(1500, 'x')
                                 : text};
                }),
        orders, {0, 1}, 1);
}

TEST_F(SortTest, RowsThatComeInOrderKeepTheirTexts) {
  std::mt19937_64 rng{31};
  const std::vector<LogicalType> types{
    LogicalType::UBIGINT, LogicalType::BIGINT, LogicalType::VARCHAR};
  for (const auto direction :
       {duckdb::OrderType::ASCENDING, duckdb::OrderType::DESCENDING}) {
    const std::vector<Order> orders{
      {1, direction, duckdb::OrderByNullType::NULLS_LAST}};
    for (const size_t length : {0, 40, 900}) {
      SCOPED_TRACE(length);
      const auto table = TableOf(types, 30'000, [&](size_t row, size_t i) {
        const auto number = static_cast<int64_t>(row / 3);
        return i == 1 ? Value::BIGINT(direction == duckdb::OrderType::ASCENDING
                                        ? number
                                        : -number)
                      : Value{absl::StrCat(row, std::string(length, 'x'))};
      });
      Check(table, orders, {0, 1, 2}, 1);
      Check(table, orders, {0, 2}, 3);
    }
  }
}

TEST_F(SortTest, NestedKeysThatAreAlsoOutput) {
  std::mt19937_64 rng{32};
  const auto numbers = LogicalType::LIST(LogicalType::INTEGER);
  const std::vector<LogicalType> nested{
    numbers,
    LogicalType::LIST(LogicalType::VARCHAR),
    LogicalType::LIST(LogicalType::DOUBLE),
    LogicalType::ARRAY(LogicalType::BIGINT, 3),
    LogicalType::STRUCT({{"a", LogicalType::VARCHAR}, {"b", numbers}}),
    LogicalType::MAP(LogicalType::INTEGER, LogicalType::VARCHAR),
  };
  for (const auto& type : nested) {
    SCOPED_TRACE(type.ToString());
    const auto table = MakeTable({LogicalType::UBIGINT, type}, 9000, rng);
    for (const auto direction :
         {duckdb::OrderType::ASCENDING, duckdb::OrderType::DESCENDING}) {
      Check(table, {{1, direction, duckdb::OrderByNullType::NULLS_FIRST}},
            {0, 1, 1}, 3);
      Check(table,
            {{1, direction, duckdb::OrderByNullType::NULLS_LAST},
             {0, direction, duckdb::OrderByNullType::NULLS_LAST},
             {1, direction, duckdb::OrderByNullType::NULLS_LAST}},
            {0, 1}, 1);
    }
  }
}

TEST_F(SortTest, MoreRunsThanAreMergedAtOnce) {
  std::mt19937_64 rng{11};
  Run("SET threads = 2");
  Run("SET memory_limit = '100MB'");
  AlwaysSpill(true);
  std::vector<LogicalType> types{LogicalType::UBIGINT, LogicalType::BIGINT};
  types.insert(types.end(), 3, LogicalType::HUGEINT);
  const auto table =
    TableOf(types, 220 * STANDARD_VECTOR_SIZE, [&](size_t row, size_t i) {
      return i == 1 ? Value::BIGINT(static_cast<int64_t>(rng() % 200000))
                    : Value::HUGEINT(static_cast<int64_t>(row + i));
    });
  CheckOnce(
    table,
    {{1, duckdb::OrderType::DESCENDING, duckdb::OrderByNullType::NULLS_LAST}},
    {0, 1, 2, 3, 4}, 2);
}

TEST_F(SortTest, ThreadsMergeManyRunsWithLittleMemory) {
  Run("SET threads = 4");
  Run("SET memory_limit = '12MB'");
  const auto table = LongTexts(200);
  const std::vector<Order> orders{
    {1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};
  CheckOnce(table, orders, {0, 1, 2}, 4);
  Run("SET memory_limit = '24MB'");
  const auto sorted = SortTable(table, orders, {0, 1, 2}, 4);
  EXPECT_NE(0, StoredBytes());
  EXPECT_LE(2, sorted.source->MaxThreads());
  const auto files =
    duckdb::BufferManager::GetBufferManager(*_connection.context)
      .GetTemporaryFiles();
  EXPECT_LE(files.size(), 4 * 16);
}

TEST_F(SortTest, ThreadsThatJoinLateFindRoom) {
  constexpr size_t kThreads = 4;
  constexpr size_t kAlone = 11;
  Run("SET threads = 4");
  Run("SET memory_limit = '12MB'");
  const auto table = LongTexts(kThreads * (kAlone + 1));
  for (size_t round = 0; round != 4; ++round) {
    SCOPED_TRACE(round);
    absl::Notification almost_full;
    absl::BlockingCounter joined{kThreads - 1};
    std::atomic<size_t> sunk{0};
    _before_sink = [&](size_t worker) {
      if (worker != 0) {
        almost_full.WaitForNotification();
      }
    };
    _after_sink = [&] {
      const size_t at = ++sunk;
      if (at == kAlone) {
        EXPECT_EQ(0, StoredBytes());
        almost_full.Notify();
        joined.Wait();
      } else if (at > kAlone && at < kAlone + kThreads) {
        joined.DecrementCount();
      }
    };
    CheckOnce(
      table,
      {{1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}},
      {0, 1, 2}, kThreads);
  }
}

TEST_F(SortTest, ThreadsThatCollectLeaveRoomForEachOther) {
  constexpr size_t kSinks = 2;
  constexpr size_t kCollectors = 16;
  Run("SET threads = 16");
  Run("SET memory_limit = '16MB'");
  const std::vector<Order> orders{
    {1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};
  for (const size_t chunks : {16, 18, 20}) {
    SCOPED_TRACE(chunks);
    const auto table = LongTexts(chunks);
    CheckCollected(SortTable(table, orders, {0, 1, 2}, kSinks), table, orders,
                   {0, 1, 2}, kCollectors);
  }
}

TEST_F(SortTest, BlocksThatLeaveMemoryForASortCountForItsQuery) {
  constexpr size_t kMiB = size_t{1} << 20;
  constexpr size_t kBlocks = 70;
  Run("SET threads = 1");
  Run("SET memory_limit = '100MB'");
  auto& manager = duckdb::BufferManager::GetBufferManager(*_connection.context);
  std::vector<std::shared_ptr<duckdb::BlockHandle>> blocks;
  while (blocks.size() != kBlocks) {
    blocks.push_back(manager.Allocate(duckdb::MemoryTag::EXTENSION, kMiB, false)
                       .GetBlockHandle());
  }
  const auto profile =
    absl::StrCat(testing::TempDir(), "/sort_profile_", getpid(), ".json");
  Run("SET enable_profiling = 'json'");
  Run(absl::StrCat("SET profiling_output = '", profile, "'"));
  Run("SET tracked_metrics = ['system.total_bytes_spilled']");
  Run(
    "SELECT max(i) FROM (SELECT i, row_number() OVER (ORDER BY hash(i)) AS n "
    "FROM range(2000000) r(i)) q WHERE n % 2 = 0");
  Run("PRAGMA disable_profiling");
  EXPECT_LE(
    kMiB, Run(absl::StrCat("SELECT system.total_bytes_spilled FROM read_json('",
                           profile, "')")));
  std::filesystem::remove(profile);
}

TEST_F(SortTest, ADamagedTemporaryFileIsNotRead) {
  auto& context = *_connection.context;
  auto& manager = duckdb::BufferManager::GetBufferManager(context);
  const auto file = manager.CreateTemporaryRunFile(duckdb::MemoryTag::ORDER_BY);
  std::vector<duckdb::data_t> page(100000);
  for (size_t i = 0; i != page.size(); ++i) {
    page[i] = static_cast<duckdb::data_t>(i / 1000);
  }
  duckdb::AllocatedData compressed;
  const auto range =
    file->Append(context, page.data(), page.size(), compressed);
  const auto listed = manager.GetTemporaryFiles();
  const auto path = file->GetTemporaryFile().path;
  const auto found = absl::c_find_if(
    listed, [&](const auto& each) { return each.path == path; });
  ASSERT_NE(listed.end(), found);
  ASSERT_EQ(range.stored_size, found->size);

  std::vector<duckdb::data_t> read(page.size() + 1);
  file->Read(context, range, read.data(), compressed);
  ASSERT_TRUE(std::equal(page.begin(), page.end(), read.begin()));
  auto longer = range;
  ++longer.size;
  EXPECT_THROW(file->Read(context, longer, read.data(), compressed),
               irs::DataCorrupted);
  {
    std::fstream damaged{path, std::ios::in | std::ios::out | std::ios::binary};
    damaged.seekp(static_cast<std::streamoff>(range.offset));
    damaged << std::string(range.stored_size, 'x');
  }
  EXPECT_THROW(file->Read(context, range, read.data(), compressed),
               irs::DataCorrupted);
}

TEST(TemporaryCompressionTest, PagesOfEveryCodecAreReadBack) {
  using Codec = duckdb::TemporaryCompression::Codec;
  std::vector<uint64_t> page(8192);
  absl::c_iota(page, uint64_t{1} << 30);
  const auto* const bytes = duckdb::const_data_ptr_cast(page.data());
  const size_t size = page.size() * sizeof(uint64_t);
  size_t last_size = size;
  for (const auto codec :
       {Codec::LZ4, Codec::ZSTD_1, Codec::ZSTD_3, Codec::ZSTD_5}) {
    SCOPED_TRACE(static_cast<int>(codec));
    std::vector<duckdb::data_t> stored(size);
    const auto stored_size = duckdb::TemporaryCompression::Compress(
      codec, bytes, size, stored.data(), stored.size());
    ASSERT_NE(0, stored_size);
    EXPECT_GT(last_size, stored_size);
    last_size = codec == Codec::LZ4 ? stored_size : last_size;
    EXPECT_EQ(0, duckdb::TemporaryCompression::Compress(codec, bytes, size,
                                                        stored.data(), 100));
    ASSERT_NE(0, duckdb::TemporaryCompression::Compress(
                   codec, bytes, size, stored.data(), stored.size()));
    std::vector<uint64_t> read(page.size());
    auto* const to = duckdb::data_ptr_cast(read.data());
    ASSERT_TRUE(duckdb::TemporaryCompression::Decompress(
      codec, stored.data(), stored_size, to, size));
    EXPECT_EQ(page, read);
    EXPECT_FALSE(duckdb::TemporaryCompression::Decompress(
      codec, stored.data(), stored_size, to, size - 1));
  }
}

class Disk {
 public:
  using Codec = duckdb::TemporaryCompression::Codec;

  explicit Disk(Codec weakest) : _compression{weakest} {}

  Codec Write(double ns_per_byte, bool shrinks = true,
              duckdb::MemoryTag tag = duckdb::MemoryTag::HASH_TABLE) {
    constexpr size_t kPage = size_t{1} << 18;
    constexpr std::array<double, 5> kStored{1, 0.7, 0.4, 0.34, 0.32};
    constexpr std::array<double, 5> kCompress{0, 1, 3, 6, 12};
    const auto codec = _compression.Choose(tag);
    const auto level = static_cast<size_t>(codec);
    const bool shrank = shrinks && codec != Codec::NONE;
    _compression.Note(tag, codec, shrank, kPage,
                      static_cast<int64_t>(kCompress[level] * kPage),
                      static_cast<int64_t>(
                        ns_per_byte * (shrank ? kStored[level] : 1) * kPage));
    return codec;
  }

  Codec MostUsed(double ns_per_byte) {
    std::array<size_t, 5> used{};
    for (size_t i = 0; i != 4000; ++i) {
      ++used[static_cast<size_t>(Write(ns_per_byte))];
    }
    return static_cast<Codec>(absl::c_max_element(used) - used.begin());
  }

 private:
  duckdb::TemporaryCompression _compression;
};

TEST(TemporaryCompressionTest, SlowDisksGetStrongerCodecs) {
  using Codec = Disk::Codec;
  for (const auto weakest : {Codec::NONE, Codec::LZ4}) {
    SCOPED_TRACE(static_cast<int>(weakest));
    Disk disk{weakest};
    EXPECT_EQ(Codec::LZ4, disk.Write(1));
    EXPECT_EQ(Codec::LZ4, disk.MostUsed(1));
    EXPECT_EQ(Codec::ZSTD_1, disk.MostUsed(20));
    EXPECT_LE(Codec::ZSTD_1, disk.MostUsed(500));
    EXPECT_EQ(Codec::LZ4, disk.MostUsed(1));
    EXPECT_EQ(weakest, disk.MostUsed(0.1));
    EXPECT_EQ(Codec::ZSTD_1, disk.MostUsed(20));
  }
}

TEST(TemporaryCompressionTest, DataThatDoesntShrinkIsSeldomTried) {
  using Codec = Disk::Codec;
  Disk disk{Codec::LZ4};
  size_t tried = 0;
  for (size_t i = 0; i != 1600; ++i) {
    tried += disk.Write(1, false) != Codec::NONE;
  }
  EXPECT_LE(1600 / 16, tried);
  EXPECT_GE(1600 / 16 + 8, tried);
  EXPECT_EQ(Codec::LZ4, disk.Write(1, true, duckdb::MemoryTag::WINDOW));
  while (disk.Write(1) == Codec::NONE) {
  }
  for (size_t i = 0; i != 100; ++i) {
    ASSERT_EQ(Codec::LZ4, disk.Write(1));
  }
}

TEST_F(SortTest, OnlyPagesThatDontShrinkAreStoredAsTheyAre) {
  auto& context = *_connection.context;
  auto& manager = duckdb::BufferManager::GetBufferManager(context);
  const auto file = manager.CreateTemporaryRunFile(duckdb::MemoryTag::ORDER_BY);
  std::mt19937_64 rng{13};
  std::vector<uint64_t> shrinks(4096);
  std::vector<uint64_t> stays(4096);
  absl::c_iota(shrinks, uint64_t{1} << 40);
  absl::c_generate(stays, std::ref(rng));
  duckdb::AllocatedData compressed;
  for (size_t round = 0; round != 200; ++round) {
    SCOPED_TRACE(round);
    for (auto* const page : {&shrinks, &stays}) {
      const size_t bytes = page->size() * sizeof(uint64_t);
      const auto range = file->Append(
        context, reinterpret_cast<duckdb::data_ptr_t>(page->data()), bytes,
        compressed);
      ASSERT_EQ(page == &shrinks, range.IsCompressed());
      ASSERT_LE(range.stored_size, bytes);
      std::vector<uint64_t> read(page->size());
      file->Read(context, range,
                 reinterpret_cast<duckdb::data_ptr_t>(read.data()), compressed);
      ASSERT_EQ(*page, read);
    }
  }
}

TEST_F(SortTest, AFileGoesWithItsLastPage) {
  constexpr size_t kPages = 8;
  constexpr size_t kValues = size_t{1} << 14;
  constexpr size_t kPageBytes = kValues * sizeof(uint64_t);
  auto& context = *_connection.context;
  irs::RunFiles files{context, 2};
  std::mt19937_64 rng{22};
  duckdb::AllocatedData compressed;
  std::vector<std::vector<uint64_t>> written(kPages);
  std::vector<irs::SpilledPage> pages(kPages);
  const auto write = [&](size_t i) {
    auto file = files.FileOf(i, kPages);
    pages[i].range = file->Append(
      context, reinterpret_cast<duckdb::data_ptr_t>(written[i].data()),
      kPageBytes, compressed);
    pages[i].file = std::move(file);
  };
  for (size_t i = 0; i != kPages; ++i) {
    written[i].resize(kValues);
    absl::c_generate(written[i], std::ref(rng));
    write(i);
  }
  EXPECT_EQ(pages[0].file, pages[3].file);
  EXPECT_NE(pages[3].file, pages[4].file);
  EXPECT_EQ(pages[4].file, files.FileOf(0, 1));
  const auto path = pages[0].file->GetTemporaryFile().path;
  EXPECT_EQ(kPages * kPageBytes, StoredBytes());
  for (const size_t i : {0, 1, 3}) {
    pages[i].file.reset();
  }
  EXPECT_EQ(kPages * kPageBytes, StoredBytes());
  EXPECT_TRUE(std::filesystem::exists(path));
  pages[2].file.reset();
  EXPECT_EQ(kPages / 2 * kPageBytes, StoredBytes());
  EXPECT_FALSE(std::filesystem::exists(path));
  write(1);
  EXPECT_NE(path, pages[1].file->GetTemporaryFile().path);
  EXPECT_EQ((kPages / 2 + 1) * kPageBytes, StoredBytes());
  for (const size_t i : {1, 4, 5, 6, 7}) {
    std::vector<uint64_t> read(kValues);
    pages[i].file->Read(context, pages[i].range,
                        reinterpret_cast<duckdb::data_ptr_t>(read.data()),
                        compressed);
    EXPECT_EQ(written[i], read);
  }
}

TEST_F(SortTest, SmallRunsShareTheirFiles) {
  std::mt19937_64 rng{31};
  Run("SET threads = 4");
  _connection.context->config.verify_parallelism = true;
  AlwaysSpill(true);
  const auto table = MakeTable({LogicalType::UBIGINT, LogicalType::BIGINT},
                               80 * STANDARD_VECTOR_SIZE, rng);
  const auto sorted = SortTable(
    table,
    {{1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}},
    {0, 1}, 4);
  if (StoredBytes() == 0) {
    GTEST_SKIP() << "needs fault points";
  }
  const auto files =
    duckdb::BufferManager::GetBufferManager(*_connection.context)
      .GetTemporaryFiles();
  EXPECT_LE(files.size(), 16);
}

TEST_F(SortTest, AFullDiskLeavesRowsInMemory) {
  std::mt19937_64 rng{32};
  Run("SET max_temp_directory_size = '1MB'");
  AlwaysSpill(true);
  const auto table =
    MakeTable({LogicalType::UBIGINT, LogicalType::BIGINT, LogicalType::HUGEINT},
              200 * STANDARD_VECTOR_SIZE, rng);
  const std::vector<Order> orders{
    {1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};
  for (const size_t threads : {1, 4}) {
    SCOPED_TRACE(threads);
    CheckOnce(table, orders, {0, 1, 2}, threads);
    const auto places = SinkTable(table, orders, {0, 1, 2}, threads);
    EXPECT_GE(1000000, StoredBytes());
    EXPECT_EQ(table.rows, MergeRows(places, threads)->Size());
    EXPECT_GE(1000000, StoredBytes());
  }
  Run("RESET max_temp_directory_size");
}

TEST_F(SortTest, ReadRowsGiveTheirDiskSpaceBack) {
  std::mt19937_64 rng{23};
  Run("SET memory_limit = '8GB'");
  _connection.context->config.verify_parallelism = true;
  AlwaysSpill(true);
  const auto table =
    TableOf({LogicalType::UBIGINT, LogicalType::BIGINT, LogicalType::HUGEINT,
             LogicalType::HUGEINT},
            250 * STANDARD_VECTOR_SIZE, [&](size_t, size_t i) {
              return i == 1 ? Value::BIGINT(static_cast<int64_t>(rng()))
                            : Value::HUGEINT(duckdb::hugeint_t{
                                static_cast<int64_t>(rng() >> 1), rng()});
            });
  const std::vector<Order> orders{
    {1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};
  const duckdb::optional_idx no_batches;
  const duckdb::optional_idx vectors{STANDARD_VECTOR_SIZE};
  for (const auto& [query_threads, batch_size] :
       std::vector<std::pair<int, duckdb::optional_idx>>{
         {4, no_batches}, {4, vectors}, {1, no_batches}}) {
    SCOPED_TRACE(absl::StrCat("threads ", query_threads, ", batches ",
                              batch_size.IsValid()));
    Run(absl::StrCat("SET threads = ", query_threads));
    for (const bool has_slow_reader : {false, true}) {
      SCOPED_TRACE(has_slow_reader);
      const auto sorted = SortTable(table, orders, {0, 1}, 4, batch_size);
      const size_t all = StoredBytes();
      if (all == 0) {
        GTEST_SKIP() << "needs fault points";
      }
      OnThreads(1, [&](size_t, duckdb::ExecutionContext& execution) {
        const auto& sort = *sorted.sort;
        duckdb::InterruptState interrupt;
        size_t read = 0;
        duckdb::DataChunk chunk;
        chunk.Initialize(duckdb::Allocator::DefaultAllocator(),
                         {LogicalType::UBIGINT, LogicalType::BIGINT});
        const auto next = [&](duckdb::LocalSourceState& reader) {
          duckdb::OperatorSourceInput input{*sorted.source, reader, interrupt};
          chunk.Reset();
          const auto result = sort.GetData(execution, chunk, input);
          read += chunk.size();
          return result != duckdb::SourceResultType::FINISHED;
        };
        const auto slow = sort.GetLocalSourceState(execution, *sorted.source);
        if (has_slow_reader) {
          ASSERT_TRUE(next(*slow));
        }
        const auto fast = sort.GetLocalSourceState(execution, *sorted.source);
        while (next(*fast)) {
          if (has_slow_reader) {
            ASSERT_EQ(all, StoredBytes()) << read;
          } else if (read >= table.rows / 10 * 9) {
            ASSERT_LE(StoredBytes(), all / 2) << read;
          } else if (read >= table.rows / 2) {
            ASSERT_LE(StoredBytes(), all - all / 5) << read;
          }
        }
        if (has_slow_reader) {
          EXPECT_EQ(all, StoredBytes());
          while (next(*slow)) {
          }
        }
        EXPECT_EQ(table.rows, read);
      });
      EXPECT_EQ(0, StoredBytes());
    }
  }
}

const std::vector<Order> kByPlace{
  {1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};

TEST_F(SortTest, ThreadsReadSortedRowsAtAnyPlace) {
  const auto table = RowsAndTheirPlaces();
  for (const char* const limit : {"8GB", "1GB", "50MB"}) {
    SCOPED_TRACE(limit);
    Run(absl::StrCat("SET memory_limit = '", limit, "'"));
    InMemoryAndThroughFiles([&] {
      const auto sorted = SinkTable(table, kByPlace, {0, 1, 2, 3}, 4);
      AlwaysSpill(false);
      const auto rows = MergeRows(sorted, 4);
      ASSERT_NO_FATAL_FAILURE(CheckPlaces(*rows, table, 4));
      EXPECT_EQ(limit == std::string_view{"50MB"}, StoredBytes() != 0);
    });
  }
}

TEST_F(SortTest, OnlyTheThreadsThatFitIntoTheMemoryMergeSortedRows) {
  const auto table = RowsAndTheirPlaces();
  Run("SET memory_limit = '1GB'");
  _connection.context->config.verify_parallelism = true;
  AlwaysSpill(true);
  const auto sorted = SinkTable(table, kByPlace, {0, 1, 2, 3}, 4);
  if (StoredBytes() == 0) {
    GTEST_SKIP() << "needs fault points";
  }
  AlwaysSpill(false);
  Run("SET memory_limit = '20MB'");
  constexpr size_t kThreads = 16;
  const auto rows = MergeRows(sorted, kThreads);
  ASSERT_LT(rows->Tasks(), kThreads);
  EXPECT_LE(duckdb::BufferManager::GetBufferManager(*_connection.context)
              .GetTemporaryFiles()
              .size(),
            rows->Tasks());
  ASSERT_NO_FATAL_FAILURE(CheckPlaces(*rows, table, 4));
}

TEST_F(SortTest, SortedRowsGiveTheirMemoryToOthers) {
  const auto table = RowsAndTheirPlaces();
  Run("SET memory_limit = '1GB'");
  AlwaysSpill(true);
  const auto sorted = SinkTable(table, kByPlace, {0, 1, 2, 3}, 4);
  if (StoredBytes() == 0) {
    GTEST_SKIP() << "needs fault points";
  }
  AlwaysSpill(false);
  const auto rows = MergeRows(sorted, 4);
  EXPECT_EQ(0, StoredBytes());
  Run("SET memory_limit = '20MB'");
  EXPECT_FALSE(duckdb::BufferManager::GetBufferManager(*_connection.context)
                 .GetTemporaryFiles()
                 .empty());
  ASSERT_NO_FATAL_FAILURE(CheckPlaces(*rows, table, 4));
}

TEST_F(SortTest, MemoryOfASortIsCountedAsSuch) {
  const auto table = RowsAndTheirPlaces();
  const auto sorting = [] {
    return duckdb::BufferPool::Get().GetTagMemory(duckdb::MemoryTag::ORDER_BY);
  };
  const auto before = sorting();
  {
    Run("SET memory_limit = '8GB'");
    const auto sorted = SinkTable(table, kByPlace, {0, 1, 2, 3}, 4);
    const auto collected = sorting() - before;
    EXPECT_GE(collected, table.rows * 200);
    const auto rows = MergeRows(sorted, 4);
    EXPECT_GE(sorting() - before,
              collected + table.rows * sizeof(irs::ordering::WordRow));
  }
  EXPECT_EQ(before, sorting());
}

TEST_F(SortTest, SortedRowsThatTakeMuchMemoryGiveItToOthers) {
  const auto table = RowsAndTheirPlaces();
  const auto files = [&] {
    return duckdb::BufferManager::GetBufferManager(*_connection.context)
      .GetTemporaryFiles();
  };
  Run("SET memory_limit = '1GB'");
  const auto sorted = SinkTable(table, kByPlace, {0, 1, 2, 3}, 4);
  const auto rows = MergeRows(sorted, 4);
  EXPECT_TRUE(files().empty());
  ASSERT_NO_FATAL_FAILURE(CheckPlaces(*rows, table, 4));
  EXPECT_TRUE(files().empty());
  Run("SET memory_limit = '20MB'");
  EXPECT_FALSE(files().empty());
  ASSERT_NO_FATAL_FAILURE(CheckPlaces(*rows, table, 4));
}

class RunsOfRows {
 public:
  using WordRow = irs::ordering::WordRow;
  using Placed = irs::RowUnit::Rows;

  RunsOfRows(duckdb::ClientContext& context,
             const std::vector<LogicalType>& types,
             duckdb::OrderModifiers modifiers)
    : _context{context},
      _columns{NodesOf(types[1], modifiers), types, AllOf(types),
               irs::KeyedRows::Texts::Packed},
      _format{context, _columns} {}

  const irs::RowFormat& Format() const { return _format; }

  template<typename Use>
  void Sort(const Table& table, bool streams, Placed placed, Use use) const {
    auto& allocator = duckdb::Allocator::DefaultAllocator();
    duckdb::DataChunk keys;
    keys.InitializeEmpty(_columns.OrderTypes());
    duckdb::DataChunk rows;
    _columns.Initialize(allocator, rows);
    irs::RowUnit unit{_format, allocator};
    for (const auto& chunk : table.chunks) {
      keys.data[0].Reference(chunk->data[1]);
      keys.SetChildCardinality(chunk->size());
      _columns.Fill(*chunk, keys, rows);
      unit.Append(rows, table.rows, streams);
    }
    unit.Sort();
    const auto piece = unit.TakeFirst(unit.Size(), streams, placed);
    std::vector<WordRow> sorted(piece.size);
    for (size_t row = 0; row != sorted.size(); ++row) {
      sorted[row].row = piece.Row(row);
    }
    use(piece, sorted);
  }

  std::vector<irs::SpilledPage> Write(std::span<const WordRow> rows,
                                      size_t page_bytes) const {
    const std::shared_ptr<duckdb::TemporaryRunFile> file =
      duckdb::BufferManager::GetBufferManager(_context).CreateTemporaryRunFile(
        duckdb::MemoryTag::ORDER_BY);
    irs::RunWriter writer{_context, _format, file, page_bytes};
    writer.Add(rows);
    writer.Finish();
    return writer.TakePages();
  }

  irs::SpilledRun RunOf(const Table& table, size_t page_bytes) const {
    irs::SpilledRun run;
    Sort(table, true, Placed::Copied, [&](const auto& piece, const auto& rows) {
      run.ranges = piece.ranges;
      run.Add(Write(rows, page_bytes));
    });
    return run;
  }

 private:
  static std::vector<duckdb::BoundOrderByNode> NodesOf(
    const LogicalType& key, duckdb::OrderModifiers modifiers) {
    std::vector<duckdb::BoundOrderByNode> nodes;
    nodes.emplace_back(
      modifiers.order_type, modifiers.null_type,
      std::make_unique<duckdb::BoundReferenceExpression>(key, 1));
    return nodes;
  }
  static std::vector<duckdb::idx_t> AllOf(
    const std::vector<LogicalType>& types) {
    std::vector<duckdb::idx_t> all(types.size());
    absl::c_iota(all, duckdb::idx_t{0});
    return all;
  }

  duckdb::ClientContext& _context;
  irs::KeyedRows _columns;
  irs::RowFormat _format;
};

constexpr duckdb::OrderModifiers OrderOf(bool falls) {
  return falls ? duckdb::OrderModifiers{duckdb::OrderType::DESCENDING,
                                        duckdb::OrderByNullType::NULLS_FIRST}
               : duckdb::OrderModifiers{duckdb::OrderType::ASCENDING,
                                        duckdb::OrderByNullType::NULLS_LAST};
}

std::string TextFrom(std::mt19937_64& rng, size_t most) {
  std::string text(rng() % (most + 1), 'a');
  absl::c_generate(text, [&] { return static_cast<char>('a' + rng() % 3); });
  return text;
}

TEST_F(SortTest, PagesOfFilesHoldNothingUnwrittenAndLeaveOnlyKeysInMemory) {
  using Placed = RunsOfRows::Placed;
  const auto check = [&](const Table& table, bool streams, Placed placed) {
    const RunsOfRows runs{*_connection.context, table.types, OrderOf(false)};
    const auto& format = runs.Format();
    runs.Sort(table, streams, placed, [&](const auto&, const auto& sorted) {
      size_t written = 0;
      for (const auto& page : runs.Write(sorted, size_t{1} << 18)) {
        const auto key = format.SortKeyOf(sorted[written].row);
        ASSERT_EQ(key, format.SortKeyOf(page.first_row.Least()));
        ASSERT_EQ(page.first_row.Least(), page.first_row.Most());
        ASSERT_LE(page.first_row.Bytes(), format.Width() + key.size() + 8);
        written += page.rows;
      }
      ASSERT_EQ(table.rows, written);
    });
  };
  std::mt19937_64 rng{12};
  constexpr size_t kRows = 2 * STANDARD_VECTOR_SIZE + 100;
  for (const auto& [streams, placed] :
       std::vector<std::pair<bool, Placed>>{{false, Placed::Copied},
                                            {true, Placed::Copied},
                                            {false, Placed::InBlocks},
                                            {true, Placed::InBlocks},
                                            {false, Placed::Collected}}) {
    std::vector<LogicalType> all{LogicalType::UBIGINT};
    for (const auto& type : AllTypes()) {
      SCOPED_TRACE(type.ToString());
      ASSERT_NO_FATAL_FAILURE(check(
        MakeTable({LogicalType::UBIGINT, type}, kRows, rng), streams, placed));
      all.push_back(type);
    }
    ASSERT_NO_FATAL_FAILURE(check(MakeTable(all, kRows, rng), streams, placed));
  }
}

TEST_F(SortTest, PagesKeepOnlyBoundsOfLongKeysInMemory) {
  constexpr size_t kPageBytes = size_t{1} << 14;
  constexpr size_t kKept = 264;
  std::mt19937_64 rng{41};
  const std::array starts{std::string{}, std::string(kKept - 4, 'x'),
                          std::string(kKept + 100, 'x'),
                          std::string(kKept + 100, '\xFF')};
  for (const auto& start : starts) {
    for (const bool falls : {false, true}) {
      SCOPED_TRACE(absl::StrCat(start.size(), " bytes shared", falls));
      const auto table = TableOf(
        {LogicalType::UBIGINT, LogicalType::BLOB}, 1000, [&](size_t, size_t) {
          return Value::BLOB_RAW(absl::StrCat(start, TextFrom(rng, 6000)));
        });
      const RunsOfRows runs{*_connection.context, table.types, OrderOf(falls)};
      runs.Sort(table, true, RunsOfRows::Placed::Copied,
                [&](const auto& piece, const auto& sorted) {
                  const auto plan = runs.Format().PlanFor(piece.ranges);
                  const auto keys = plan.SortKeys();
                  const auto is_less = keys.LessFrom(0);
                  size_t written = 0;
                  size_t cut = 0;
                  for (const auto& page : runs.Write(sorted, kPageBytes)) {
                    const auto first = keys.ItemOf(sorted[written].row);
                    const auto least = keys.ItemOf(page.first_row.Least());
                    const auto most = keys.ItemOf(page.first_row.Most());
                    ASSERT_FALSE(is_less(first, least));
                    ASSERT_FALSE(is_less(most, first));
                    if (least.row != most.row) {
                      ASSERT_TRUE(is_less(least, first));
                      ASSERT_TRUE(is_less(first, most));
                      ASSERT_LE(page.first_row.Bytes(),
                                2 * (runs.Format().Width() + kKept + 16));
                      ++cut;
                    }
                    written += page.rows;
                  }
                  ASSERT_EQ(table.rows, written);
                  ASSERT_EQ(start.ends_with('\xFF'), cut == 0);
                });
    }
  }
}

TEST_F(SortTest, RunsOfLongKeysLeaveLittleInMemory) {
  constexpr size_t kRows = 800;
  constexpr size_t kText = 100000;
  std::mt19937_64 rng{46};
  const auto table = TableOf(
    {LogicalType::UBIGINT, LogicalType::VARCHAR}, kRows, [&](size_t, size_t) {
      return Value{absl::StrCat(absl::Hex(rng(), absl::kZeroPad16),
                                std::string(kText, 'x'))};
    });
  const std::vector<Order> orders{
    {1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};
  AlwaysSpill(true);
  const auto used = [] { return duckdb::BufferPool::Get().GetUsedMemory(); };
  const auto before = used();
  {
    const auto sorted = SinkTable(table, orders, {0, 1}, 2);
    EXPECT_LE(used(), before + kRows * kText / 64);
  }
  CheckOnce(table, orders, {0, 1}, 2);
  AlwaysSpill(false);
}

TEST_F(SortTest, PartsOfRunsWithSmallPages) {
  constexpr size_t kRuns = 3;
  constexpr size_t kRows = 8000;
  struct Case {
    const char* name;
    LogicalType type;
    std::function<Value(std::mt19937_64&)> value;
  };
  const std::string shared(400, 'x');
  const auto cases = std::to_array<Case>({
    {"many numbers", LogicalType::BIGINT,
     [](auto& rng) { return Value::BIGINT(rng() % 100000); }},
    {"three numbers", LogicalType::BIGINT,
     [](auto& rng) { return Value::BIGINT(rng() % 3); }},
    {"texts with one long start", LogicalType::VARCHAR,
     [&](auto& rng) { return Value{absl::StrCat(shared, TextFrom(rng, 40))}; }},
    {"texts with a few long starts", LogicalType::VARCHAR,
     [&](auto& rng) {
       return Value{absl::StrCat(TextFrom(rng, 2), shared, TextFrom(rng, 40))};
     }},
  });
  std::mt19937_64 rng{42};
  for (const auto& [name, type, value] : cases) {
    std::vector<Table> tables;
    for (size_t run = 0; run != kRuns; ++run) {
      tables.push_back(TableOf({LogicalType::UBIGINT, type}, kRows,
                               [&](size_t, size_t) { return value(rng); }));
    }
    for (const bool falls : {false, true}) {
      const RunsOfRows runs{*_connection.context, tables[0].types,
                            OrderOf(falls)};
      const auto& format = runs.Format();
      std::vector<std::string> expected;
      for (const auto& table : tables) {
        runs.Sort(table, true, RunsOfRows::Placed::Copied,
                  [&](const auto&, const auto& sorted) {
                    for (const auto& row : sorted) {
                      expected.push_back(format.SortKeyOf(row.row));
                    }
                  });
      }
      absl::c_sort(expected);
      for (const size_t rows_of_page : {3, 100}) {
        SCOPED_TRACE(absl::StrCat(name, ", falls: ", falls, ", ", rows_of_page,
                                  " rows of a page"));
        const size_t page_bytes =
          rows_of_page *
          (format.Width() + (type.id() == duckdb::LogicalTypeId::VARCHAR
                               ? shared.size() + 30
                               : 0));
        const irs::RowRange range{.begin = 1234, .end = expected.size() - 777};
        for (const auto& parts :
             {irs::MergeParts{.count = 9, .range = range},
              irs::MergeParts{
                .exact_rows = 1500, .batch_rows = 1500, .range = range}}) {
          SCOPED_TRACE(
            absl::StrCat("exact rows of a part: ", parts.exact_rows));
          irs::SpilledRuns spilled;
          for (const auto& table : tables) {
            spilled.push_back(runs.RunOf(table, page_bytes));
          }
          irs::RowMerge merge{
            *_connection.context, format, {}, std::move(spilled), parts};
          ASSERT_GT(merge.Parts(), 1);
          std::vector<std::vector<std::string>> found(merge.Parts());
          std::atomic<size_t> next_part{0};
          OnThreads(4, [&](size_t, duckdb::ExecutionContext&) {
            irs::RowMerge::Scan::Buffers buffers;
            std::vector<irs::ordering::WordRow> rows(700);
            for (size_t part; (part = next_part.fetch_add(1)) < found.size();) {
              irs::RowMerge::Scan scan{merge, part, buffers};
              if (parts.exact_rows != 0) {
                ASSERT_EQ(range.begin + part * parts.exact_rows, scan.First());
              }
              while (const size_t count = scan.Next(rows)) {
                for (const auto& row : std::span{rows}.first(count)) {
                  found[part].push_back(format.SortKeyOf(row.row));
                }
                scan.Forget();
              }
              scan.Finish();
            }
          });
          size_t at = range.begin;
          for (const auto& part : found) {
            for (const auto& key : part) {
              ASSERT_EQ(expected[at], key) << at;
              ++at;
            }
          }
          ASSERT_EQ(range.end, at);
        }
      }
    }
  }
}

TEST_F(SortTest, OneLongTextManyTimesLeavesTheMergeItsParts) {
  constexpr size_t kRuns = 8;
  constexpr size_t kRows = 8000;
  constexpr size_t kPageBytes = size_t{1} << 14;
  constexpr size_t kParts = 9;
  Run("SET threads = 2");
  std::mt19937_64 rng{47};
  const std::string repeated(400, 'm');
  std::vector<std::string> expected;
  std::vector<Table> tables;
  for (size_t run = 0; run != kRuns; ++run) {
    tables.push_back(TableOf(
      {LogicalType::UBIGINT, LogicalType::VARCHAR}, kRows,
      [&](size_t row, size_t) {
        return Value{run == 3 && row % 80 == 0 ? repeated : TextFrom(rng, 40)};
      }));
  }
  const RunsOfRows runs{*_connection.context, tables[0].types, OrderOf(false)};
  const auto& format = runs.Format();
  irs::SpilledRuns spilled;
  for (const auto& table : tables) {
    runs.Sort(table, true, RunsOfRows::Placed::Copied,
              [&](const auto&, const auto& sorted) {
                for (const auto& row : sorted) {
                  expected.push_back(format.SortKeyOf(row.row));
                }
              });
    spilled.push_back(runs.RunOf(table, kPageBytes));
  }
  absl::c_sort(expected);
  irs::RowMerge merge{
    *_connection.context, format, {}, std::move(spilled), {.count = kParts}};
  EXPECT_GT(merge.Parts(), 2);
  irs::RowMerge::Scan::Buffers buffers;
  std::vector<irs::ordering::WordRow> rows(700);
  size_t at = 0;
  for (size_t part = 0; part != merge.Parts(); ++part) {
    irs::RowMerge::Scan scan{merge, part, buffers};
    while (const size_t count = scan.Next(rows)) {
      for (const auto& row : std::span{rows}.first(count)) {
        ASSERT_EQ(expected[at], format.SortKeyOf(row.row)) << at;
        ++at;
      }
      scan.Forget();
    }
    scan.Finish();
  }
  EXPECT_EQ(expected.size(), at);
  Run("RESET threads");
}

TEST_F(SortTest, SearchesAmongPagesOfLongKeys) {
  constexpr size_t kRows = 4000;
  std::mt19937_64 rng{43};
  for (const size_t shared : {0, 9000}) {
    for (const bool falls : {false, true}) {
      SCOPED_TRACE(absl::StrCat(shared, " bytes shared, falls: ", falls));
      const auto table =
        TableOf({LogicalType::UBIGINT, LogicalType::VARCHAR}, kRows,
                [&](size_t, size_t) {
                  return Value{absl::StrCat(std::string(shared, 'x'),
                                            TextFrom(rng, 5000))};
                });
      const auto modifiers = OrderOf(falls);
      const std::vector<Order> orders{
        {1, modifiers.order_type, modifiers.null_type}};
      AlwaysSpill(true);
      const auto sorted = SinkTable(table, orders, {0, 1}, 3);
      const auto rows = MergeRows(sorted, 3);
      AlwaysSpill(false);
      auto expected = KeysOf(table, orders);
      absl::c_sort(expected);
      irs::SortedRows::Reader reader{*rows};
      for (size_t row = 0; row != kRows; ++row) {
        ASSERT_EQ(expected[row], rows->Format().SortKeyOf(reader.At(row).row))
          << "row " << row;
        reader.Forget();
      }
      for (size_t i = 0; i != 300; ++i) {
        const auto probe = expected[rng() % kRows];
        const size_t from = rng() % 3 == 0 ? rng() % kRows : 0;
        const size_t end =
          rng() % 3 == 0 ? from + rng() % (kRows - from) : kRows;
        const auto before = static_cast<size_t>(
          absl::c_lower_bound(expected, probe) - expected.begin());
        ASSERT_EQ(
          std::clamp(before, from, std::max(from, end)),
          reader.RowsBefore(from, end, [&](const irs::ordering::WordRow& row) {
            return rows->Format().SortKeyOf(row.row) < probe;
          }));
        if (i % 20 == 0) {
          reader.Forget();
        }
      }
    }
  }
}

TEST_F(SortTest,
       NestedKeysAreStoredBesideTheirKeysOnlyWhereThoseLoseSomething) {
  constexpr size_t kRows = 6 * STANDARD_VECTOR_SIZE;
  constexpr size_t kNumbers = 32;
  const auto lossy = std::to_array<Value>(
    {Value::DOUBLE(-0.0),
     Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()),
     Value::DOUBLE(-std::numeric_limits<double>::quiet_NaN())});
  const auto numbers = LogicalType::LIST(LogicalType::DOUBLE);
  const auto spans = LogicalType::LIST(LogicalType::INTERVAL);
  std::mt19937_64 rng{44};
  const auto table_with = [&](size_t lossy_chunk) {
    return TableOf(
      {LogicalType::UBIGINT, numbers}, kRows, [&](size_t row, size_t) {
        if (row % 97 == 0) {
          return Value{numbers};
        }
        std::vector<Value> values;
        for (size_t i = 0; i != kNumbers; ++i) {
          values.push_back(Value::DOUBLE(static_cast<double>(rng() % 4)));
        }
        if (row / STANDARD_VECTOR_SIZE == lossy_chunk && row % 5 == 0) {
          values[rng() % kNumbers] = lossy[rng() % lossy.size()];
        }
        return Value::LIST(LogicalType::DOUBLE, std::move(values));
      });
  };
  const auto exact = table_with(kRows);
  const auto mixed = table_with(3);
  for (const bool falls : {false, true}) {
    const auto modifiers = OrderOf(falls);
    const std::vector<Order> orders{
      {1, modifiers.order_type, modifiers.null_type}};
    Check(exact, orders, {0, 1}, 3);
    Check(mixed, orders, {0, 1}, 3);
    Check(mixed, orders, {0}, 3);
    const RunsOfRows runs{*_connection.context, exact.types, modifiers};
    const auto bytes = runs.RunOf(exact, size_t{1} << 18).bytes;
    constexpr size_t kKeyBytes = kNumbers * (1 + sizeof(double)) + 2;
    constexpr size_t kChunkOfValues =
      STANDARD_VECTOR_SIZE * kNumbers * sizeof(double);
    EXPECT_LE(bytes, kRows * (runs.Format().Width() + kKeyBytes + 8));
    EXPECT_GE(runs.RunOf(mixed, size_t{1} << 18).bytes,
              bytes + kChunkOfValues * 9 / 10);
  }
  Check(
    TableOf({LogicalType::UBIGINT, spans}, kRows,
            [&](size_t row, size_t) {
              const auto months = static_cast<int32_t>(rng() % 3);
              const bool is_normal = row < kRows / 2;
              return Value::LIST(
                LogicalType::INTERVAL,
                {Value::INTERVAL(is_normal ? months : 0,
                                 is_normal ? 0 : 30 * months, 0)});
            }),
    {{1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST},
     {0, duckdb::OrderType::DESCENDING, duckdb::OrderByNullType::NULLS_LAST}},
    {0, 1}, 3);
}

TEST_F(SortTest, PiecesInBlocksGiveTheirMemoryBack) {
  std::mt19937_64 rng{25};
  const auto table =
    TableOf({LogicalType::UBIGINT, LogicalType::BIGINT, LogicalType::VARCHAR},
            200 * STANDARD_VECTOR_SIZE, [&](size_t, size_t i) {
              return i == 1 ? Value::BIGINT(static_cast<int64_t>(rng()))
                            : Value{std::string(40 + rng() % 60, 'x')};
            });
  const std::vector<Order> orders{
    {1, duckdb::OrderType::DESCENDING, duckdb::OrderByNullType::NULLS_LAST}};
  Run("SET threads = 4");
  for (const char* const limit : {"100MB", "60MB"}) {
    SCOPED_TRACE(limit);
    Run(absl::StrCat("SET memory_limit = '", limit, "'"));
    CheckOnce(table, orders, {0, 1, 2}, 4);
    CheckOnce(table, orders, {0, 1, 2}, 4, STANDARD_VECTOR_SIZE);
    const auto sorted = SortTable(table, orders, {0, 1, 2}, 4);
    const auto used = [&] { return duckdb::BufferPool::Get().GetUsedMemory(); };
    const auto held = used();
    size_t read = 0;
    size_t in_the_middle = held;
    OnThreads(1, [&](size_t, duckdb::ExecutionContext& execution) {
      const auto& sort = *sorted.sort;
      duckdb::InterruptState interrupt;
      auto local = sort.GetLocalSourceState(execution, *sorted.source);
      duckdb::OperatorSourceInput input{*sorted.source, *local, interrupt};
      duckdb::DataChunk chunk;
      chunk.Initialize(duckdb::Allocator::DefaultAllocator(), table.types);
      while (sort.GetData(execution, chunk, input) !=
             duckdb::SourceResultType::FINISHED) {
        read += chunk.size();
        if (read < table.rows / 4 * 3) {
          in_the_middle = used();
        }
        chunk.Reset();
      }
    });
    EXPECT_EQ(table.rows, read);
    EXPECT_LT(in_the_middle + (size_t{4} << 20), held);
  }
}

TEST_F(SortTest, VectorsAndRowsPackAKeyTheSameWay) {
  constexpr size_t kRows = STANDARD_VECTOR_SIZE;
  auto& context = *_connection.context;
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  const auto check = [&](const Table& table, const std::vector<Order>& orders) {
    const auto nodes = NodesOf(table, orders);
    const std::vector<duckdb::idx_t> projection{0};
    const irs::KeyedRows columns{nodes, table.types, projection,
                                 irs::KeyedRows::Texts::Packed};
    const irs::RowFormat format{context, columns};
    duckdb::ExpressionExecutor executor{context};
    for (const auto& node : nodes) {
      executor.AddExpression(*node.expression);
    }
    duckdb::DataChunk values;
    values.Initialize(allocator, columns.OrderTypes());
    executor.Execute(*table.chunks[0], values);
    duckdb::DataChunk rows;
    columns.Initialize(allocator, rows);
    columns.Fill(*table.chunks[0], values, rows);
    duckdb::SelectionVector backwards{kRows};
    for (size_t row = 0; row != kRows; ++row) {
      backwards.set_index(row, kRows - 1 - row);
    }
    duckdb::DataChunk reversed;
    reversed.InitializeEmpty(columns.Types());
    reversed.Slice(rows, backwards, kRows);

    irs::RowUnit unit{format, allocator};
    unit.Append(rows, kRows, false);
    unit.Sort();
    const auto piece = unit.TakeFirst(kRows, false, irs::RowUnit::Rows::Copied);
    const auto plan = format.PlanFor(piece.ranges);
    irs::KeyVectors vectors{columns.KeyTypes(), columns.KeyModifiers(),
                            piece.ranges};
    irs::KeyVectors selected{columns.KeyTypes(), columns.KeyModifiers(),
                             piece.ranges};
    for (size_t i = 0; i != columns.Keys().size(); ++i) {
      const size_t column = columns.Keys()[i].column;
      vectors.Set(i, rows.data[column]);
      selected.Set(i, reversed.data[column]);
    }
    const size_t number = format.Layout().GetOffsets()[columns.Output()[0]];
    for (size_t at = 0; at != kRows; ++at) {
      const uint64_t address = piece.Row(at);
      const auto row = duckdb::Load<uint64_t>(irs::RowAt(address) + number);
      const uint64_t word = plan.SortKeys().ItemOf(address).word;
      ASSERT_EQ(word, vectors.SortKeys().ItemOf(row).word);
      ASSERT_EQ(word, selected.SortKeys().ItemOf(kRows - 1 - row).word);
    }
  };
  std::mt19937_64 rng{13};
  for (const auto& type : AllTypes()) {
    const std::vector types{LogicalType{LogicalType::UBIGINT}, type,
                            LogicalType{LogicalType::BIGINT}};
    for (const bool only_nulls : {false, true}) {
      SCOPED_TRACE(absl::StrCat(type.ToString(), " only nulls: ", only_nulls));
      const auto table = TableOf(types, kRows, [&](size_t, size_t i) {
        return i == 1 && only_nulls ? Value{type}
                                    : RandomValue(types[i], rng, 1000);
      });
      ASSERT_NO_FATAL_FAILURE(check(
        table,
        {{1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST},
         {2, duckdb::OrderType::DESCENDING,
          duckdb::OrderByNullType::NULLS_FIRST}}));
      ASSERT_NO_FATAL_FAILURE(
        check(table, {{1, duckdb::OrderType::DESCENDING,
                       duckdb::OrderByNullType::NULLS_FIRST},
                      {2, duckdb::OrderType::ASCENDING,
                       duckdb::OrderByNullType::NULLS_LAST}}));
    }
  }
}

TEST_F(SortTest, LongRunsOfFewKeysInPiecesOfOneThread) {
  const auto table = TableOf(
    {LogicalType::UBIGINT, LogicalType::INTEGER, LogicalType::INTEGER,
     LogicalType::INTEGER},
    65536, [](size_t row, size_t i) {
      const auto group = static_cast<int32_t>(row / 1000);
      return Value::INTEGER(i == 1   ? group % 12 + 1
                            : i == 2 ? group
                                     : static_cast<int32_t>(row % 1000));
    });
  Check(
    table,
    {{1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}},
    {0, 1, 2, 3}, 1);
}

TEST_F(SortTest, PiecesWhoseTextsShareDifferentStarts) {
  std::mt19937_64 rng{7};
  const std::vector<std::vector<Texts>> mixes{
    {Texts::LongStart, Texts::ShortStart},
    {Texts::LongStart, Texts::OnlyNulls, Texts::LongStart},
    {Texts::LongStart, Texts::OneEmpty},
    {Texts::ShortStart, Texts::OnlyNulls, Texts::LongStart, Texts::OneEmpty},
    {Texts::OnlyNulls, Texts::OnlyNulls},
  };
  for (const auto& threads : mixes) {
    SCOPED_TRACE(&threads - mixes.data());
    const auto table = TextsOfEachThread(threads, 3 * threads.size(), rng);
    for (const auto direction :
         {duckdb::OrderType::ASCENDING, duckdb::OrderType::DESCENDING}) {
      Check(table,
            {{1, direction, duckdb::OrderByNullType::NULLS_LAST},
             {2, duckdb::OrderType::DESCENDING,
              duckdb::OrderByNullType::NULLS_FIRST}},
            {0, 1}, threads.size());
    }
  }
}

TEST_F(SortTest, PiecesOfShortAndOfLongRows) {
  std::mt19937_64 rng{31};
  const auto table = TableOf(
    {LogicalType::UBIGINT, LogicalType::VARCHAR, LogicalType::BIGINT},
    8 * STANDARD_VECTOR_SIZE, [&](size_t row, size_t i) {
      const auto number = static_cast<int64_t>(rng() % 3000);
      if (i == 2) {
        return Value::BIGINT(number);
      }
      const bool is_long = row / STANDARD_VECTOR_SIZE % 2 != 0;
      return Value{absl::StrCat(number, std::string(is_long ? 200 : 0, 'x'))};
    });
  for (const size_t key : {1, 2}) {
    SCOPED_TRACE(key);
    Check(table,
          {{key, duckdb::OrderType::ASCENDING,
            duckdb::OrderByNullType::NULLS_LAST}},
          {0, 1, 2}, 2);
  }
}

TEST_F(SortTest, WidePiecesWhoseNumbersVaryDifferently) {
  std::mt19937_64 rng{8};
  const std::vector<std::vector<Numbers>> mixes{
    {Numbers::Same},
    {Numbers::Same, Numbers::Near},
    {Numbers::Near, Numbers::Any},
    {Numbers::Any, Numbers::OftenNull},
    {Numbers::Same, Numbers::OnlyNulls, Numbers::OftenNull},
    {Numbers::OnlyNulls, Numbers::Near, Numbers::Any, Numbers::Same},
  };
  const std::vector<std::vector<size_t>> keys{
    {1, 3}, {1, 2}, {2, 1, 3}, {1, 3, 2}, {3, 1, 2}};
  for (const auto& threads : mixes) {
    SCOPED_TRACE(&threads - mixes.data());
    const auto table =
      WideNumbersOfEachThread(threads, 2 * threads.size() + 1, rng);
    for (const auto& columns : keys) {
      SCOPED_TRACE(&columns - keys.data());
      std::vector<Order> orders;
      for (const size_t column : columns) {
        orders.push_back({column,
                          rng() % 2 ? duckdb::OrderType::ASCENDING
                                    : duckdb::OrderType::DESCENDING,
                          rng() % 2 ? duckdb::OrderByNullType::NULLS_FIRST
                                    : duckdb::OrderByNullType::NULLS_LAST});
      }
      Check(table, orders, {0, 2, 3, 5}, threads.size());
    }
  }
}

TEST_F(SortTest, APieceThatWasSortedAloneJoinsOthers) {
  _first_thread_is_alone = true;
  std::mt19937_64 rng{41};
  std::vector<LogicalType> types{LogicalType::UBIGINT, LogicalType::BIGINT,
                                 LogicalType::VARCHAR};
  types.insert(types.end(), 6, LogicalType::HUGEINT);
  const auto table =
    TableOf(types, 30 * STANDARD_VECTOR_SIZE, [&](size_t row, size_t i) {
      return i == 1   ? Value::BIGINT(static_cast<int64_t>(rng() % 100000))
             : i == 2 ? Value{absl::StrCat("text ", rng() % 100000)}
                      : Value::HUGEINT(static_cast<int64_t>(row + i));
    });
  for (const size_t key : {1, 2}) {
    SCOPED_TRACE(key);
    Check(table,
          {{key, duckdb::OrderType::ASCENDING,
            duckdb::OrderByNullType::NULLS_LAST}},
          {0, 1, 2, 3}, 5);
  }
}

TEST_F(SortTest, TheProgressCountsWhatIsLeftToSort) {
  const auto table = RowsAndTheirPlaces();
  const duckdb::ProgressData half{.done = 50, .total = 100};
  const duckdb::ProgressData all{.done = 100, .total = 100};
  std::vector<double> parts;
  auto& context = *_connection.context;
  const auto nodes = NodesOf(table, {{1, duckdb::OrderType::ASCENDING,
                                      duckdb::OrderByNullType::NULLS_LAST}});
  std::unique_ptr<duckdb::Sort> sort;
  context.RunFunctionInTransaction([&] {
    sort = std::make_unique<duckdb::Sort>(context, nodes, table.types,
                                          std::vector<duckdb::idx_t>{0, 1});
  });
  const auto sink = sort->GetGlobalSinkState(context, 0);
  OnThreads(1, [&](size_t, duckdb::ExecutionContext& execution) {
    duckdb::InterruptState interrupt;
    const auto local = sort->GetLocalSinkState(execution);
    for (const auto& chunk : table.chunks) {
      duckdb::OperatorSinkInput input{*sink, *local, interrupt};
      sort->Sink(execution, *chunk, input);
      parts.push_back(sort->GetSinkProgress(*sink, half).ProgressDone());
    }
    duckdb::OperatorSinkCombineInput input{*sink, *local, interrupt};
    sort->Combine(execution, input);
  });
  EXPECT_TRUE(absl::c_is_sorted(parts));
  EXPECT_GE(parts.front(), 0.25);
  EXPECT_LT(parts.back(), 0.5);
  EXPECT_DOUBLE_EQ(1, sort->GetSinkProgress(*sink, all).ProgressDone());
}

TEST_F(SortTest, TheProgressCanBeReadWhileTheMergeStarts) {
  const auto table = RowsAndTheirPlaces();
  const duckdb::ProgressData all{.done = 100, .total = 100};
  const auto sorted = SinkTable(table, kByPlace, {0, 1}, 4);
  auto& context = *_connection.context;
  OnThreads(1, [&](size_t, duckdb::ExecutionContext& execution) {
    const auto still_sorting = sorted.sort->GetLocalSinkState(execution);
    duckdb::DataChunk& chunk = *table.chunks[0];
    duckdb::InterruptState interrupt;
    duckdb::OperatorSinkInput input{*sorted.sink, *still_sorting, interrupt};
    sorted.sort->Sink(execution, chunk, input);
    const auto source =
      sorted.sort->GetGlobalSourceState(context, *sorted.sink);
    const auto done =
      sorted.sort->GetSinkProgress(*sorted.sink, all).ProgressDone();
    EXPECT_GE(done, 0.5);
    EXPECT_LT(done, 1);
  });
}

TEST_F(SortTest, TheProgressIsThatOfAllPartitions) {
  const auto table = RowsAndTheirPlaces();
  const duckdb::ProgressData half{.done = 50, .total = 100};
  auto& context = *_connection.context;
  const auto nodes = NodesOf(table, {{1, duckdb::OrderType::ASCENDING,
                                      duckdb::OrderByNullType::NULLS_LAST}});
  const auto partitions = duckdb::OperatorPartitionInfo::PartitionColumns({0});
  std::unique_ptr<duckdb::PartitionedSort> sort;
  context.RunFunctionInTransaction([&] {
    sort = std::make_unique<duckdb::PartitionedSort>(context, nodes,
                                                     table.types, partitions);
  });
  const auto sink = sort->GetGlobalSinkState(context);
  EXPECT_DOUBLE_EQ(0.5, sort->GetSinkProgress(*sink, half).ProgressDone());
  OnThreads(1, [&](size_t, duckdb::ExecutionContext& execution) {
    duckdb::InterruptState interrupt;
    const auto local = sort->GetLocalSinkState(execution);
    duckdb::OperatorSinkInput input{*sink, *local, interrupt};
    for (size_t i = 0; i < table.chunks.size(); ++i) {
      if (i % (table.chunks.size() / 3) == 0) {
        duckdb::OperatorSinkNextBatchInput next{*sink, *local, interrupt};
        sort->NextBatch(execution, next);
        local->partition_info.partition_data = {
          duckdb::ColumnPartitionData{Value::BIGINT(static_cast<int64_t>(i))}};
      }
      sort->Sink(execution, *table.chunks[i], input);
    }
    const auto done = sort->GetSinkProgress(*sink, half).ProgressDone();
    EXPECT_GE(done, 0.25);
    EXPECT_LT(done, 0.5);
    duckdb::OperatorSinkCombineInput combine{*sink, *local, interrupt};
    sort->Combine(execution, combine);
  });
  EXPECT_DOUBLE_EQ(0.5, sort->GetSinkProgress(*sink, half).ProgressDone());
}

TEST_F(SortTest, TextsWithABoundOfTheirLength) {
  _has_statistics = true;
  std::mt19937_64 rng{9};
  const auto direction = [&] {
    return rng() % 2 ? duckdb::OrderType::ASCENDING
                     : duckdb::OrderType::DESCENDING;
  };
  const auto nulls = [&] {
    return rng() % 2 ? duckdb::OrderByNullType::NULLS_FIRST
                     : duckdb::OrderByNullType::NULLS_LAST;
  };
  for (const size_t longest : {0, 1, 7, 8, 12, 15, 16, 23, 24, 31, 32}) {
    SCOPED_TRACE(longest);
    for (const size_t payload : {0, 8}) {
      SCOPED_TRACE(payload);
      for (const bool has_nulls : {false, true}) {
        SCOPED_TRACE(has_nulls);
        std::vector<LogicalType> types{LogicalType::UBIGINT,
                                       LogicalType::VARCHAR, LogicalType::BLOB};
        types.insert(types.end(), payload, LogicalType::HUGEINT);
        const auto table = TableOf(types, 7000, [&](size_t row, size_t i) {
          return i > 2 ? Value::HUGEINT(static_cast<int64_t>(row + i))
                       : BoundedText(types[i], i == 1 ? longest : longest / 2,
                                     has_nulls, rng);
        });
        std::vector<duckdb::idx_t> all(types.size());
        absl::c_iota(all, 0);
        Check(table, {{1, direction(), nulls()}}, all, 3);
        Check(table, {{1, direction(), nulls()}, {0, direction(), nulls()}},
              {0, 1}, 3);
        Check(table, {{2, direction(), nulls()}, {1, direction(), nulls()}},
              {0, 1, 1}, 3);
        Check(table, {{1, direction(), nulls()}, {2, direction(), nulls()}},
              {0}, 3);
      }
    }
  }
}

TEST_F(SortTest, StatisticsThatDontHoldStopTheSort) {
  _has_statistics = true;
  const std::vector<LogicalType> types{LogicalType::UBIGINT,
                                       LogicalType::VARCHAR};
  const auto table_of = [&](const Value& value) {
    return TableOf(types, 100, [&](size_t, size_t) { return value; });
  };
  const auto known = table_of(Value{std::string(20, 'x')});
  ExpectStatisticsToStop(known, table_of(Value{std::string(24, 'x')}));
  ExpectStatisticsToStop(known, table_of(Value{std::string(300, 'x')}));
  ExpectStatisticsToStop(known, table_of(Value{LogicalType::VARCHAR}));
}

TEST_F(SortTest, AllThreadsMergeASortThatFits) {
  Run("SET threads = 8");
  std::mt19937_64 rng{7};
  const auto table =
    MakeTable({LogicalType::UBIGINT, LogicalType::BIGINT}, 300000, rng);
  const auto sorted = SortTable(
    table,
    {{1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}},
    {0, 1}, 3);
  EXPECT_EQ(duckdb::TaskScheduler::QueryThreads(*_connection.context),
            sorted.source->MaxThreads());
}

TEST_F(SortTest, AllThreadsMergeASortThatFitsWhileOthersTakeTheMemory) {
  Run("SET threads = 8");
  Run("SET memory_limit = '100MB'");
  auto& context = *_connection.context;
  std::mt19937_64 rng{7};
  const auto table =
    MakeTable({LogicalType::UBIGINT, LogicalType::BIGINT}, 300000, rng);
  const auto sorted = SinkTable(
    table,
    {{1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}},
    {0, 1}, 3);
  auto& memory = duckdb::TemporaryMemoryManager::Get(context);
  const auto limit = memory.GetMemoryLimit(context);
  const auto other = memory.Register(context);
  other->SetMinimumReservation(limit);
  other->SetRemainingSizeAndUpdateReservation(context, limit);
  EXPECT_EQ(duckdb::TaskScheduler::QueryThreads(context),
            sorted.sort->GetBatchedSourceState(*sorted.sink, {})->MaxThreads());
}

TEST_F(SortTest, AllThreadsMergeAFewLongRows) {
  Run("SET threads = 8");
  std::mt19937_64 rng{16};
  const std::vector<LogicalType> types{
    LogicalType::UBIGINT, LogicalType::BIGINT, LogicalType::VARCHAR};
  const auto table = TableOf(types, 100, [&](size_t row, size_t i) {
    return i == 1 ? Value::BIGINT(static_cast<int64_t>(rng() % 50))
                  : Value{std::string(200000 + row, 'x')};
  });
  const std::vector<Order> orders{
    {1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};
  EXPECT_EQ(duckdb::TaskScheduler::QueryThreads(*_connection.context),
            SortTable(table, orders, {0, 1, 2}, 3).source->MaxThreads());
  Check(table, orders, {0, 1, 2}, 3);
}

TEST_F(SortTest, OneReaderGetsAllRowsInOrder) {
  Run("SET threads = 8");
  std::mt19937_64 rng{19};
  std::vector<LogicalType> wide{LogicalType::UBIGINT, LogicalType::BIGINT,
                                LogicalType::VARCHAR};
  wide.insert(wide.end(), 6, LogicalType::HUGEINT);
  const std::vector<Table> tables = [&] {
    std::vector<Table> made;
    made.push_back(
      MakeTable({LogicalType::UBIGINT, LogicalType::BIGINT}, 60000, rng));
    made.push_back(
      MakeTable({LogicalType::UBIGINT, LogicalType::VARCHAR}, 30000, rng));
    made.push_back(MakeTable(wide, 15000, rng));
    made.push_back(MakeTable({LogicalType::UBIGINT, LogicalType::BIGINT,
                              LogicalType::LIST(LogicalType::INTEGER)},
                             10000, rng));
    made.push_back(RepeatingTable(40000, 100));
    return made;
  }();
  for (const bool small_parts : {false, true}) {
    _connection.context->config.verify_parallelism = small_parts;
    for (size_t i = 0; i != tables.size(); ++i) {
      SCOPED_TRACE(absl::StrCat("table ", i, ", small parts ", small_parts));
      CheckOneReader(tables[i], {{1, duckdb::OrderType::ASCENDING,
                                  duckdb::OrderByNullType::NULLS_LAST}});
    }
  }
}

TEST_F(SortTest, OneReaderGetsALargeSortInSmallParts) {
  constexpr size_t kThreads = 8;
  constexpr size_t kRows = 50 * STANDARD_VECTOR_SIZE;
  constexpr size_t kNumbers = 96;
  Run(absl::StrCat("SET threads = ", kThreads));
  std::mt19937_64 rng{20};
  Table table{.types = {LogicalType::UBIGINT}, .chunks = {}, .rows = kRows};
  table.types.insert(table.types.end(), kNumbers, LogicalType::HUGEINT);
  std::vector<uint64_t> wanted;
  for (size_t begin = 0; begin != kRows; begin += STANDARD_VECTOR_SIZE) {
    auto& chunk =
      *table.chunks.emplace_back(std::make_unique<duckdb::DataChunk>());
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(), table.types);
    for (size_t row = 0; row != STANDARD_VECTOR_SIZE; ++row) {
      wanted.push_back(rng());
      chunk.data[0].SetValue(row, Value::UBIGINT(wanted.back()));
    }
    for (size_t i = 1; i != table.types.size(); ++i) {
      chunk.data[i].Reference(Value::HUGEINT(static_cast<int64_t>(i)),
                              duckdb::count_t{STANDARD_VECTOR_SIZE});
    }
    chunk.SetChildCardinality(STANDARD_VECTOR_SIZE);
  }
  absl::c_sort(wanted);

  std::vector<duckdb::idx_t> all(table.types.size());
  absl::c_iota(all, duckdb::idx_t{0});
  const auto sorted = SortTable(
    table,
    {{0, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}},
    all, 4);
  std::vector<uint64_t> read;
  size_t parts = 0;
  const auto take = [&](const duckdb::DataChunk& chunk, size_t part) {
    const auto* const keys =
      duckdb::FlatVector::GetData<uint64_t>(chunk.data[0]);
    read.insert(read.end(), keys, keys + chunk.size());
    parts = part + 1;
  };
  ReadWithOneReader(sorted, table.types, take);
  EXPECT_EQ(wanted, read);
  EXPECT_GT(parts, 8 * kThreads + kThreads);
}

TEST_F(SortTest, EveryBatchOfTheSinkIsWhole) {
  std::mt19937_64 rng{5};
  const auto numbers =
    MakeTable({LogicalType::UBIGINT, LogicalType::BIGINT}, 260000, rng);
  const auto texts =
    MakeTable({LogicalType::UBIGINT, LogicalType::VARCHAR}, 260000, rng);
  for (const auto* const table : {&numbers, &texts}) {
    for (const bool small_parts : {false, true}) {
      _connection.context->config.verify_parallelism = small_parts;
      CheckBatches(*table, 7000);
      CheckBatches(*table, 100000);
      CheckBatches(*table, duckdb::DEFAULT_ROW_GROUP_SIZE);
    }
  }
}

TEST_F(SortTest, ALargerBatchThanARowGroupDoesntLeaveOneThreadMerging) {
  Run("SET threads = 4");
  std::mt19937_64 rng{14};
  const auto table =
    MakeTable({LogicalType::UBIGINT, LogicalType::BIGINT}, 300000, rng);
  const auto sorted = SortTable(
    table,
    {{1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}},
    {0, 1}, 3, 1 << 20);
  EXPECT_EQ(4, sorted.source->MaxThreads());
}

TEST_F(SortTest, SmallPartsOfEveryKindOfInput) {
  _connection.context->config.verify_parallelism = true;
  std::mt19937_64 rng{6};
  for (size_t round = 0; round != 6; ++round) {
    SCOPED_TRACE(round);
    CheckBatches(
      MakeTable({LogicalType::UBIGINT, AllTypes()[rng() % AllTypes().size()]},
                1 + rng() % 70000, rng),
      STANDARD_VECTOR_SIZE);
  }
  CheckBatches(MakeTable({LogicalType::UBIGINT, LogicalType::BIGINT},
                         3 * STANDARD_VECTOR_SIZE + 1, rng),
               STANDARD_VECTOR_SIZE);
  for (const size_t period : {1, 100, 32768, 1 << 30}) {
    SCOPED_TRACE(period);
    CheckBatches(RepeatingTable(150000, period), STANDARD_VECTOR_SIZE);
  }
}

TEST_F(SortTest, TheTopOfRowsInAnyOrder) {
  std::mt19937_64 rng{15};
  constexpr size_t kRows = 60000;
  const std::vector<LogicalType> types{
    LogicalType::BIGINT, LogicalType::VARCHAR, LogicalType::DOUBLE,
    LogicalType::LIST(LogicalType::INTEGER)};
  for (const auto& type : types) {
    SCOPED_TRACE(type.ToString());
    for (const uint64_t distinct : {5, 1000000}) {
      SCOPED_TRACE(distinct);
      const auto table =
        TableOf({LogicalType::UBIGINT, type, LogicalType::BIGINT}, kRows,
                [&](size_t, size_t i) {
                  return RandomValue(i == 1 ? type : LogicalType::BIGINT, rng,
                                     distinct);
                });
      const std::vector<std::vector<Order>> orders{
        {{1, duckdb::OrderType::ASCENDING,
          duckdb::OrderByNullType::NULLS_LAST}},
        {{1, duckdb::OrderType::DESCENDING,
          duckdb::OrderByNullType::NULLS_FIRST},
         {2, duckdb::OrderType::ASCENDING,
          duckdb::OrderByNullType::NULLS_LAST}}};
      InMemoryAndThroughFiles([&] {
        for (const auto& order : orders) {
          CheckTop(table, order, 1, 0, 2049);
          CheckTop(table, order, 5, 0, 9000);
          CheckTop(table, order, 5, 5000, 7000);
          CheckTop(table, order, 3, 11, 1);
        }
      });
    }
  }
}

TEST_F(SortTest, TheTopOfRowsThatGetBetterOrWorse) {
  for (const auto direction :
       {duckdb::OrderType::ASCENDING, duckdb::OrderType::DESCENDING}) {
    const std::vector<Order> orders{
      {1, direction, duckdb::OrderByNullType::NULLS_LAST}};
    for (const size_t period : {3, 1000, 1 << 30}) {
      SCOPED_TRACE(period);
      const auto table = RepeatingTable(150000, period);
      InMemoryAndThroughFiles([&] {
        CheckTop(table, orders, 1, 0, 10000);
        CheckTop(table, orders, 4, 3000, 20000);
      });
    }
  }
}

TEST_F(SortTest, LongRowsAndTheirTop) {
  Run("SET threads = 32");
  std::mt19937_64 rng{23};
  std::vector<LogicalType> types{LogicalType::UBIGINT, LogicalType::BIGINT,
                                 LogicalType::VARCHAR};
  types.insert(types.end(), 40, LogicalType::HUGEINT);
  const auto long_rows = [&](size_t rows, int64_t step) {
    return TableOf(types, rows, [&, step](size_t row, size_t i) {
      if (i > 2) {
        return Value::HUGEINT(static_cast<int64_t>(row + i));
      }
      const int64_t number = step == 0
                               ? static_cast<int64_t>(rng() % 5000)
                               : 1000000 + step * static_cast<int64_t>(row);
      return i == 1 ? Value::BIGINT(number)
                    : Value{absl::StrCat("a start that all share, ", number)};
    });
  };
  const auto by = [](size_t key) {
    return std::vector<Order>{
      {key, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};
  };
  const auto large = long_rows(16 * STANDARD_VECTOR_SIZE + 100, 0);
  Check(large, by(1), {0, 1, 5}, 2);
  Check(large, by(2), {0, 2, 5}, 3);
  for (const int64_t step : {-1, 0, 1}) {
    SCOPED_TRACE(step);
    const auto table = long_rows(6 * STANDARD_VECTOR_SIZE + 100, step);
    for (const size_t key : {1, 2}) {
      SCOPED_TRACE(key);
      InMemoryAndThroughFiles([&] {
        CheckTop(table, by(key), 1, 0, 2049);
        CheckTop(table, by(key), 4, 500, 3000);
      });
    }
  }
}

TEST_F(SortTest, ATopHoldsAboutTwiceItsLimit) {
  constexpr size_t kLimit = 20000;
  constexpr size_t kLimits = 12;
  constexpr size_t kHeldLimits = 5;
  constexpr size_t kStoredLimits = 7;
  const std::vector<LogicalType> types{
    LogicalType::UBIGINT, LogicalType::BIGINT, LogicalType::VARCHAR};
  const std::vector<Order> orders{
    {1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};
  auto& manager = duckdb::BufferManager::GetBufferManager(*_connection.context);
  struct Held {
    size_t memory = 0;
    size_t stored = 0;
  };
  const auto most_held = [&](const Table& table, size_t threads,
                             const std::optional<duckdb::SortTop>& top) {
    const size_t before = manager.GetUsedMemory();
    absl::Mutex mutex;
    Held most;
    _after_sink = [&] {
      const absl::MutexLock lock{&mutex};
      size_t stored = 0;
      for (const auto& file : manager.GetTemporaryFiles()) {
        stored += file.size;
      }
      most.memory = std::max<size_t>(
        most.memory,
        std::max<size_t>(manager.GetUsedMemory(), before) - before);
      most.stored = std::max(most.stored, stored);
    };
    CheckOnce(table, orders, {0, 1, 2}, threads, {}, top);
    _after_sink = [] {};
    return most;
  };
  Run("SET threads = 4");
  const duckdb::SortTop top{0, kLimit, nullptr};
  std::mt19937_64 rng{21};
  for (const int64_t step : {-1, 0, 1}) {
    SCOPED_TRACE(step);
    const auto table =
      TableOf(types, kLimits * kLimit, [&](size_t row, size_t i) {
        if (i == 1) {
          return Value::BIGINT(step == 0 ? static_cast<int64_t>(rng() / 2)
                                         : step * static_cast<int64_t>(row));
        }
        std::string text;
        while (text.size() < 400) {
          absl::StrAppend(&text, absl::Hex(rng(), absl::kZeroPad16));
        }
        return Value{text};
      });
    for (const size_t threads : {1, 4}) {
      SCOPED_TRACE(threads);
      AlwaysSpill(false);
      EXPECT_LE(most_held(table, threads, top).memory,
                most_held(table, threads, {}).memory / kLimits * kHeldLimits);
      AlwaysSpill(true);
      EXPECT_LE(most_held(table, threads, top).stored,
                most_held(table, threads, {}).stored / kLimits * kStoredLimits);
    }
  }
}

TEST_F(SortTest, OneThreadReadsTheRowsThatStayInOrder) {
  constexpr duckdb::idx_t kGroup = duckdb::DEFAULT_ROW_GROUP_SIZE;
  const auto table = RepeatingTable(4 * kGroup, 1000);
  const auto small = RepeatingTable(kGroup, 1000);
  const std::vector<Order> orders{
    {1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};
  Run("SET threads = 4");
  const auto readers = [&](const Table& table,
                           std::optional<duckdb::SortTop> top) {
    return SortTable(table, orders, {0, 1}, 4, {}, std::move(top))
      .source->MaxThreadsInOrder();
  };
  EXPECT_EQ(1, readers(small, {}));
  EXPECT_LT(1, readers(table, {}));
  EXPECT_EQ(1, readers(table, duckdb::SortTop{0, 2 * kGroup, nullptr, true}));
  EXPECT_LT(1, readers(table, duckdb::SortTop{0, 3 * kGroup, nullptr, true}));
  EXPECT_EQ(1, readers(table, duckdb::SortTop{0, 3 * kGroup, nullptr, false}));
}

TEST_F(SortTest, TheTopThatHasMoreRowsThanThereAre) {
  const auto table = RepeatingTable(10000, 77);
  const std::vector<Order> orders{
    {1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}};
  constexpr auto kMost =
    static_cast<duckdb::idx_t>(std::numeric_limits<int64_t>::max());
  InMemoryAndThroughFiles([&] {
    CheckTop(table, orders, 2, 0, kMost);
    CheckTop(table, orders, 2, 9999, kMost);
    CheckTop(table, orders, 2, 10000, 5000);
    CheckTop(table, orders, 2, kMost, kMost);
    CheckTop(RepeatingTable(0, 77), orders, 2, 0, 5000);
  });
}

TEST_F(SortTest, TheTopOfTextsWithABoundOfTheirLength) {
  _has_statistics = true;
  std::mt19937_64 rng{16};
  for (const size_t longest : {5, 7, 8, 15, 31, 40}) {
    SCOPED_TRACE(longest);
    const auto table =
      TableOf({LogicalType::UBIGINT, LogicalType::VARCHAR, LogicalType::BLOB},
              30000, [&](size_t, size_t i) {
                return BoundedText(
                  i == 1 ? LogicalType::VARCHAR : LogicalType::BLOB,
                  i == 1 ? longest : longest / 2, longest % 2 == 0, rng);
              });
    InMemoryAndThroughFiles([&] {
      for (const auto direction :
           {duckdb::OrderType::ASCENDING, duckdb::OrderType::DESCENDING}) {
        CheckTop(table,
                 {{2, direction, duckdb::OrderByNullType::NULLS_LAST},
                  {1, direction, duckdb::OrderByNullType::NULLS_FIRST}},
                 3, 100, 6000);
      }
    });
  }
}

TEST_F(SortTest, ALongTextThatIsAKeyInBothDirections) {
  constexpr size_t kRows = 16 * STANDARD_VECTOR_SIZE;
  Run("SET threads = 4");
  Run("SET memory_limit = '100MB'");
  std::mt19937_64 rng{48};
  const auto table = TableOf(
    {LogicalType::UBIGINT, LogicalType::VARCHAR}, kRows, [&](size_t, size_t) {
      return Value{
        absl::StrCat(TextFrom(rng, 12), std::string(1400 + rng() % 9, 'x'))};
    });
  for (const bool falls : {false, true}) {
    SCOPED_TRACE(falls);
    const auto first = OrderOf(falls);
    const auto second = OrderOf(!falls);
    const std::vector<Order> orders{{1, first.order_type, first.null_type},
                                    {1, second.order_type, second.null_type}};
    InMemoryAndThroughFiles([&] {
      CheckOnce(table, orders, {0, 1}, 4);
      CheckOnce(table, orders, {0, 1}, 4, STANDARD_VECTOR_SIZE);
    });
  }
}

TEST_F(SortTest, TheTopOfTextsThatShareMoreThanAPageKeeps) {
  constexpr size_t kRows = 24 * STANDARD_VECTOR_SIZE;
  Run("SET threads = 4");
  Run("SET memory_limit = '40MB'");
  std::mt19937_64 rng{45};
  for (const size_t shared : {0, 1300}) {
    const auto table = TableOf(
      {LogicalType::UBIGINT, LogicalType::VARCHAR}, kRows, [&](size_t, size_t) {
        return Value{
          absl::StrCat(std::string(shared, 'x'), TextFrom(rng, 100))};
      });
    for (const bool falls : {false, true}) {
      SCOPED_TRACE(absl::StrCat(shared, " bytes shared, falls: ", falls));
      const auto modifiers = OrderOf(falls);
      const std::vector<Order> orders{
        {1, modifiers.order_type, modifiers.null_type}};
      InMemoryAndThroughFiles([&] {
        CheckTop(table, orders, 4, 0, 2000);
        CheckTop(table, orders, 1, 100, 5000);
      });
    }
  }
}

TEST_F(SortTest, ATopThatDoesntFitIntoTheMemoryOfAThread) {
  Run("SET memory_limit = '100MB'");
  std::mt19937_64 rng{17};
  std::vector<LogicalType> types{LogicalType::UBIGINT, LogicalType::BIGINT};
  types.insert(types.end(), 6, LogicalType::HUGEINT);
  const auto table =
    TableOf(types, 110 * STANDARD_VECTOR_SIZE, [&](size_t row, size_t i) {
      return i == 1 ? Value::BIGINT(static_cast<int64_t>(rng() % 200000))
                    : Value::HUGEINT(static_cast<int64_t>(row + i));
    });
  const std::vector<Order> orders{
    {1, duckdb::OrderType::DESCENDING, duckdb::OrderByNullType::NULLS_LAST}};
  CheckTop(table, orders, 1, 1000, 150000);
  CheckTop(table, orders, 4, 100000, 60000);
}

TEST_F(SortTest, ReadersThatComeLateFindNothing) {
  std::mt19937_64 rng{4};
  const auto table =
    MakeTable({LogicalType::UBIGINT, LogicalType::VARCHAR}, 3000, rng);
  for (size_t round = 0; round != 300; ++round) {
    SCOPED_TRACE(round);
    const auto sorted = SortTable(
      table,
      {{1, duckdb::OrderType::ASCENDING, duckdb::OrderByNullType::NULLS_LAST}},
      {0, 1}, 1);
    std::atomic<size_t> rows = 0;
    OnThreads(8, [&](size_t, duckdb::ExecutionContext& execution) {
      duckdb::InterruptState interrupt;
      duckdb::DataChunk chunk;
      chunk.Initialize(duckdb::Allocator::DefaultAllocator(), table.types);
      for (size_t reader = 0; reader != 20; ++reader) {
        auto local =
          sorted.sort->GetLocalSourceState(execution, *sorted.source);
        duckdb::OperatorSourceInput input{*sorted.source, *local, interrupt};
        while (sorted.sort->GetData(execution, chunk, input) !=
               duckdb::SourceResultType::FINISHED) {
          rows += chunk.size();
          chunk.Reset();
        }
      }
    });
    ASSERT_EQ(table.rows, rows);
  }
}

}  // namespace
