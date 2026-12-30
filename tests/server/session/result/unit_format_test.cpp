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

#include <atomic>
#include <cstdint>
#include <deque>
#include <future>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/operator_states.hpp"
#include "server/execution/result/collector.hpp"
#include "server/session/connection.hpp"
#include "server/session/prepared_statement_data.hpp"
#include "server/session/result/buffered_data.hpp"
#include "server/session/result/format.hpp"
#include "server/session/result/lifetime.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_stream.hpp"
#include "server/session/result/retained_result_collection.hpp"
#include "server/session/result/unit.hpp"

namespace duckdb {
namespace {

struct NumberUnit final : ResultUnit {
  explicit NumberUnit(std::vector<int64_t> rows)
    : ResultUnit{rows.size(), rows.size() * sizeof(int64_t)},
      values{std::move(rows)} {}
  std::vector<int64_t> values;
};

struct NumberState final : ResultFormatGlobalState {
  explicit NumberState(const ResultFormatContext& input) : context{input} {}
  ResultFormatContext context;
  std::thread::id thread = std::this_thread::get_id();
  std::atomic<size_t> producers{0};
  std::atomic<size_t> rows{0};
};

struct NumberProducer final : ResultFormatLocalState {
  std::deque<std::vector<int64_t>> pending;
};

enum class FailAt : uint8_t {
  None,
  Init,
  Create,
  Append,
  Flush,
  Finalize,
};

class NumberFormat final : public ResultFormatBase<NumberFormat> {
 public:
  using T = std::vector<int64_t>;
  using GlobalState = NumberState;
  static constexpr auto NAME = "numbers";

  explicit NumberFormat(size_t limit, FailAt fail = FailAt::None)
    : _limit{limit}, _fail{fail} {}

  const char* Name() const final { return NAME; }
  std::unique_ptr<ResultFormatGlobalState> InitGlobal(
    const ResultFormatContext& context) final {
    Check(FailAt::Init);
    return std::make_unique<NumberState>(context);
  }

  std::unique_ptr<ResultFormatLocalState> InitLocal(
    ResultFormatGlobalState& global) final {
    ++downCast<NumberState>(global).producers;
    return std::make_unique<NumberProducer>();
  }

  void AppendToUnit(ResultFormatGlobalState& global,
                    ResultFormatLocalState& local, DataChunk& chunk) final {
    Check(FailAt::Append);
    downCast<NumberState>(global).rows += chunk.size();
    auto& parts = downCast<NumberProducer>(local).pending;
    for (const auto value : chunk.data[0].Values<int64_t>()) {
      if (parts.empty() || parts.back().size() == _limit) {
        parts.emplace_back().reserve(_limit);
      }
      parts.back().push_back(value.GetValue());
    }
  }

  bool IsUnitFinished(ResultFormatLocalState& local) final {
    const auto& parts = downCast<NumberProducer>(local).pending;
    return !parts.empty() && parts.front().size() == _limit;
  }

  std::unique_ptr<ResultUnit> FinishUnit(ResultFormatGlobalState&,
                                         ResultFormatLocalState& local) final {
    auto& parts = downCast<NumberProducer>(local).pending;
    if (parts.empty()) {
      return nullptr;
    }
    if (parts.front().size() != _limit) {
      Check(FailAt::Flush);
    }
    auto unit = std::make_unique<NumberUnit>(std::move(parts.front()));
    parts.pop_front();
    return unit;
  }

  static std::unique_ptr<T> UnpackUnit(std::unique_ptr<ResultUnit> unit) {
    return unit ? std::make_unique<T>(
                    std::move(downCast<NumberUnit>(*unit).values))
                : nullptr;
  }

  static std::unique_ptr<T> CopyPayload(const T& rows) {
    return std::make_unique<T>(rows);
  }

  std::unique_ptr<RetainedResultCollection> CreateCollection(
    ClientContext& context, ResultFormatGlobalState& global,
    const ResultFormatContext& input) final;

 private:
  void Check(FailAt stage) const {
    if (_fail == stage) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("number format failure"));
    }
  }

  size_t _limit;
  FailAt _fail;
};

class FailedFinalize final : public DefaultRetainedCollection<NumberFormat> {
 public:
  using DefaultRetainedCollection::DefaultRetainedCollection;
  void Finalize() final {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("number format failure"));
  }
};

std::unique_ptr<RetainedResultCollection> NumberFormat::CreateCollection(
  ClientContext& context, ResultFormatGlobalState& global,
  const ResultFormatContext& input) {
  Check(FailAt::Create);
  if (_fail == FailAt::Finalize) {
    return std::make_unique<FailedFinalize>(*this, global);
  }
  return ResultFormatBase::CreateCollection(context, global, input);
}

TEST(UnitFormatTest, ErrorResultsHaveTheDefaultFormat) {
  Connection con;
  auto result = con.Query("SELECT * FROM");
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(result->Format().Is<ChunkFormat>());
  EXPECT_FALSE(result->Format().Is<NumberFormat>());
}

TEST(UnitFormatTest,
     BatchChangesAndFinalizationFlushPartialUnitsInStableOrder) {
  NumberFormat format{100};
  NumberState state{ResultFormatContext{}};
  DefaultRetainedCollection<NumberFormat> first{format, state};
  DefaultRetainedCollection<NumberFormat> second{format, state};
  DefaultRetainedCollection<NumberFormat> empty{format, state};
  DefaultRetainedCollection<NumberFormat> merged{format, state};
  DataChunk chunk;
  const LogicalType types[] = {LogicalType::BIGINT};
  chunk.Initialize(Allocator::DefaultAllocator(), types);
  const auto append = [&](auto& target, int64_t value, size_t batch) {
    chunk.Reset();
    chunk.data[0].Append(Value::BIGINT(value));
    chunk.SetChildCardinality(1);
    target.Append(chunk, batch);
  };
  append(first, 100, 0);
  append(first, 101, 0);
  EXPECT_EQ(first.Count(), 0);
  append(first, 200, 2);
  EXPECT_EQ(first.Count(), 2);
  append(first, 105, 0);
  append(second, 300, 1);
  EXPECT_EQ(second.Count(), 0);
  merged.Combine(second);
  merged.Combine(empty);
  merged.Combine(first);
  EXPECT_EQ(first.Count(), 0);
  EXPECT_EQ(second.Count(), 0);
  EXPECT_EQ(merged.Count(), 5);
  EXPECT_EQ(state.producers.load(), 2);
  merged.Finalize();
  auto& units = merged.Get();
  ASSERT_EQ(units.size(), 4);
  EXPECT_EQ(*units[0], (std::vector<int64_t>{100, 101}));
  EXPECT_EQ(*units[1], std::vector<int64_t>{105});
  EXPECT_EQ(*units[2], std::vector<int64_t>{300});
  EXPECT_EQ(*units[3], std::vector<int64_t>{200});
  for (const auto& unit : units) {
    auto copy = merged.Fetch();
    ASSERT_TRUE(copy);
    EXPECT_NE(copy.get(), unit.get());
    EXPECT_EQ(*copy, *unit);
  }
  EXPECT_FALSE(merged.Fetch());
  EXPECT_FALSE(merged.Fetch());
}

TEST(UnitFormatTest, RetainedAndDrainedResultsShareTheCapAndKeepEveryRow) {
  Connection con;
  con.Query("SET max_streaming_buffer_size = '1KB'")->ThrowIfError();
  con.Query("SET SESSION preserve_insertion_order = true")->ThrowIfError();
  con
    .Query(
      "CREATE TEMP TABLE number_ranges AS SELECT i FROM range(200000) t(i)")
    ->ThrowIfError();
  for (const bool ordered : {true, false}) {
    if (!ordered) {
      con.Query("SET SESSION preserve_insertion_order = false")->ThrowIfError();
    }
    for (const auto* sql : {"SELECT i FROM range_st(200000) t(i)",
                            "SELECT i FROM number_ranges"}) {
      for (bool drain : {false, true}) {
        constexpr size_t kLimit = 300;
        auto format = std::make_shared<NumberFormat>(kLimit);
        auto result = con.Submit(sql, {.format = format});
        result->ThrowIfError();
        auto& buffer = result->GetBufferedData();
        EXPECT_EQ(buffer.Lifetime(), ResultLifetime::UNDECIDED);
        EXPECT_TRUE(result->Format().Is<NumberFormat>());
        const auto& state = result->FormatState<NumberFormat>();
        EXPECT_EQ(state.thread, std::this_thread::get_id());
        EXPECT_EQ(state.context.names.size(), 1);
        EXPECT_EQ(state.context.types.size(), 1);
        std::vector<int64_t> rows;
        rows.reserve(200000);
        const auto consume = [&](const auto& unit) {
          EXPECT_GT(unit.size(), 0);
          EXPECT_LE(unit.size(), kLimit);
          rows.append_range(unit);
        };
        if (drain) {
          QueryResultStream<NumberFormat> stream{std::move(result)};
          auto reader = std::async(std::launch::async, [&] {
            while (auto unit = stream.Fetch()) {
              consume(*unit);
            }
            return std::this_thread::get_id();
          });
          EXPECT_NE(reader.get(), state.thread);
          EXPECT_FALSE(stream.HasError()) << stream.GetError();
          constexpr size_t kUnitBytes = kLimit * sizeof(int64_t);
          if (state.context.ordering == ResultOrdering::BATCH_INDEX_ORDERED) {
            EXPECT_GE(buffer.PeakBufferedBytes(), kUnitBytes);
            EXPECT_LE(buffer.PeakBufferedBytes(), 2 * kUnitBytes);
          } else {
            EXPECT_EQ(buffer.PeakBufferedBytes(), kUnitBytes);
          }
          EXPECT_GE(buffer.PeakStreamingBytes(), buffer.PeakBufferedBytes());
        } else {
          for (const auto& unit : result->Collection<NumberFormat>()) {
            consume(*unit);
          }
          EXPECT_EQ(result->RowCount(), 200000);
          EXPECT_EQ(&result->FormatState<NumberFormat>(), &state);
          EXPECT_EQ(buffer.PeakBufferedBytes(), 0);
        }
        if (!ordered) {
          absl::c_sort(rows);
        }
        ASSERT_EQ(rows.size(), 200000);
        for (size_t i = 0; i < rows.size(); ++i) {
          ASSERT_EQ(rows[i], i);
        }
      }
    }
  }
}

TEST(UnitFormatTest, FetchCopiesAndTakeTransfersEvenTheFetchedUnits) {
  std::unique_ptr<NumberFormat::T> first;
  std::unique_ptr<RetainedPayloadsOf<NumberFormat>> all;
  {
    Connection con;
    auto format = std::make_shared<NumberFormat>(300);
    auto result = con.Query("SELECT i FROM range_st(5000) t(i)", format);
    result->ThrowIfError();
    EXPECT_EQ(result->FormatState<NumberFormat>().rows.load(), 5000);
    EXPECT_EQ(&result->Format(), format.get());
    EXPECT_THROW(result->FetchRaw(), irs::InternalError);
    EXPECT_THROW(result->Collection(), irs::InternalError);
    EXPECT_THROW(result->TakeCollection<ChunkFormat>(), irs::InternalError);
    first = result->Fetch<NumberFormat>();
    const auto& units = result->Collection<NumberFormat>();
    ASSERT_TRUE(first);
    ASSERT_EQ(units.size(), 17);
    EXPECT_NE(first.get(), units[0].get());
    EXPECT_EQ(*first, *units[0]);
    for (size_t i = 1; i < units.size(); ++i) {
      auto unit = result->Fetch<NumberFormat>();
      ASSERT_TRUE(unit);
      EXPECT_EQ(*unit, *units[i]);
    }
    EXPECT_FALSE(result->Fetch<NumberFormat>());
    EXPECT_FALSE(result->Fetch<NumberFormat>());
    all = result->TakeCollection<NumberFormat>();
    EXPECT_THROW(result->RowCount(), irs::ObjectNotInPrerequisiteState);
    EXPECT_THROW(
      QueryResultStream<>{con.Submit("SELECT 1::bigint", {.format = format})},
      irs::InternalError);
  }
  ASSERT_EQ(all->size(), 17);
  EXPECT_EQ(*first, *all->front());
  EXPECT_EQ(first->front(), 0);
  EXPECT_EQ(first->back(), 299);
  EXPECT_EQ(all->back()->size(), 200);
  EXPECT_EQ(all->back()->back(), 4999);
}

TEST(UnitFormatTest, EmptyResultsAndChainedStatementsKeepTheirFormat) {
  Connection con;
  auto format = std::make_shared<NumberFormat>(100);
  auto rows = con.Query("SELECT * FROM range(0); SELECT 42::bigint", format);
  rows->ThrowIfError();
  EXPECT_TRUE(rows->Collection<NumberFormat>().empty());
  EXPECT_EQ(rows->RowCount(), 0);
  ASSERT_TRUE(rows->next);
  EXPECT_EQ(&rows->next->Format(), format.get());
  auto unit = rows->next->Fetch<NumberFormat>();
  ASSERT_TRUE(unit);
  EXPECT_EQ(*unit, std::vector<int64_t>{42});
  QueryResultStream<NumberFormat> stream{
    con.Submit("SELECT 7::bigint", {.format = format})};
  unit = stream.Fetch();
  ASSERT_TRUE(unit);
  EXPECT_FALSE(stream.Fetch());
  EXPECT_EQ(*unit, std::vector<int64_t>{7});
}

TEST(UnitFormatTest, FailuresStayOnTheResultAndReleaseTheConnection) {
  Connection con;
  for (auto stage : {FailAt::Init, FailAt::Create, FailAt::Append,
                     FailAt::Flush, FailAt::Finalize}) {
    auto format = std::make_shared<NumberFormat>(100, stage);
    auto result =
      con.Submit(stage == FailAt::Create ? "SELECT * FROM range(0)"
                                         : "SELECT * FROM range(25)",
                 {.format = format});
    if (stage == FailAt::Init) {
      EXPECT_TRUE(result->HasError());
    }
    result->Complete();
    ASSERT_TRUE(result->HasError());
    EXPECT_TRUE(result->GetError().contains("number format failure"))
      << result->GetError();
    const auto error = result->GetError();
    result->Complete();
    EXPECT_EQ(result->GetError(), error);
    if (stage == FailAt::Append || stage == FailAt::Flush) {
      QueryResultStream<NumberFormat> stream{
        con.Submit("SELECT * FROM range(25)", {.format = format})};
      EXPECT_FALSE(stream.Fetch());
      EXPECT_TRUE(stream.HasError());
      EXPECT_TRUE(stream.GetError().contains("number format failure"))
        << stream.GetError();
    }
    EXPECT_EQ(con.Query("SELECT 42")->RowCount(), 1);
  }
}

class CollectedRows final : public GlobalSinkState {
 public:
  explicit CollectedRows(const std::vector<LogicalType>& types)
    : rows{std::make_unique<ColumnDataCollection>(Allocator::DefaultAllocator(),
                                                  types)} {}
  std::unique_ptr<ColumnDataCollection> rows;
};

class RowCollector final : public PhysicalResultCollector {
 public:
  using PhysicalResultCollector::PhysicalResultCollector;
  bool IsStreaming() const final { return true; }
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext&) const final {
    return std::make_unique<CollectedRows>(types);
  }
  SinkResultType Sink(ExecutionContext&, DataChunk& chunk,
                      OperatorSinkInput& input) const final {
    downCast<CollectedRows>(input.global_state).rows->Append(chunk);
    return SinkResultType::NEED_MORE_INPUT;
  }
  std::unique_ptr<QueryResult> GetResult(GlobalSinkState& state) const final {
    return std::make_unique<QueryResult>(
      statement_type, properties, names,
      std::move(downCast<CollectedRows>(state).rows));
  }
};

TEST(UnitFormatTest, CollectorOwningItsResultRefusesOnlyIncompatibleFormats) {
  Connection con;
  con.context->get_result_collector =
    [](ClientContext&,
       PreparedStatementData& plan) -> std::unique_ptr<PhysicalOperator> {
    return std::make_unique<RowCollector>(*plan.physical_plan, plan);
  };
  auto format = std::make_shared<NumberFormat>(100);
  auto result = con.Query("SELECT * FROM range(3000)");
  result->ThrowIfError();
  EXPECT_EQ(result->RowCount(), 3000);
  auto refused = con.Submit("SELECT * FROM range(3000)", {.format = format});
  ASSERT_TRUE(refused->HasError());
  EXPECT_TRUE(refused->GetError().contains("result format cannot be combined"));
  refused = con.Submit("SELECT * FROM range(3000)",
                       {.format = ChunkFormat::BufferManaged()});
  ASSERT_TRUE(refused->HasError());
  EXPECT_TRUE(
    refused->GetError().contains("buffer-managed result cannot be combined"));
  EXPECT_EQ(
    con.Query("SELECT * FROM range(1000)", ChunkFormat::InMemory())->RowCount(),
    1000);
  con.context->get_result_collector =
    PhysicalResultCollector::GetResultCollector;
  EXPECT_EQ(con.Query("SELECT * FROM range(1000)", format)->RowCount(), 1000);
  EXPECT_EQ(
    con.Query("SELECT * FROM range(1000)", ChunkFormat::BufferManaged())
      ->RowCount(),
    1000);
}

}  // namespace
}  // namespace duckdb
