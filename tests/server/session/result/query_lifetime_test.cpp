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
#include <absl/synchronization/notification.h>
#include <absl/time/time.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/session.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/session/connection.hpp"
#include "server/session/prepared_statement.hpp"
#include "server/session/result/buffered_data.hpp"
#include "server/session/result/format.hpp"
#include "server/session/result/lifetime.hpp"
#include "server/session/result/ordering.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_state.hpp"
#include "server/session/result/query_result_stream.hpp"
#include "server/session/result/retained_result_collection.hpp"
#include "server/session/result/unit.hpp"

namespace duckdb {
namespace {

TEST(QueryLifetimeTest, ChunkUnitsCountTheirActualBytes) {
  const LogicalType types[] = {LogicalType::BIGINT, LogicalType::VARCHAR};
  for (const int64_t rows : {0, 100}) {
    auto chunk = std::make_unique<DataChunk>();
    chunk->Initialize(Allocator::DefaultAllocator(), types);
    for (int i = 0; i < 100; ++i) {
      chunk->data[0].Append(Value::BIGINT(i));
      chunk->data[1].Append(Value{std::string(i, 'x')});
    }
    chunk->SetChildCardinality(rows);
    const auto bytes = chunk->GetDataSize();
    const ChunkUnit unit{std::move(chunk)};
    EXPECT_EQ(unit.row_count, rows);
    EXPECT_EQ(unit.byte_size, bytes);
    EXPECT_EQ(unit.chunk->size(), rows);
  }
}

TEST(QueryLifetimeTest, LocalCollectionsCombineAndReleaseIndependentChunks) {
  Connection con;
  const std::vector<LogicalType> types{LogicalType::BIGINT,
                                       LogicalType::VARCHAR};
  for (auto memory : {QueryResultMemoryType::IN_MEMORY,
                      QueryResultMemoryType::BUFFER_MANAGED}) {
    for (bool ordered : {false, true}) {
      std::unique_ptr<DataChunk> first;
      {
        ChunkRetainedCollection left{*con.context, types, memory, ordered};
        ChunkRetainedCollection right{*con.context, types, memory, ordered};
        ChunkRetainedCollection empty{*con.context, types, memory, ordered};
        ChunkRetainedCollection result{*con.context, types, memory, ordered};
        DataChunk input;
        input.Initialize(*con.context, types);
        for (size_t start = 0; start < 5000; start += STANDARD_VECTOR_SIZE) {
          input.Reset();
          const auto count =
            std::min<size_t>(5000 - start, STANDARD_VECTOR_SIZE);
          for (size_t i = start; i < start + count; ++i) {
            input.data[0].Append(Value::BIGINT(i));
            input.data[1].Append(
              Value{absl::StrCat("long payload number ", i)});
          }
          input.SetChildCardinality(count);
          left.Append(input, 0);
          right.Append(input, 1);
        }
        result.Combine(right);
        result.Combine(empty);
        result.Combine(left);
        EXPECT_EQ(result.Count(), 10000);
        result.Finalize();
        EXPECT_EQ(result.Count(), 10000);
        first = result.FetchRaw();
        ASSERT_TRUE(first);
        auto count = first->size();
        while (auto chunk = result.FetchRaw()) {
          count += chunk->size();
        }
        EXPECT_EQ(count, 10000);
        EXPECT_FALSE(result.FetchRaw());
        EXPECT_EQ(result.Get().Count(), 10000);
        EXPECT_EQ(result.Take()->GetValue(0, 9999), Value::BIGINT(4999));
      }
      EXPECT_EQ(first->GetValue(1, 0).ToString(), "long payload number 0");
    }
  }
}

TEST(QueryLifetimeTest, RetainedAccessorsShareOneStoreAndOneCursor) {
  Connection con;
  for (auto format : {ChunkFormat::InMemory(), ChunkFormat::BufferManaged()}) {
    auto result = con.Query("SELECT i FROM range_st(5000) t(i)", format);
    result->ThrowIfError();
    EXPECT_EQ(result->RowCount(), 5000);
    EXPECT_EQ(&result->Format(), format.get());
    auto& buffer = result->GetBufferedData();
    EXPECT_EQ(buffer.Lifetime(), ResultLifetime::RETAINED);
    EXPECT_EQ(buffer.PeakBufferedBytes(), 0);
    auto first = result->Fetch();
    ASSERT_TRUE(first);
    auto& collection = result->Collection();
    EXPECT_EQ(&collection, &result->Collection());
    EXPECT_EQ(collection.Count(), 5000);
    EXPECT_EQ(collection.GetValue(0, 0), Value::BIGINT(0));
    EXPECT_EQ(collection.GetValue(0, 4999), Value::BIGINT(4999));
    int64_t count = first->size();
    for (const auto& row : *result) {
      ASSERT_EQ(row.GetValue<int64_t>(0), count++);
    }
    EXPECT_EQ(count, 5000);
    EXPECT_FALSE(result->Fetch());
    EXPECT_FALSE(result->Fetch());
    auto taken = result->TakeCollection();
    EXPECT_THROW(result->RowCount(), irs::ObjectNotInPrerequisiteState);
    EXPECT_THROW(result->Collection(), irs::ObjectNotInPrerequisiteState);
    EXPECT_THROW(result->TakeCollection(), irs::ObjectNotInPrerequisiteState);
    EXPECT_THROW(result->FetchRaw(), irs::ObjectNotInPrerequisiteState);
    result.reset();
    EXPECT_EQ(taken->Count(), 5000);
  }
}

TEST(QueryLifetimeTest, UndecidedResultWaitsForItsConsumer) {
  Connection con;
  con.Query("SET threads = 1")->ThrowIfError();
  con.Query("CREATE TEMP TABLE pairs AS SELECT 100000 AS n FROM range(2)")
    ->ThrowIfError();
  auto result = con.Submit("SELECT unnest(range(a.n)) FROM pairs a, pairs b");
  result->ThrowIfError();
  auto& buffer = result->GetBufferedData();
  EXPECT_EQ(buffer.Lifetime(), ResultLifetime::UNDECIDED);
  auto state = QueryResultState::NOT_READY;
  while (!IsObservable(state)) {
    auto wake = std::make_shared<absl::Notification>();
    state = result->ExecuteTask([wake] { wake->Notify(); });
    if (state == QueryResultState::BLOCKED ||
        state == QueryResultState::NO_TASKS_AVAILABLE) {
      ASSERT_TRUE(wake->WaitForNotificationWithTimeout(absl::Seconds(10)));
    }
  }
  ASSERT_EQ(state, QueryResultState::READY);
  EXPECT_TRUE(buffer.WaitsOnConsumer());
  EXPECT_EQ(result->ExecuteTask(), QueryResultState::READY);
  EXPECT_EQ(result->ExecuteTask(), QueryResultState::READY);
  EXPECT_EQ(buffer.Lifetime(), ResultLifetime::UNDECIDED);
  EXPECT_EQ(buffer.PeakBufferedBytes(), 0);
  EXPECT_EQ(result->Collection().Count(), 400000);
  EXPECT_EQ(buffer.Lifetime(), ResultLifetime::RETAINED);
  EXPECT_EQ(buffer.PeakBufferedBytes(), 0);
}

TEST(QueryLifetimeTest, AbandoningOrRefusingAStreamReleasesItsQuery) {
  Connection con;
  auto result = con.Submit("SELECT * FROM range(500000)");
  result->ThrowIfError();
  result->Close();
  result->Close();
  EXPECT_THROW(result->RowCount(), irs::ObjectNotInPrerequisiteState);
  EXPECT_THROW(QueryResultStream<>{con.Submit("SELECT * FROM absent_table")},
               irs::UndefinedTable);
  EXPECT_THROW(QueryResultStream<>{con.Query("SELECT 1")},
               irs::ObjectNotInPrerequisiteState);
  auto ddl = con.Submit("CREATE TEMP TABLE refused AS SELECT 42 AS i");
  ddl->Complete();
  ddl->ThrowIfError();
  ASSERT_EQ(ddl->GetStatementProperties().result_eagerness,
            ResultEagerness::FORCED);
  EXPECT_THROW(QueryResultStream<>{std::move(ddl)}, irs::InternalError);
  con.Submit("SELECT * FROM range(500000)")->ThrowIfError();
  {
    QueryResultStream stream{con.Submit("SELECT * FROM range(500000)")};
    ASSERT_TRUE(stream.Fetch());
  }
  auto retained = con.Query("SELECT i FROM refused");
  retained->ThrowIfError();
  EXPECT_EQ(retained->Collection().GetValue(0, 0), Value::INTEGER(42));
}

TEST(QueryLifetimeTest,
     StatementsChainAndPreparedExecutionsKeepSeparateResults) {
  Connection con;
  auto result = con.Query("SELECT 42; SELECT 84");
  result->ThrowIfError();
  ASSERT_TRUE(result->next);
  EXPECT_EQ(result->Collection().GetValue(0, 0), Value::INTEGER(42));
  EXPECT_EQ(result->next->Collection().GetValue(0, 0), Value::INTEGER(84));
  EXPECT_FALSE(result->next->next);
  EXPECT_TRUE(con.Submit("SELECT 42; SELECT 84")->HasError());
  auto prepared = con.Prepare("SELECT i FROM range($1::bigint) t(i)");
  ASSERT_FALSE(prepared->HasError()) << prepared->GetError();
  auto first = prepared->Submit({Value::BIGINT(1000)});
  ASSERT_EQ(first->Collection().Count(), 1000);
  auto second = prepared->Submit({Value::BIGINT(2000)});
  second->ThrowIfError();
  EXPECT_NE(&first->GetBufferedData(), &second->GetBufferedData());
  EXPECT_EQ(second->RowCount(), 2000);
  EXPECT_EQ(first->RowCount(), 1000);
}

TEST(QueryLifetimeTest, OrderedAndUnorderedSinksRetainOrDrainEveryRow) {
  Connection con;
  con.Query("SET SESSION preserve_insertion_order = true")->ThrowIfError();
  con.Query("SET max_streaming_buffer_size = '1B'")->ThrowIfError();
  con.Query("CREATE TEMP TABLE batches AS SELECT i FROM range(200000) t(i)")
    ->ThrowIfError();
  for (const bool ordered : {true, false}) {
    if (!ordered) {
      con.Query("SET SESSION preserve_insertion_order = false")->ThrowIfError();
    }
    for (auto sql :
         {"SELECT i FROM range_st(200000) t(i)", "SELECT i FROM batches"}) {
      for (bool drain : {false, true}) {
        auto handle = con.Submit(sql);
        handle->ThrowIfError();
        auto& buffer = handle->GetBufferedData();
        EXPECT_EQ(buffer.PeakBufferedBytes(), 0);
        std::vector<int64_t> rows;
        rows.reserve(200000);
        idx_t largest = 0;
        const auto read = [&](auto& source) {
          while (auto chunk = source.Fetch()) {
            largest = std::max(largest, chunk->GetDataSize());
            for (const auto entry : chunk->data[0].template Values<int64_t>()) {
              rows.push_back(entry.GetValue());
            }
          }
          EXPECT_FALSE(source.HasError()) << source.GetError();
          EXPECT_FALSE(source.Fetch());
        };
        if (drain) {
          QueryResultStream stream{std::move(handle)};
          EXPECT_EQ(buffer.Lifetime(), ResultLifetime::DRAINING);
          read(stream);
          EXPECT_GT(largest, 0);
          if (buffer.FormatContext().ordering ==
              ResultOrdering::BATCH_INDEX_ORDERED) {
            EXPECT_GE(buffer.PeakBufferedBytes(), largest);
            EXPECT_LE(buffer.PeakBufferedBytes(), 2 * largest);
          } else {
            EXPECT_EQ(buffer.PeakBufferedBytes(), largest);
          }
          EXPECT_GE(buffer.PeakStreamingBytes(), buffer.PeakBufferedBytes());
        } else {
          handle->Complete();
          EXPECT_EQ(buffer.Lifetime(), ResultLifetime::RETAINED);
          EXPECT_EQ(buffer.PeakBufferedBytes(), 0);
          read(*handle);
          EXPECT_EQ(handle->RowCount(), 200000);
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

TEST(QueryLifetimeTest, EmptyResultsStayExhausted) {
  Connection con;
  for (const auto* sql : {"SELECT * FROM range(0)",
                          "SELECT i FROM range(100000) t(i) WHERE i < 0"}) {
    QueryResultStream stream{con.Submit(sql)};
    EXPECT_FALSE(stream.Fetch());
    EXPECT_FALSE(stream.Fetch());
    EXPECT_FALSE(stream.HasError());
    EXPECT_EQ(con.Submit(sql)->RowCount(), 0);
  }
}

TEST(QueryLifetimeTest, AStreamAndItsNestedPayloadOutliveTheConnection) {
  std::unique_ptr<DataChunk> last;
  {
    auto handle = [] {
      Connection con;
      con.Query("SET max_streaming_buffer_size = '10KB'")->ThrowIfError();
      return con.Submit(
        "SELECT [i, i + 1], 'payload beyond inlining length ' || i "
        "FROM range_st(100000) t(i)");
    }();
    QueryResultStream stream{std::move(handle)};
    size_t rows = 0;
    while (auto chunk = stream.Fetch()) {
      rows += chunk->size();
      last = std::move(chunk);
    }
    ASSERT_FALSE(stream.HasError()) << stream.GetError();
    ASSERT_EQ(rows, 100000);
  }
  ASSERT_TRUE(last);
  const auto row = last->size() - 1;
  EXPECT_EQ(last->GetValue(0, row).ToString(), "[99999, 100000]");
  EXPECT_EQ(last->GetValue(1, row).ToString(),
            "payload beyond inlining length 99999");
}

TEST(QueryLifetimeTest, ExecutionFailureEndsTheStreamAndAbortsTheTransaction) {
  Connection con;
  con.Query("SET threads = 1")->ThrowIfError();
  con.Query("SET max_streaming_buffer_size = '1B'")->ThrowIfError();
  constexpr auto kError =
    "SELECT (CASE WHEN i = 40000 THEN 'boom' ELSE i::varchar END)::int "
    "FROM range_st(50000) t(i)";
  auto retained = con.Submit(kError);
  retained->Complete();
  ASSERT_TRUE(retained->HasError());
  EXPECT_TRUE(retained->GetError().contains("boom"));
  EXPECT_EQ(retained->RowCount(), 0);
  EXPECT_THROW(retained->Collection(), irs::InvalidTextRepresentation);
  con.BeginTransaction();
  QueryResultStream stream{con.Submit(kError)};
  ASSERT_TRUE(stream.Fetch());
  while (stream.Fetch()) {
  }
  ASSERT_TRUE(stream.HasError());
  EXPECT_TRUE(stream.GetError().contains("boom"));
  EXPECT_TRUE(con.context->Session().Aborted());
  con.Rollback();
  EXPECT_FALSE(con.context->Session().Aborted());
  EXPECT_TRUE(con.context->Session().AutoCommit());
}

TEST(QueryLifetimeTest, InterruptWhileIdleOrAfterAPartialDrain) {
  Connection con;
  con.Query("SET max_streaming_buffer_size = '1B'")->ThrowIfError();
  for (bool started : {false, true}) {
    QueryResultStream stream{con.Submit("SELECT * FROM range(10000000)")};
    if (started) {
      ASSERT_TRUE(stream.Fetch());
    }
    con.Interrupt();
    while (stream.Fetch()) {
    }
    ASSERT_TRUE(stream.HasError());
    EXPECT_EQ(con.Query("SELECT 42")->RowCount(), 1);
  }
}

TEST(QueryLifetimeTest, CommitDiscardsLateInterruptsUntilTheNextStatement) {
  Connection con;
  auto& context = *con.context;
  for (const bool pending : {false, true}) {
    if (pending) {
      con.Interrupt();
      EXPECT_TRUE(context.IsInterrupted());
      EXPECT_THROW(context.InterruptCheck(), irs::QueryCanceled);
    }
    context.SuppressInterrupts();
    con.Interrupt();
    EXPECT_FALSE(context.IsInterrupted());
    EXPECT_NO_THROW(context.InterruptCheck());
    context.ClearInterrupt();
    con.Interrupt();
    EXPECT_TRUE(context.IsInterrupted());
    EXPECT_THROW(context.InterruptCheck(), irs::QueryCanceled);
    context.ClearInterrupt();
    EXPECT_NO_THROW(context.InterruptCheck());
  }
  con.BeginTransaction();
  con.Query("CREATE TEMP TABLE committed(i INTEGER)")->ThrowIfError();
  con.Commit();
  con.Interrupt();
  EXPECT_FALSE(context.IsInterrupted());
  EXPECT_NO_THROW(context.InterruptCheck());
  con.Query("INSERT INTO committed VALUES (42)")->ThrowIfError();
  con.Interrupt();
  EXPECT_TRUE(context.IsInterrupted());
  con.Query("SELECT * FROM committed")->ThrowIfError();
}

TEST(QueryLifetimeTest, ExtractPlanRequiresASingleStatement) {
  Connection con;
  ASSERT_TRUE(con.context->ExtractPlan("SELECT 42"));
  EXPECT_THROW(con.context->ExtractPlan("SELECT 42; SELECT 84"),
               std::exception);
}

}  // namespace
}  // namespace duckdb
