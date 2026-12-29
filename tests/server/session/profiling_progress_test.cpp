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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/notification.h>
#include <absl/time/time.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <string_view>
#include <thread>
#include <utility>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/session/connection.hpp"
#include "server/session/parse_iterator.hpp"
#include "server/session/profiler/query_profiler.hpp"
#include "server/session/progress/bar.hpp"
#include "server/session/progress/terminal_bar_display.hpp"
#include "server/session/result/query_result_stream.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb {
namespace {

TEST(ProfileOutputTest, RenderOnlyTrackedMetrics) {
  Connection con;
  con.Query("SET enable_profiling = 'no_output'")->ThrowIfError();
  auto& profiler = QueryProfiler::Get(*con.context);
  ASSERT_TRUE(profiler.IsEnabled());
  EXPECT_FALSE(profiler.MetricIsTracked("operator.timing"));
  constexpr std::string_view kQuery =
    "SELECT * FROM (SELECT 42) a, (SELECT 33) b";
  con.Query(kQuery)->ThrowIfError();
  EXPECT_TRUE(profiler.MetricIsTracked("operator.timing"));
  EXPECT_FALSE(profiler.ToString(ProfilerPrintFormat::Text()).empty());
  EXPECT_TRUE(profiler.ToString(ProfilerPrintFormat::JSON()).contains(kQuery));
  con
    .Query(
      "SET tracked_metrics = ['query.cpu_time', 'query.total_time', "
      "'operator.timing', 'operator.type']")
    ->ThrowIfError();
  con.Query(kQuery)->ThrowIfError();
  for (const auto& format :
       {ProfilerPrintFormat::Text(), ProfilerPrintFormat::JSON()}) {
    const auto output = profiler.ToString(format);
    EXPECT_FALSE(output.empty());
    EXPECT_FALSE(output.contains(kQuery));
  }
  con.Query("SET threads=1")->ThrowIfError();
  EXPECT_FALSE(profiler.MetricIsTracked("operator.timing"));
}

TEST(ProfileOutputTest, DisablingResetsTheActiveQuery) {
  Connection con;
  con.Query("SET enable_profiling = 'no_output'")->ThrowIfError();
  con.Query("SELECT 41")->ThrowIfError();
  auto& profiler = QueryProfiler::Get(*con.context);
  EXPECT_TRUE(profiler.IsEnabled());
  con.Query("CALL disable_profiling()")->ThrowIfError();
  EXPECT_FALSE(profiler.IsEnabled());
  EXPECT_TRUE(profiler.GetQuerySQL().empty());
  EXPECT_EQ(
    profiler.GetQueryMetrics().GetStringMetricInSeconds("query.total_time"), 0);
  con.Query("SET enable_profiling = 'no_output'")->ThrowIfError();
  con.Query("SELECT 42")->ThrowIfError();
  EXPECT_TRUE(
    profiler.ToString(ProfilerPrintFormat::JSON()).contains("SELECT 42"));
}

TEST(ProfileOutputTest,
     ExtractionDoesNotStartAProfileAndEachStatementGetsItsOwnParserTime) {
  Connection con;
  con.Query("SET tracked_metrics = ['parser.total_time', 'query.sql']")
    ->ThrowIfError();
  con.Query("SET enable_profiling = 'no_output'")->ThrowIfError();
  auto& profiler = QueryProfiler::Get(*con.context);
  auto statements = con.ExtractStatements("SELECT 44;");
  EXPECT_EQ(statements.size(), 1);
  EXPECT_TRUE(profiler.GetQuerySQL().empty());
  con.Query("SELECT 7;")->ThrowIfError();
  auto output = profiler.ToString(ProfilerPrintFormat::JSON());
  EXPECT_TRUE(output.contains("\"parser\""));
  EXPECT_TRUE(output.contains("SELECT 7;"));
  ParseIterator iterator{*con.context, "SELECT 42; SELECT 43;"};
  for (const auto* expected : {"SELECT 42;", "SELECT 43;"}) {
    ASSERT_TRUE(iterator.Peek());
    auto statement = iterator.GetStatement();
    ASSERT_TRUE(statement);
    EXPECT_TRUE(statement->query.contains(expected));
    con.Query(std::move(statement))->ThrowIfError();
    output = profiler.ToString(ProfilerPrintFormat::JSON());
    EXPECT_TRUE(output.contains("\"parser\""));
    EXPECT_TRUE(output.contains(expected));
    EXPECT_FALSE(output.contains("SELECT 7;"));
  }
  EXPECT_FALSE(iterator.Peek());
}

TEST(ProfileOutputTest, RemainingTimeUsesProgressAndClampsTheRate) {
  using Display = TerminalProgressBarDisplay;
  EXPECT_DOUBLE_EQ(Display::EstimateRemainingSeconds(0, 10), 2147483647.0);
  EXPECT_DOUBLE_EQ(Display::EstimateRemainingSeconds(25, 10), 30);
  EXPECT_DOUBLE_EQ(Display::EstimateRemainingSeconds(50, 100), 100);
  EXPECT_DOUBLE_EQ(Display::EstimateRemainingSeconds(100, 10), 0);
  EXPECT_DOUBLE_EQ(Display::EstimateRemainingSeconds(50, 100, 1), 50);
  EXPECT_DOUBLE_EQ(Display::EstimateRemainingSeconds(50, 100, 4), 50);
  EXPECT_DOUBLE_EQ(Display::EstimateRemainingSeconds(50, 100, 0.1), 200);
}

struct ProgressGate {
  std::atomic_flag first;
  absl::Notification entered;
  absl::Notification open;
};

std::atomic<ProgressGate*> gProgressGate = nullptr;

void PauseProgress(DataChunk& args, ExpressionState&, Vector& result) {
  auto* gate = gProgressGate.load();
  if (!gate->first.test_and_set()) {
    gate->entered.Notify();
  }
  if (!gate->open.WaitForNotificationWithTimeout(absl::Seconds(10))) {
    throw InvalidInputException("progress gate was not released");
  }
  result.Reference(args.data[0]);
}

void RegisterProgressGate(BuiltinFunctions& loader) {
  loader.AddFunction(ScalarFunction{"pause_progress",
                                    {LogicalType::BIGINT},
                                    LogicalType::BIGINT,
                                    PauseProgress});
}

SDB_TEST_FUNCTIONS kProgressGate{"progress gate", &RegisterProgressGate};

class ScanProgressTest : public TestBase {
 protected:
  void Enable(Connection& con) {
    con.Query("SET enable_progress_bar=true")->ThrowIfError();
    con.Query("SET enable_progress_bar_print=false")->ThrowIfError();
  }
};

TEST_F(ScanProgressTest, InterruptWhileReadingTheFirstOfTwoGlobs) {
  const tests::ScopedSetting threads{"threads", Value::BIGINT(2)};
  Connection con;
  Enable(con);
  const auto prefix = (test_dir() / "progress_").string();
  for (const auto* suffix : {"a", "b"}) {
    con
      .Query(absl::StrCat("COPY (SELECT i FROM range(1000) t(i)) TO '", prefix,
                          suffix, ".csv' (HEADER)"))
      ->ThrowIfError();
  }
  ProgressGate gate;
  gProgressGate = &gate;
  absl::Cleanup clear = [] { gProgressGate = nullptr; };
  auto result =
    con.Submit(absl::StrCat("SELECT sum(pause_progress(i)) FROM read_csv(['",
                            prefix, "a*.csv', '", prefix, "b*.csv'])"));
  result->ThrowIfError();
  EXPECT_TRUE(gate.entered.WaitForNotificationWithTimeout(absl::Seconds(10)));
  con.Interrupt();
  EXPECT_LE(con.context->GetQueryProgress().GetPercentage(), 100);
  gate.open.Notify();
  result->Complete();
  EXPECT_TRUE(result->HasError());
  con.context->ClearInterrupt();
  con.Query("SELECT 42")->ThrowIfError();
}

TEST_F(ScanProgressTest, WorkersReportProgressBeforeTheClientCollects) {
  const tests::ScopedSetting threads{"threads", Value::BIGINT(4)};
  Connection con;
  con
    .Query(
      "CREATE TEMP TABLE progress_rows AS SELECT i, i%10 AS j FROM "
      "range(1000000) t(i)")
    ->ThrowIfError();
  Enable(con);
  auto result = con.Submit("SELECT sum(i) FROM progress_rows");
  result->ThrowIfError();
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds(10);
  auto percentage = con.context->GetQueryProgress().GetPercentage();
  while (percentage <= 0 && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
    percentage = con.context->GetQueryProgress().GetPercentage();
  }
  EXPECT_GT(percentage, 0);
  EXPECT_LE(percentage, 100);
  result->Complete();
  result->ThrowIfError();
  EXPECT_EQ(result->Collection().GetValue(0, 0).ToString(), "499999500000");

  for (const auto* threads : {"1", "2"}) {
    con.Query(absl::StrCat("SET threads=", threads))->ThrowIfError();
    for (const auto* sql :
         {"SELECT count(*) FROM progress_rows",
          "SELECT count(*) FROM progress_rows a JOIN progress_rows b USING(i)",
          "SELECT count(*) FROM progress_rows WHERE i=(SELECT min(j) FROM "
          "progress_rows)"}) {
      auto count = con.Query(sql);
      count->ThrowIfError();
      EXPECT_EQ(count->RowCount(), 1);
    }
    con.Query("SET max_streaming_buffer_size='64KB'")->ThrowIfError();
    QueryResultStream stream{con.Submit("SELECT i FROM progress_rows")};
    auto first = stream.Fetch();
    ASSERT_TRUE(first);
    auto progress = con.context->GetQueryProgress();
    EXPECT_GE(progress.GetPercentage(), 0);
    EXPECT_LT(progress.GetPercentage(), 100);
    idx_t rows = first->size();
    while (auto chunk = stream.Fetch()) {
      rows += chunk->size();
    }
    EXPECT_FALSE(stream.HasError()) << stream.GetError();
    EXPECT_EQ(rows, 1000000);
  }
}

}  // namespace
}  // namespace duckdb
