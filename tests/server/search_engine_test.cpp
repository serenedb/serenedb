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
#include <gtest/gtest.h>

#include <algorithm>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <thread>

#include "runtime/runtime.h"
#include "search/engine.h"

namespace sdb::search {
namespace {

TEST(SearchEngineTest, SnapshotWorkersTakeOnlyFreeCompactionSlots) {
  Runtime runtime{1};
  SearchEngine engine{runtime};
  const auto slots =
    static_cast<uint32_t>(SearchEngine::MaxConcurrentCompactions());

  const auto held = engine.AcquireCompactionWorkers(slots + 8, 0);
  EXPECT_EQ(held, slots + 1);
  EXPECT_EQ(engine.AcquireCompactionWorkers(4, held), 0U);
  EXPECT_EQ(engine.AcquireCompactionWorkers(4, 0), 1U);

  engine.ReleaseCompactionWorkers(held);
  const auto again = engine.AcquireCompactionWorkers(slots + 8, 0);
  EXPECT_EQ(again, slots + 1);
  engine.ReleaseCompactionWorkers(again);
}

TEST(SearchEngineTest, SnapshotRunsOnItsOwnThreadWhenEverySlotIsBusy) {
  Runtime runtime{1};
  SearchEngine engine{runtime};
  const auto busy = engine.AcquireCompactionWorkers(
    static_cast<uint32_t>(SearchEngine::MaxConcurrentCompactions()) + 1, 0);
  const auto caller = std::this_thread::get_id();
  size_t tasks = 0;
  engine.ParallelSnapshot(16, [&](size_t) {
    EXPECT_EQ(std::this_thread::get_id(), caller);
    ++tasks;
  });
  EXPECT_EQ(tasks, 16U);
  engine.ReleaseCompactionWorkers(busy);
}

TEST(SearchEngineTest, MergesAreRefusedOnceTheEngineStops) {
  Runtime runtime{1};
  SearchEngine engine{runtime};
  ASSERT_TRUE(engine.EnterMerge());
  engine.LeaveMerge();
  engine.Stop();
  EXPECT_FALSE(engine.EnterMerge());
}

TEST(SearchEngineTest, MergeContextsStartEveryLeaseClean) {
  Runtime runtime{1};
  SearchEngine engine{runtime};
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(
    irs::DuckDBEngine::Instance().instance());
  auto session = scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND);
  const duckdb::ClientContext* leased = nullptr;
  {
    const MergeContexts::Lease merge{engine.Merges(),
                                     {.account = session, .threads = 1}};
    leased = &*merge;
    EXPECT_EQ((*merge).GetSchedulerAccount(), session);
    EXPECT_EQ(duckdb::TaskScheduler::QueryThreads(*merge), 1U);
    (*merge).Interrupt();
  }
  EXPECT_EQ(session.use_count(), 1);
  const auto background = engine.BackgroundMerges();
  const MergeContexts::Lease merge{engine.Merges(), background};
  EXPECT_EQ(&*merge, leased);
  EXPECT_FALSE((*merge).InterruptPending());
  EXPECT_EQ((*merge).GetSchedulerAccount(), background.account);
  EXPECT_EQ(duckdb::TaskScheduler::QueryThreads(*merge),
            std::max<duckdb::idx_t>(1, scheduler.NumberOfThreads() / 2));
}

TEST(SearchEngineTest, BackgroundMergesRunOnTheCompactionThreads) {
  Runtime runtime{1};
  SearchEngine engine{runtime};
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(
    irs::DuckDBEngine::Instance().instance());
  auto connection = irs::DuckDBEngine::Instance().CreateConnection();
  ASSERT_FALSE(
    connection->Query("SET GLOBAL sdb_compaction_threads = 3")->HasError());
  absl::Cleanup reset = [&] {
    connection->Query("RESET GLOBAL sdb_compaction_threads");
  };
  const auto background = engine.BackgroundMerges();
  EXPECT_EQ(background.threads, 3U);
  const MergeContexts::Lease merge{engine.Merges(), background};
  EXPECT_EQ(duckdb::TaskScheduler::QueryThreads(*merge),
            std::min<duckdb::idx_t>(3, scheduler.NumberOfThreads()));
}

}  // namespace
}  // namespace sdb::search
