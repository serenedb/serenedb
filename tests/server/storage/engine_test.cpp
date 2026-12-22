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
#include <absl/synchronization/mutex.h>
#include <gtest/gtest.h>

#include <algorithm>
#include "server/session/client_context.hpp"
#include "server/session/connection.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "server/database/runtime.hpp"
#include <thread>
#include <vector>

#include "server/storage/engine.hpp"

namespace sdb::search {
namespace {

TEST(SearchEngineTest, SnapshotsRunOnAtMostTheCompactionThreads) {
  auto& runtime = irs::Runtime::Get();
  SearchEngine engine{runtime};
  auto connection = irs::Runtime::Get().CreateConnection();
  absl::Cleanup reset = [&] {
    connection->Query("RESET GLOBAL compaction_threads");
  };
  const auto threads_of_snapshot = [&] {
    absl::Mutex mutex;
    std::vector<std::thread::id> threads;
    engine.ParallelSnapshot(64, [&](size_t) {
      absl::MutexLock lock{&mutex};
      threads.push_back(std::this_thread::get_id());
    });
    EXPECT_EQ(threads.size(), 64U);
    absl::c_sort(threads);
    return std::ranges::unique(threads).begin() - threads.begin();
  };

  ASSERT_FALSE(
    connection->Query("SET GLOBAL compaction_threads = 1")->HasError());
  EXPECT_EQ(threads_of_snapshot(), 1);
  ASSERT_FALSE(
    connection->Query("SET GLOBAL compaction_threads = 2")->HasError());
  EXPECT_LE(threads_of_snapshot(), 2);
}

TEST(SearchEngineTest, MergesAreRefusedOnceTheEngineStops) {
  auto& runtime = irs::Runtime::Get();
  SearchEngine engine{runtime};
  ASSERT_TRUE(engine.EnterMerge());
  engine.LeaveMerge();
  engine.Stop();
  EXPECT_FALSE(engine.EnterMerge());
}

TEST(SearchEngineTest, MergeContextsStartEveryLeaseClean) {
  auto& runtime = irs::Runtime::Get();
  SearchEngine engine{runtime};
  auto& scheduler =
    duckdb::TaskScheduler::GetScheduler(irs::Runtime::Get().Db());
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
  auto& runtime = irs::Runtime::Get();
  SearchEngine engine{runtime};
  auto& scheduler =
    duckdb::TaskScheduler::GetScheduler(irs::Runtime::Get().Db());
  auto connection = irs::Runtime::Get().CreateConnection();
  ASSERT_FALSE(
    connection->Query("SET GLOBAL compaction_threads = 3")->HasError());
  absl::Cleanup reset = [&] {
    connection->Query("RESET GLOBAL compaction_threads");
  };
  const auto background = engine.BackgroundMerges();
  EXPECT_EQ(background.threads, 3U);
  const MergeContexts::Lease merge{engine.Merges(), background};
  EXPECT_EQ(duckdb::TaskScheduler::QueryThreads(*merge),
            std::min<duckdb::idx_t>(3, scheduler.NumberOfThreads()));
}

}  // namespace
}  // namespace sdb::search
