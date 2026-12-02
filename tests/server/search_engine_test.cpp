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

#include <gtest/gtest.h>

#include <duckdb/main/client_context.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <thread>

#include "runtime/runtime.h"
#include "search/engine.h"

namespace sdb::search {
namespace {

TEST(SearchEngineTest, ManualCompactionKeepsAnnWorkersWhenEverySlotIsBusy) {
  Runtime runtime{1};
  SearchEngine engine{runtime};
  int held = 0;
  while (engine.TryAcquireCompaction()) {
    ++held;
  }
  ASSERT_EQ(held, SearchEngine::MaxConcurrentCompactions());
  {
    const ManualCompactionSlot slot;
    EXPECT_EQ(slot.BuildWorkers().width, SearchEngine::MaxAnnBuildWorkers());
  }
  for (; held != 0; --held) {
    engine.ReleaseCompaction();
  }
}

TEST(SearchEngineTest, SnapshotWorkersTakeOnlyFreeCompactionSlots) {
  Runtime runtime{1};
  SearchEngine engine{runtime};
  const auto slots =
    static_cast<uint32_t>(SearchEngine::MaxConcurrentCompactions());
  ASSERT_TRUE(engine.TryAcquireCompaction());

  const auto held = engine.AcquireCompactionWorkers(slots + 8, 0);
  EXPECT_EQ(held, slots);
  EXPECT_EQ(engine.FreeCompactionSlots(), 0);
  EXPECT_EQ(engine.AcquireCompactionWorkers(4, held), 0U);

  engine.ReleaseCompaction();
  EXPECT_EQ(engine.AcquireCompactionWorkers(4, held), 1U);
  EXPECT_EQ(engine.FreeCompactionSlots(), 0);

  engine.ReleaseCompactionWorkers(held + 1);
  EXPECT_EQ(engine.FreeCompactionSlots(), static_cast<int>(slots));
}

TEST(SearchEngineTest, SnapshotRunsOnItsOwnThreadWhenEverySlotIsBusy) {
  Runtime runtime{1};
  SearchEngine engine{runtime};
  int busy = 0;
  while (engine.TryAcquireCompaction()) {
    ++busy;
  }
  const auto caller = std::this_thread::get_id();
  size_t tasks = 0;
  engine.ParallelSnapshot(16, [&](size_t) {
    EXPECT_EQ(std::this_thread::get_id(), caller);
    ++tasks;
  });
  EXPECT_EQ(tasks, 16U);
  EXPECT_EQ(engine.FreeCompactionSlots(), 0);
  for (; busy != 0; --busy) {
    engine.ReleaseCompaction();
  }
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
            scheduler.NumberOfThreads());
}

}  // namespace
}  // namespace sdb::search
