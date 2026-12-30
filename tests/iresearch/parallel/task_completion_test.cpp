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

#include <absl/synchronization/notification.h>
#include <absl/time/time.h>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace duckdb {
namespace {

class TaskCompletionTest : public TestBase {};

class CountingTask final : public BaseExecutorTask {
 public:
  CountingTask(TaskExecutor& executor, std::atomic<int>& ran,
               std::atomic<int>& cancelled)
    : BaseExecutorTask{executor}, _ran{ran}, _cancelled{cancelled} {}

  void ExecuteTask() final { ++_ran; }
  void Cancel() final { ++_cancelled; }

 private:
  std::atomic<int>& _ran;
  std::atomic<int>& _cancelled;
};

class SteppingTask final : public BaseExecutorTask {
 public:
  SteppingTask(TaskExecutor& executor, std::atomic<int>& steps)
    : BaseExecutorTask{executor}, _steps{steps} {}

  TaskExecutionResult ExecuteTaskStep() final {
    return ++_steps == 128 ? TaskExecutionResult::TASK_FINISHED
                           : TaskExecutionResult::TASK_NOT_FINISHED;
  }

 private:
  std::atomic<int>& _steps;
};

TEST_F(TaskCompletionTest, IncrementalAndCancelledTasksAlwaysRetire) {
  TaskScheduler scheduler;
  EXPECT_THROW(scheduler.SetThreads(0, 0), irs::SqlException);
  EXPECT_THROW(scheduler.SetThreads(1, 2), irs::SqlException);
  for (const auto external : {4U, 0U}) {
    scheduler.SetThreads(4, external);
    scheduler.RelaunchThreads();
    EXPECT_EQ(scheduler.HasWorkers(), external == 0);
    std::atomic<int> steps{0};
    TaskExecutor incremental{scheduler};
    incremental.ScheduleTask(
      std::make_unique<SteppingTask>(incremental, steps));
    incremental.WorkOnTasks();
    EXPECT_EQ(steps.load(), 128);
    std::array<std::atomic<int>, 256> ran{};
    std::array<std::atomic<int>, 256> cancelled{};
    TaskExecutor executor{scheduler};
    for (size_t i = 0; i < ran.size(); ++i) {
      executor.ScheduleTask(
        std::make_unique<CountingTask>(executor, ran[i], cancelled[i]));
    }
    executor.CancelAndDrain();
    EXPECT_TRUE(executor.IsCancelled());
    for (size_t i = 0; i < ran.size(); ++i) {
      EXPECT_EQ(ran[i] + cancelled[i], 1);
      if (external != 0) {
        EXPECT_EQ(cancelled[i].load(), 1);
      }
    }
  }
}

TEST_F(TaskCompletionTest, RemovingWorkersStillDrainsTheQueue) {
  TaskScheduler scheduler;
  scheduler.SetThreads(4, 0);
  scheduler.RelaunchThreads();
  absl::Notification started;
  absl::Notification release;
  std::atomic<int> completed{0};
  TaskExecutor executor{scheduler};
  executor.ScheduleTask(
    [&] {
      started.Notify();
      release.WaitForNotification();
      ++completed;
    },
    "First");
  EXPECT_TRUE(started.WaitForNotificationWithTimeout(absl::Seconds(10)));
  for (int i = 0; i < 128; ++i) {
    executor.ScheduleTask([&] { ++completed; }, "Queued");
  }
  scheduler.SetThreads(1, 1);
  release.Notify();
  scheduler.RelaunchThreads();
  executor.WorkOnTasks();
  EXPECT_FALSE(scheduler.HasWorkers());
  EXPECT_EQ(completed.load(), 129);
}

TEST_F(TaskCompletionTest, LimitAndJoinApplyWithOrWithoutAsyncWorkers) {
  for (const auto threads : {0U, 4U}) {
    TaskScheduler scheduler;
    scheduler.SetThreads(threads + 1, 1);
    scheduler.SetAsyncThreads(threads);
    scheduler.RelaunchThreads();
    EXPECT_EQ(scheduler.NumberOfAsyncThreads(), threads);
    std::atomic<int> running{0};
    std::atomic<int> completed{0};
    std::atomic<int> peak{0};
    TaskExecutor executor{scheduler, TaskSchedulerType::ASYNC};
    for (int i = 0; i < 40; ++i) {
      executor.ScheduleTask(
        [&] {
          const auto concurrent = ++running;
          auto old = peak.load();
          while (old < concurrent &&
                 !peak.compare_exchange_weak(old, concurrent)) {
          }
          std::this_thread::yield();
          --running;
          ++completed;
        },
        "Limited", 3);
    }
    executor.Join();
    EXPECT_EQ(completed.load(), 40);
    EXPECT_LE(peak.load(), 3);
    EXPECT_FALSE(executor.HasError());
    executor.ScheduleTask(
      [] {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                        ERR_MSG("the first task fails"));
      },
      "Failing");
    executor.Join();
    ASSERT_TRUE(executor.HasError());
    executor.ScheduleTask([&] { ++completed; }, "Retired");
    executor.Join();
    EXPECT_EQ(completed.load(), 40);
    EXPECT_THROW(executor.WorkOnTasks(), irs::IoError);
  }
}

class NotifyTask final : public BaseExecutorTask {
 public:
  NotifyTask(TaskExecutor& executor, absl::Notification& ran)
    : BaseExecutorTask{executor}, _ran{ran} {}
  void ExecuteTask() final { _ran.Notify(); }

 private:
  absl::Notification& _ran;
};

TEST_F(TaskCompletionTest,
       StartRetainsOwnershipWithoutWorkersAndBypassesOccupiedSlots) {
  TaskScheduler scheduler;
  scheduler.SetThreads(1, 1);
  scheduler.RelaunchThreads();
  absl::Notification occupied;
  absl::Notification release;
  absl::Notification ran;
  TaskExecutor waited{scheduler};
  std::unique_ptr<BaseExecutorTask> task =
    std::make_unique<NotifyTask>(waited, ran);
  EXPECT_FALSE(waited.StartTask(task));
  ASSERT_TRUE(task);
  waited.WorkOnTasks();
  EXPECT_FALSE(ran.HasBeenNotified());

  scheduler.SetThreads(1, 0);
  scheduler.RelaunchThreads();
  TaskExecutor busy{scheduler,
                    scheduler.CreateAccount(SchedulerClass::FOREGROUND)};
  busy.ScheduleTask(
    [&] {
      occupied.Notify();
      release.WaitForNotification();
    },
    "Occupied");
  EXPECT_TRUE(occupied.WaitForNotificationWithTimeout(absl::Seconds(10)));
  EXPECT_TRUE(waited.StartTask(task));
  EXPECT_FALSE(task);
  EXPECT_TRUE(ran.WaitForNotificationWithTimeout(absl::Seconds(10)));
  release.Notify();
  busy.WorkOnTasks();
  waited.WorkOnTasks();
}

TEST_F(TaskCompletionTest, BlockingCallsLeaveTheirSlotsForNewWork) {
  TaskScheduler scheduler;
  scheduler.SetThreads(2, 0);
  scheduler.RelaunchThreads();
  for (const auto count : {8, 4, 2}) {
    std::atomic<int> waiting{0};
    absl::Notification ready;
    absl::Notification release;
    absl::Notification ran;
    TaskExecutor executor{scheduler,
                          scheduler.CreateAccount(SchedulerClass::FOREGROUND)};
    for (int i = 0; i < count; ++i) {
      executor.ScheduleTask(
        [&] {
          TaskScheduler::BlockingScope pause{count > 2};
          if (++waiting == count) {
            ready.Notify();
          }
          release.WaitForNotification();
          --waiting;
        },
        "Waiting");
    }
    EXPECT_TRUE(ready.WaitForNotificationWithTimeout(absl::Seconds(10)));
    executor.ScheduleTask([&] { ran.Notify(); }, "NewWork");
    EXPECT_TRUE(ran.WaitForNotificationWithTimeout(absl::Seconds(10)));
    EXPECT_EQ(waiting.load(), count);
    release.Notify();
    executor.WorkOnTasks();
    EXPECT_EQ(waiting.load(), 0);
  }
}

TEST_F(TaskCompletionTest, NestedExecutorUsesIdleWorkersWhileItsOwnerDrains) {
  TaskScheduler scheduler;
  scheduler.SetThreads(4, 0);
  scheduler.RelaunchThreads();
  absl::Notification done;
  std::atomic<int> met{0};
  TaskExecutor owner{scheduler,
                     scheduler.CreateAccount(SchedulerClass::FOREGROUND)};
  owner.ScheduleTask(
    [&] {
      std::atomic<int> started{0};
      absl::Notification arrived;
      TaskExecutor nested{scheduler,
                          scheduler.CreateAccount(SchedulerClass::FOREGROUND)};
      for (int i = 0; i < 3; ++i) {
        nested.ScheduleTask(
          [&] {
            if (++started == 3) {
              arrived.Notify();
            }
            if (arrived.WaitForNotificationWithTimeout(absl::Seconds(5))) {
              ++met;
            }
          },
          "Arrive");
      }
      nested.WorkOnTasks();
      done.Notify();
    },
    "Drain");
  EXPECT_TRUE(done.WaitForNotificationWithTimeout(absl::Seconds(15)));
  owner.WorkOnTasks();
  EXPECT_EQ(met.load(), 3);
}

}  // namespace
}  // namespace duckdb
