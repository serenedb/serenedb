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

#include <atomic>
#include <string_view>

#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace duckdb {
namespace {

class AsyncTaskExecutorTest : public TestBase {
 protected:
  void Start(idx_t threads) {
    scheduler.SetThreads(threads + 1, 1);
    scheduler.SetAsyncThreads(threads);
    scheduler.RelaunchThreads();
    ASSERT_EQ(scheduler.NumberOfAsyncThreads(), threads);
  }

  TaskScheduler scheduler;
};

TEST_F(AsyncTaskExecutorTest, DrainsAllScheduledTasksAndJoinsTwice) {
  Start(4);
  std::atomic<int> completed{0};
  TaskExecutor executor{scheduler, TaskSchedulerType::ASYNC};
  for (int i = 0; i < 50; ++i) {
    executor.ScheduleTask([&] { ++completed; }, "Count");
  }
  executor.WorkOnTasks();
  EXPECT_EQ(completed.load(), 50);
  for (int i = 0; i < 10; ++i) {
    executor.ScheduleTask([&] { ++completed; }, "Count");
  }
  executor.Join();
  EXPECT_EQ(completed.load(), 60);
  executor.Join();
  ASSERT_FALSE(executor.HasError());
  EXPECT_EQ(completed.load(), 60);
}

TEST_F(AsyncTaskExecutorTest, RunsConcurrentTasks) {
  Start(4);
  std::atomic<int> entered{0};
  absl::Notification concurrent;
  absl::Notification release;
  TaskExecutor executor{scheduler, TaskSchedulerType::ASYNC};
  for (int i = 0; i < 4; ++i) {
    executor.ScheduleTask(
      [&] {
        if (++entered == 2) {
          concurrent.Notify();
        }
        release.WaitForNotification();
      },
      "WaitTogether");
  }
  EXPECT_TRUE(concurrent.WaitForNotificationWithTimeout(absl::Seconds(5)));
  release.Notify();
  executor.WorkOnTasks();
  EXPECT_EQ(entered.load(), 4);
}

TEST_F(AsyncTaskExecutorTest, BoundsPendingWorkAndSerializesWithLimitOne) {
  Start(4);
  for (int limit : {1, 2}) {
    SCOPED_TRACE(limit);
    std::atomic<int> completed{0};
    TaskExecutor executor{scheduler, TaskSchedulerType::ASYNC};
    for (int i = 0; i < 20; ++i) {
      executor.ScheduleTask(
        [&, i] {
          if (limit == 1) {
            EXPECT_EQ(completed.load(), i);
          }
          ++completed;
        },
        "Limited", limit);
      EXPECT_GE(completed.load(), i + 1 - limit);
    }
    executor.WorkOnTasks();
    EXPECT_EQ(completed.load(), 20);
  }
}

TEST_F(AsyncTaskExecutorTest, CallerDrainsTasksWithoutWorkers) {
  Start(0);
  int completed = 0;
  TaskExecutor executor{scheduler, TaskSchedulerType::ASYNC};
  for (int i = 1; i <= 2; ++i) {
    executor.ScheduleTask([&] { ++completed; }, "Count");
    executor.WorkOnTasks();
    EXPECT_EQ(completed, i);
  }
  executor.Join();
  EXPECT_EQ(completed, 2);
}

TEST_F(AsyncTaskExecutorTest, PropagatesFailuresWithAndWithoutWorkers) {
  for (const auto threads : {0, 2}) {
    Start(threads);
    TaskExecutor executor{scheduler, TaskSchedulerType::ASYNC};
    executor.ScheduleTask(
      [] {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                        ERR_MSG("Injected async task failure"));
      },
      "Fail");
    try {
      executor.WorkOnTasks();
      FAIL() << "Expected async task failure";
    } catch (const irs::IoError& error) {
      EXPECT_TRUE(error.Message().contains("Injected async task failure"));
    }
    executor.Join();
  }
}

TEST_F(AsyncTaskExecutorTest, FailureRetiresQueuedWork) {
  Start(0);
  int completed = 0;
  TaskExecutor executor{scheduler, TaskSchedulerType::ASYNC};
  executor.ScheduleTask(
    [] {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("Injected async task failure"));
    },
    "Fail");
  executor.ScheduleTask([&] { ++completed; }, "Queued");
  executor.Join();
  ASSERT_TRUE(executor.HasError());
  EXPECT_THROW(executor.WorkOnTasks(), irs::IoError);
  EXPECT_EQ(completed, 0);
}

}  // namespace
}  // namespace duckdb
