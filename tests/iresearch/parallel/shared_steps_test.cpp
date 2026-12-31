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

#include <atomic>
#include <numeric>
#include <thread>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace {

TEST(shared_steps_test, a_step_sees_everything_the_step_before_wrote) {
  constexpr duckdb::idx_t kUnits = 1000;
  duckdb::SharedSteps steps{2};
  std::vector<duckdb::idx_t> written(kUnits);
  std::atomic<duckdb::idx_t> sum{0};
  std::vector<std::thread> threads;
  for (int i = 0; i != 8; ++i) {
    threads.emplace_back([&] {
      steps.Run(0, kUnits, [&](duckdb::idx_t unit) { written[unit] += unit; });
      steps.Run(1, kUnits,
                [&](duckdb::idx_t unit) { sum += written[kUnits - unit - 1]; });
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  std::vector<duckdb::idx_t> expected(kUnits);
  std::iota(expected.begin(), expected.end(), 0);
  EXPECT_EQ(written, expected);
  EXPECT_EQ(sum.load(), kUnits * (kUnits - 1) / 2);
}

TEST(shared_steps_test, a_thread_that_helps_does_not_wait_for_others) {
  duckdb::SharedSteps steps{1};
  absl::Notification started;
  absl::Notification may_finish;
  std::atomic_int units{0};
  std::thread other{[&] {
    steps.Run(0, 2, [&](duckdb::idx_t) {
      if (units.fetch_add(1) == 0) {
        started.Notify();
        may_finish.WaitForNotification();
      }
    });
  }};
  started.WaitForNotification();
  const auto help = [&] {
    return steps.Help(0, 2, [&](duckdb::idx_t) { ++units; });
  };
  EXPECT_FALSE(help());
  EXPECT_EQ(units.load(), 2);
  may_finish.Notify();
  other.join();
  EXPECT_TRUE(help());
  EXPECT_EQ(units.load(), 2);
}

TEST(shared_steps_test, a_failed_unit_fails_the_threads_that_finished_theirs) {
  duckdb::SharedSteps steps{1};
  absl::Notification finished;
  std::atomic_int failed{0};
  std::vector<std::thread> threads;
  for (int i = 0; i != 2; ++i) {
    threads.emplace_back([&] {
      try {
        steps.Run(0, 2, [&](duckdb::idx_t unit) {
          if (unit == 1) {
            finished.Notify();
            return;
          }
          finished.WaitForNotification();
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                          ERR_MSG("the first unit fails"));
        });
      } catch (const std::exception& e) {
        EXPECT_STREQ(e.what(), "the first unit fails");
        ++failed;
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(failed.load(), 2);
}

}  // namespace
