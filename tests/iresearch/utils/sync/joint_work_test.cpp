////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2027 SereneDB GmbH, Berlin, Germany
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

#include <atomic>
#include <cstdint>
#include <stdexcept>
#include <thread>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/utils/sync/joint_work.hpp"

namespace {

constexpr uint32_t kThreads = 8;

template<typename Work>
void RunThreads(Work&& work) {
  std::atomic_bool go{false};
  std::vector<std::thread> threads;
  for (uint32_t i = 0; i != kThreads; ++i) {
    threads.emplace_back([&, i] {
      go.wait(false);
      work(i);
    });
  }
  go = true;
  go.notify_all();
  for (auto& thread : threads) {
    thread.join();
  }
}

TEST(JointWorkTest, every_part_is_done_once_before_anyone_goes_on) {
  constexpr uint32_t kParts = 10'000;
  irs::JointWork work;
  std::vector<std::atomic_uint32_t> done(kParts);
  RunThreads([&](uint32_t) {
    work.Join(kParts, kThreads, [&](auto&& next) {
      for (auto part = next(1); part < kParts; part = next(1)) {
        ++done[part];
      }
    });
    EXPECT_TRUE(
      absl::c_all_of(done, [](const auto& count) { return count == 1; }));
  });
  EXPECT_FALSE(work.Failed());
}

TEST(JointWorkTest, parts_count_once_their_thread_has_finished_up) {
  constexpr uint32_t kParts = 1'000;
  irs::JointWork work;
  std::atomic_uint32_t flushed{0};
  RunThreads([&](uint32_t) {
    work.Join(kParts, kThreads, [&](auto&& next) {
      uint32_t own = 0;
      while (next(1) < kParts) {
        ++own;
      }
      flushed += own;
    });
    EXPECT_EQ(kParts, flushed);
  });
}

TEST(JointWorkTest, no_more_threads_join_than_wanted) {
  constexpr uint32_t kParts = 10'000;
  constexpr uint32_t kWanted = 3;
  irs::JointWork work;
  std::atomic_uint32_t joined{0};
  std::atomic_uint32_t done{0};
  RunThreads([&](uint32_t) {
    work.Join(kParts, kWanted, [&](auto&& next) {
      ++joined;
      while (next(1) < kParts) {
        ++done;
      }
    });
    EXPECT_EQ(kParts, done);
  });
  EXPECT_LE(joined, kWanted);
}

TEST(JointWorkTest, who_comes_late_finds_nothing_to_do) {
  irs::JointWork work;
  work.Join(1, kThreads, [](auto&& next) { EXPECT_EQ(0, next(1)); });
  EXPECT_FALSE(work.Failed());
  work.Join(1, kThreads, [](auto&&) { FAIL(); });
}

TEST(JointWorkTest, nothing_to_do_is_done_at_once) {
  irs::JointWork work;
  work.Join(0, kThreads, [](auto&&) { FAIL(); });
  EXPECT_FALSE(work.Failed());
}

TEST(JointWorkTest, a_failure_reaches_its_thread_and_frees_the_others) {
  constexpr uint32_t kParts = 1'000;
  irs::JointWork work;
  std::atomic_uint32_t failures{0};
  RunThreads([&](uint32_t) {
    try {
      work.Join(kParts, kThreads, [&](auto&& next) {
        for (auto part = next(1); part < kParts; part = next(1)) {
          if (part == 10) {
            throw std::runtime_error{"part 10"};
          }
        }
      });
    } catch (const std::runtime_error&) {
      ++failures;
    }
    EXPECT_TRUE(work.Failed());
  });
  EXPECT_EQ(1, failures);
}

TEST(JointWorkTest, nobody_waits_for_parts_that_all_who_joined_have_left) {
  constexpr uint32_t kParts = 1'000;
  for (const uint32_t wanted : {1U, 2U, kThreads}) {
    irs::JointWork work;
    std::atomic_uint32_t failures{0};
    RunThreads([&](uint32_t) {
      try {
        work.Join(kParts, wanted, [&](auto&& next) {
          next(1);
          throw std::runtime_error{"every thread"};
        });
      } catch (const std::runtime_error&) {
        ++failures;
      }
      EXPECT_TRUE(work.Failed());
    });
    EXPECT_GE(failures, 1);
    EXPECT_LE(failures, wanted);
  }
}

}  // namespace
