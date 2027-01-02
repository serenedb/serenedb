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

#include <thread>
#include <vector>

#include "iresearch/utils/sort/pairwise_merge.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using Runs = irs::PairwiseMerge<std::vector<size_t>>;

void Join(std::vector<size_t>& run, const std::vector<size_t>& other) {
  run.insert(run.end(), other.begin(), other.end());
}

TEST(PairwiseMergeTest, RunsAreLeftWhileOthersAreMerged) {
  Runs runs;
  EXPECT_TRUE(runs.Take().empty());
  runs.Add({1}, Join);
  size_t merges = 0;
  runs.Add({2}, [&](std::vector<size_t>& run, const auto& other) {
    if (++merges == 1) {
      runs.Add({3}, Join);
    }
    Join(run, other);
  });
  EXPECT_EQ(2, merges);
  auto merged = runs.Take();
  absl::c_sort(merged);
  EXPECT_EQ((std::vector<size_t>{1, 2, 3}), merged);
  EXPECT_TRUE(runs.Take().empty());
}

TEST(PairwiseMergeTest, TheWaitingRunIsChangedAndLeftAgain) {
  Runs runs;
  runs.Update([](std::vector<size_t>& run) { run.push_back(1); }, Join);
  runs.Update(
    [&](std::vector<size_t>& run) {
      EXPECT_EQ(std::vector<size_t>{1}, run);
      runs.Update([](std::vector<size_t>& other) { other.push_back(3); }, Join);
      run.push_back(2);
    },
    Join);
  EXPECT_EQ((std::vector<size_t>{1, 2, 3}), runs.Take());
  EXPECT_TRUE(runs.Take().empty());
}

TEST(PairwiseMergeTest, NoRunOfManyThreadsGetsLost) {
  constexpr size_t kThreads = 8;
  constexpr size_t kRuns = 200;
  Runs runs;
  std::vector<std::thread> threads;
  for (size_t thread = 0; thread != kThreads; ++thread) {
    threads.emplace_back([&, thread] {
      for (size_t run = 0; run != kRuns; ++run) {
        const auto value = thread * kRuns + run;
        if (run % 2 == 0) {
          runs.Add({value}, Join);
        } else {
          runs.Update([&](std::vector<size_t>& own) { own.push_back(value); },
                      Join);
        }
      }
    });
  }
  absl::c_for_each(threads, [](std::thread& thread) { thread.join(); });
  auto merged = runs.Take();
  absl::c_sort(merged);
  ASSERT_EQ(kThreads * kRuns, merged.size());
  for (size_t i = 0; i != merged.size(); ++i) {
    ASSERT_EQ(i, merged[i]);
  }
}

}  // namespace
