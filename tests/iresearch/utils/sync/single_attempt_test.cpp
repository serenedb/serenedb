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

#include <atomic>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/utils/sync/single_attempt.hpp"

namespace {

void OnThreads(size_t threads, const auto& work) {
  std::vector<std::jthread> workers;
  for (size_t i = 0; i != threads; ++i) {
    workers.emplace_back(work);
  }
}

TEST(SingleAttemptTest, EveryCallerSeesTheWorkOfTheFirst) {
  irs::SingleAttempt attempt;
  std::atomic_int runs{0};
  std::atomic_int seen{0};
  int value = 0;
  OnThreads(8, [&] {
    attempt.Call([&] {
      ++runs;
      value = 42;
    });
    seen += value == 42;
  });
  EXPECT_EQ(runs.load(), 1);
  EXPECT_EQ(seen.load(), 8);
}

TEST(SingleAttemptTest, AFailureIsNotTriedAgain) {
  irs::SingleAttempt attempt;
  std::atomic_int runs{0};
  std::atomic_int failed{0};
  const auto call = [&] {
    try {
      attempt.Call([&] {
        ++runs;
        throw std::runtime_error("the only attempt fails");
      });
    } catch (const std::runtime_error& error) {
      failed += std::string{error.what()} == "the only attempt fails";
    }
  };
  OnThreads(8, call);
  EXPECT_EQ(runs.load(), 1);
  EXPECT_EQ(failed.load(), 8);
  call();
  EXPECT_EQ(runs.load(), 1);
  EXPECT_EQ(failed.load(), 9);
}

}  // namespace
