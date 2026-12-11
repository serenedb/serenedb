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
#include <re2/re2.h>

#include <atomic>
#include <iresearch/utils/regex_pool.hpp>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace {

re2::RE2::Options Owned() {
  re2::RE2::Options options;
  options.set_thread_safe(false);
  return options;
}

std::shared_ptr<const irs::RegexPool> MakePool(std::string_view pattern) {
  return std::make_shared<const irs::RegexPool>(
    std::make_unique<const re2::RE2>(pattern, Owned()));
}

TEST(RegexPoolTest, EnginelessRegexIsShared) {
  const auto pool = MakePool("abc");
  ASSERT_NE(pool->Engineless(), nullptr);
  const irs::LeasedRegex a{*pool};
  const irs::LeasedRegex b{*pool};
  EXPECT_EQ(&*a, pool->Engineless());
  EXPECT_EQ(&*b, pool->Engineless());
}

TEST(RegexPoolTest, LeasesOwnCopiesAndReuseThem) {
  const auto pool = MakePool("(a|b)*c[0-9]+");
  ASSERT_EQ(pool->Engineless(), nullptr);
  const re2::RE2* first = nullptr;
  {
    const irs::LeasedRegex a{*pool};
    const irs::LeasedRegex b{*pool};
    EXPECT_NE(&*a, &*b);
    EXPECT_FALSE((*a).options().thread_safe());
    EXPECT_FALSE((*b).options().thread_safe());
    EXPECT_TRUE(re2::RE2::FullMatch("abac12", *a));
    EXPECT_FALSE(re2::RE2::FullMatch("abd12", *b));
    first = &*a;
  }
  const irs::LeasedRegex again{*pool};
  EXPECT_EQ(&*again, first);
}

TEST(RegexPoolTest, ThreadsMatchLikeASharedRegex) {
  constexpr std::string_view kPattern = "(ab|ba)+x?[0-9]{2}";
  const auto pool = MakePool(kPattern);
  const re2::RE2 reference{kPattern};
  const std::vector<std::string> texts{"abba12",  "ab1", "baab99", "abx12",
                                       "abbax12", "",    "ba00",   "abab"};
  std::atomic<size_t> mismatches = 0;
  std::vector<std::jthread> threads;
  for (int t = 0; t != 8; ++t) {
    threads.emplace_back([&] {
      for (int round = 0; round != 200; ++round) {
        const irs::LeasedRegex lease{*pool};
        for (const auto& text : texts) {
          if (re2::RE2::FullMatch(text, *lease) !=
              re2::RE2::FullMatch(text, reference)) {
            mismatches.fetch_add(1, std::memory_order_relaxed);
          }
        }
      }
    });
  }
  threads.clear();
  EXPECT_EQ(mismatches.load(), 0u);
}

}  // namespace
