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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <barrier>
#include <cstddef>
#include <memory>
#include <string_view>
#include <thread>
#include <vector>

#include "iresearch/search/terms/pattern_cache.hpp"

namespace {

irs::bytes_view B(std::string_view s) {
  return irs::ViewCast<irs::byte_type>(s);
}

class PatternCacheTest : public ::testing::Test {
 protected:
  static constexpr size_t kCapacity = size_t{64} << 20;

  void SetUp() final {
    _capacity = Cache().Capacity();
    Cache().Clear();
    Cache().SetCapacity(kCapacity);
  }

  void TearDown() final {
    Cache().Clear();
    Cache().SetCapacity(_capacity);
  }

  static irs::PatternCache& Cache() { return irs::PatternCache::Instance(); }

 private:
  size_t _capacity{};
};

TEST_F(PatternCacheTest, compiles_once) {
  const auto first = Cache().Get(B("a.*b"), irs::PatternKind::RegexpPerl);
  ASSERT_NE(nullptr, first);
  EXPECT_TRUE(first->ok());
  EXPECT_EQ(first, Cache().Get(B("a.*b"), irs::PatternKind::RegexpPerl));
  EXPECT_EQ(1, Cache().Size());
  EXPECT_LT(0, Cache().Bytes());
}

TEST_F(PatternCacheTest, kind_is_part_of_the_key) {
  const auto regexp = Cache().Get(B("a.c"), irs::PatternKind::RegexpPerl);
  const auto posix = Cache().Get(B("a.c"), irs::PatternKind::RegexpPosixEre);
  const auto wildcard = Cache().Get(B("a.c"), irs::PatternKind::Wildcard);
  EXPECT_NE(regexp, posix);
  EXPECT_NE(regexp, wildcard);
  EXPECT_EQ(3, Cache().Size());
  EXPECT_TRUE(regexp->Matches(B("abc")));
  EXPECT_FALSE(wildcard->Matches(B("abc")));
  EXPECT_TRUE(wildcard->Matches(B("a.c")));
}

TEST_F(PatternCacheTest, zero_capacity_keeps_only_what_is_used) {
  Cache().SetCapacity(0);
  auto first = Cache().Get(B("a.*b"), irs::PatternKind::RegexpPerl);
  ASSERT_NE(nullptr, first);
  EXPECT_EQ(first, Cache().Get(B("a.*b"), irs::PatternKind::RegexpPerl));
  EXPECT_NE(first, Cache().Get(B("a.*b"), irs::PatternKind::RegexpPosixEre));
  EXPECT_EQ(0, Cache().Size());
  EXPECT_EQ(0, Cache().Bytes());
  const std::weak_ptr released = first;
  first.reset();
  EXPECT_TRUE(released.expired());
  const auto second = Cache().Get(B("a.*b"), irs::PatternKind::RegexpPerl);
  ASSERT_NE(nullptr, second);
  EXPECT_TRUE(second->Matches(B("axb")));
  EXPECT_FALSE(second->Matches(B("ax")));
}

TEST_F(PatternCacheTest, used_patterns_are_found_among_many_released_ones) {
  Cache().SetCapacity(0);
  std::vector<std::shared_ptr<const irs::RegexpAcceptor>> used;
  for (size_t i = 0; i != 1000; ++i) {
    auto acceptor =
      Cache().Get(B(absl::StrCat("a.*", i)), irs::PatternKind::RegexpPerl);
    ASSERT_NE(nullptr, acceptor);
    if (i % 10 == 0) {
      used.push_back(std::move(acceptor));
    }
  }
  for (size_t i = 0; i != used.size(); ++i) {
    EXPECT_EQ(used[i], Cache().Get(B(absl::StrCat("a.*", 10 * i)),
                                   irs::PatternKind::RegexpPerl));
  }
}

TEST_F(PatternCacheTest, threads_that_compile_a_pattern_at_once_share_it) {
  for (const size_t capacity : {size_t{0}, size_t{1} << 20}) {
    SCOPED_TRACE(testing::Message("capacity ") << capacity);
    Cache().Clear();
    Cache().SetCapacity(capacity);
    std::vector<std::shared_ptr<const irs::RegexpAcceptor>> found(8);
    std::barrier start{static_cast<std::ptrdiff_t>(found.size())};
    std::vector<std::jthread> threads;
    for (auto& acceptor : found) {
      threads.emplace_back([&] {
        start.arrive_and_wait();
        acceptor =
          Cache().Get(B("(ab?|cd?){1000}"), irs::PatternKind::RegexpPerl);
      });
    }
    threads.clear();
    ASSERT_NE(nullptr, found.front());
    for (const auto& acceptor : found) {
      EXPECT_EQ(found.front(), acceptor);
    }
  }
}

TEST_F(PatternCacheTest, a_used_pattern_is_found_after_it_was_evicted) {
  const auto used = Cache().Get(B("a.*"), irs::PatternKind::RegexpPerl);
  EXPECT_EQ(1, Cache().Size());
  Cache().SetCapacity(0);
  EXPECT_EQ(0, Cache().Size());
  EXPECT_EQ(0, Cache().Bytes());
  EXPECT_EQ(used, Cache().Get(B("a.*"), irs::PatternKind::RegexpPerl));
}

TEST_F(PatternCacheTest, evicts_least_recently_used) {
  const std::weak_ptr a = Cache().Get(B("a.*"), irs::PatternKind::RegexpPerl);
  const std::weak_ptr b = Cache().Get(B("b.*"), irs::PatternKind::RegexpPerl);
  EXPECT_FALSE(b.expired());
  EXPECT_EQ(a.lock(), Cache().Get(B("a.*"), irs::PatternKind::RegexpPerl));
  Cache().SetCapacity(Cache().Bytes() - 1);
  EXPECT_EQ(1, Cache().Size());
  EXPECT_FALSE(a.expired());
  EXPECT_TRUE(b.expired());
}

TEST_F(PatternCacheTest, evicted_entry_stays_alive_for_its_users) {
  const auto held = Cache().Get(B("x[0-9]+"), irs::PatternKind::RegexpPerl);
  Cache().SetCapacity(0);
  EXPECT_EQ(0, Cache().Size());
  ASSERT_NE(nullptr, held);
  EXPECT_TRUE(held->Matches(B("x42")));
  EXPECT_FALSE(held->Matches(B("x")));
}

}  // namespace
