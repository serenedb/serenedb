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

#include <atomic>
#include <memory>
#include <thread>
#include <type_traits>
#include <vector>

#include "iresearch/utils/ref_ptr.hpp"

namespace {

struct Base : irs::RefCounted {
  explicit Base(std::atomic<int>& alive) : alive{alive} { ++alive; }
  virtual ~Base() { --alive; }

  irs::RefPtr<Base> Self() { return irs::RefPtr<Base>{this}; }

  std::atomic<int>& alive;
};

struct Derived final : Base {
  Derived(std::atomic<int>& alive, irs::RefPtr<Base> next)
    : Base{alive}, next{std::move(next)} {}

  irs::RefPtr<Base> next;
};

struct Unrelated : irs::RefCounted {};

static_assert(sizeof(irs::RefPtr<Base>) == sizeof(void*));
static_assert(sizeof(irs::RefCounted) == sizeof(uint32_t));
static_assert(std::is_convertible_v<irs::RefPtr<Derived>, irs::RefPtr<Base>>);
static_assert(!std::is_convertible_v<irs::RefPtr<Base>, irs::RefPtr<Derived>>);
static_assert(
  !std::is_convertible_v<irs::RefPtr<Unrelated>, irs::RefPtr<Base>>);
static_assert(!std::is_convertible_v<Base*, irs::RefPtr<Base>>);

TEST(RefPtrTest, TheLastOwnerDeletesTheObject) {
  std::atomic<int> alive{0};
  auto first = irs::MakeRef<Base>(alive);
  EXPECT_EQ(1, alive);
  EXPECT_TRUE(first->Unique());
  {
    const auto second = first;
    EXPECT_EQ(second.get(), first.get());
    EXPECT_FALSE(first->Unique());
  }
  EXPECT_TRUE(first->Unique());
  auto moved = std::move(first);
  EXPECT_FALSE(first);
  EXPECT_TRUE(moved->Unique());
  moved.reset();
  EXPECT_EQ(0, alive);
  EXPECT_EQ(moved, nullptr);
}

TEST(RefPtrTest, AnObjectHandsOutOwnersOfItself) {
  std::atomic<int> alive{0};
  auto object = irs::MakeRef<Base>(alive);
  auto self = object->Self();
  object.reset();
  EXPECT_EQ(1, alive);
  EXPECT_TRUE(self->Unique());
}

TEST(RefPtrTest, AssigningTheSameObjectKeepsItsCount) {
  std::atomic<int> alive{0};
  auto object = irs::MakeRef<Base>(alive);
  const auto& same = object;
  object = same;
  EXPECT_TRUE(object->Unique());
  object = object->Self();
  EXPECT_TRUE(object->Unique());
  EXPECT_EQ(1, alive);
}

TEST(RefPtrTest, AssigningAMemberOfTheObjectBeingReleased) {
  std::atomic<int> alive{0};
  irs::RefPtr<Base> list = irs::MakeRef<Derived>(
    alive, irs::MakeRef<Derived>(alive, irs::RefPtr<Base>{}));
  EXPECT_EQ(2, alive);
  list = static_cast<Derived&>(*list).next;
  EXPECT_EQ(1, alive);
  EXPECT_TRUE(list->Unique());
}

TEST(RefPtrTest, OwnersOnManyThreadsDeleteOnce) {
  constexpr int kThreads = 8;
  constexpr int kRounds = 20000;
  std::atomic<int> alive{0};
  auto object = irs::MakeRef<Base>(alive);
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (int i = 0; i != kThreads; ++i) {
    threads.emplace_back([mine = object] {
      for (int round = 0; round != kRounds; ++round) {
        auto copy = mine;
        auto self = copy->Self();
        copy = std::move(self);
      }
    });
  }
  object.reset();
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(0, alive);
}

}  // namespace
