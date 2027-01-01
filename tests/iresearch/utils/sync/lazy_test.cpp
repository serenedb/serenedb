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
#include <memory>
#include <optional>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/utils/meta/derived.hpp"
#include "iresearch/utils/sync/lazy.hpp"

namespace {

class Pinned {
 public:
  Pinned(int value, std::atomic_int& destroyed) noexcept
    : _value{value}, _destroyed{&destroyed} {}
  Pinned(const Pinned&) = delete;
  Pinned& operator=(const Pinned&) = delete;
  ~Pinned() { ++*_destroyed; }

  int Value() const noexcept { return _value; }

 private:
  int _value;
  std::atomic_int* _destroyed;
};

static_assert(!std::is_move_constructible_v<Pinned>);

TEST(LazyTest, ConcurrentGetsBuildTheValueOnceInPlace) {
  std::atomic_int destroyed{0};
  std::atomic_int built{0};
  std::atomic_bool go{false};
  {
    const irs::Lazy<Pinned> lazy;
    EXPECT_FALSE(lazy.Done());
    EXPECT_EQ(nullptr, lazy.TryGet());
    std::vector<const Pinned*> seen(8);
    std::vector<std::thread> callers;
    for (size_t i = 0; i != seen.size(); ++i) {
      callers.emplace_back([&, i] {
        go.wait(false);
        seen[i] = &lazy.Get([&] {
          ++built;
          return Pinned{42, destroyed};
        });
      });
    }
    go = true;
    go.notify_all();
    for (auto& caller : callers) {
      caller.join();
    }
    EXPECT_EQ(1, built.load());
    EXPECT_TRUE(lazy.Done());
    for (const auto* value : seen) {
      EXPECT_EQ(lazy.TryGet(), value);
    }
    EXPECT_EQ(42, lazy.TryGet()->Value());
    EXPECT_EQ(0, destroyed.load());
  }
  EXPECT_EQ(1, destroyed.load());
}

TEST(LazyTest, AFailedBuildLeavesNothingAndTheNextGetBuilds) {
  std::atomic_int destroyed{0};
  {
    const irs::Lazy<Pinned> lazy;
    EXPECT_THROW(lazy.Get([&]() -> Pinned { throw std::runtime_error{"no"}; }),
                 std::runtime_error);
    EXPECT_FALSE(lazy.Done());
    EXPECT_EQ(nullptr, lazy.TryGet());
    EXPECT_EQ(7, lazy.Get([&] { return Pinned{7, destroyed}; }).Value());
  }
  EXPECT_EQ(1, destroyed.load());
}

TEST(LazyTest, AValueNeverBuiltIsNeverDestroyed) {
  std::atomic_int destroyed{0};
  {
    const irs::Lazy<Pinned> lazy;
  }
  EXPECT_EQ(0, destroyed.load());
}

TEST(LazyTest, AValueCanBeBuiltFromAnotherType) {
  const irs::Lazy<std::optional<int>> lazy;
  EXPECT_EQ(5, *lazy.Get([] { return 5; }));
  EXPECT_EQ(5, **lazy.TryGet());
}

TEST(LazyTest, ANullPointerCountsAsBuilt) {
  const irs::Lazy<std::unique_ptr<const int>> lazy;
  int built = 0;
  for (int i = 0; i != 2; ++i) {
    EXPECT_FALSE(lazy.Get([&] {
      ++built;
      return std::unique_ptr<const int>{};
    }));
  }
  EXPECT_EQ(1, built);
  EXPECT_TRUE(lazy.Done());
  EXPECT_EQ(nullptr, lazy.TryGet());
}

TEST(LazyTest, ASharedPointerIsHandedOutAsItsObject) {
  const irs::Lazy<std::shared_ptr<const int>> lazy;
  EXPECT_EQ(nullptr, lazy.TryGet());
  const auto& held = lazy.Get([] { return std::make_shared<const int>(3); });
  EXPECT_EQ(held.get(), lazy.TryGet());
  EXPECT_EQ(1, held.use_count());
  EXPECT_EQ(3, *lazy.TryGet());
}

TEST(LazyTest, AUniquePointerIsHandedOutAsItsObject) {
  const irs::Lazy<std::unique_ptr<const int>> lazy;
  EXPECT_EQ(nullptr, lazy.TryGet());
  const auto& held = lazy.Get([] { return std::make_unique<const int>(4); });
  EXPECT_EQ(held.get(), lazy.TryGet());
  EXPECT_EQ(4, *lazy.TryGet());
}

TEST(LazyTest, ADerivedValueIsLeftOutOfCopiesAndComparisons) {
  int made = 0;
  const auto make = [&] { return ++made; };
  const irs::Derived<int> derived;
  EXPECT_EQ(1, derived.Get(make));
  EXPECT_EQ(1, derived.Get(make));
  const auto copy = derived;
  EXPECT_EQ(derived, copy);
  EXPECT_EQ(2, copy.Get(make));
  EXPECT_EQ(1, derived.Get(make));
}

}  // namespace
