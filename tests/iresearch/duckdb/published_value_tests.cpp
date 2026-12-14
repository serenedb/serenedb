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

#include <algorithm>
#include <atomic>
#include <iresearch/common/published_value.hpp>
#include <latch>
#include <string>
#include <thread>
#include <vector>

#include "tests_shared.hpp"

namespace {

struct Counted {
  static inline std::atomic<int64_t> live = 0;

  Counted(duckdb::idx_t bytes, std::atomic<bool>* freed)
    : bytes{bytes}, freed{freed} {
    ++live;
  }
  ~Counted() {
    --live;
    if (freed) {
      *freed = true;
    }
  }

  duckdb::idx_t bytes;
  std::atomic<bool>* freed;
};

duckdb::idx_t PublishedBytes(const Counted& value) { return value.bytes; }

constexpr auto kAlways = [](const auto*) { return true; };

std::string Key(char c) { return std::string(40, c); }

std::string Latest(const duckdb::PublishedValue<std::string>& value) {
  std::string latest = "none";
  value.Read([&](const std::string* current) {
    if (current) {
      latest = *current;
    }
  });
  return latest;
}

TEST(PublishedValueTest, ReadsTheLatestValue) {
  duckdb::PublishedValue<std::string> value;
  EXPECT_EQ(value.Version(), 0);
  EXPECT_EQ(Latest(value), "none");
  const auto first = [](const std::string* current) { return !current; };
  EXPECT_TRUE(value.Publish(first, [] { return Key('a'); }));
  EXPECT_EQ(value.Version(), 1);
  EXPECT_EQ(value.Read([](const std::string*) {}), 1);
  EXPECT_EQ(Latest(value), Key('a'));
  bool made = false;
  EXPECT_FALSE(value.Publish(first, [&] {
    made = true;
    return Key('b');
  }));
  EXPECT_FALSE(made);
  EXPECT_EQ(value.Version(), 1);
  value.Clear();
  EXPECT_EQ(value.Version(), 2);
  EXPECT_EQ(Latest(value), "none");
}

bool Below(char c, const std::string* current) {
  return !current || Key(c) < *current;
}

void PublishAgainst(char ours, char theirs) {
  duckdb::PublishedValue<std::string> value;
  int looks = 0;
  const bool published = value.Publish(
    [&](const std::string* current) {
      if (looks++ == 0) {
        std::thread{[&] {
          EXPECT_TRUE(value.Publish(
            [&](const std::string* now) { return Below(theirs, now); },
            [&] { return Key(theirs); }));
        }}.join();
      }
      return Below(ours, current);
    },
    [&] { return Key(ours); });
  EXPECT_EQ(looks, 2);
  EXPECT_EQ(published, ours < theirs);
  EXPECT_EQ(Latest(value), Key(std::min(ours, theirs)));
}

TEST(PublishedValueTest, APublishThatLosesTheRaceLooksAgain) {
  PublishAgainst('c', 'b');
  PublishAgainst('a', 'b');
}

TEST(PublishedValueTest, AValueBeingReadIsNotFreed) {
  std::atomic<bool> freed = false;
  {
    duckdb::PublishedValue<Counted> value;
    value.Publish(kAlways, [&] { return Counted{0, &freed}; });
    std::latch reading{1};
    std::latch published{1};
    std::thread reader{[&] {
      value.Read([&](const Counted*) {
        reading.count_down();
        published.wait();
        EXPECT_FALSE(freed);
      });
    }};
    reading.wait();
    for (int i = 0; i < 3; ++i) {
      value.Publish(kAlways, [] { return Counted{1 << 20, nullptr}; });
    }
    EXPECT_FALSE(freed);
    published.count_down();
    reader.join();
    value.Publish(kAlways, [] { return Counted{1 << 20, nullptr}; });
    EXPECT_TRUE(freed);
  }
  EXPECT_EQ(Counted::live, 0);
}

TEST(PublishedValueTest, RetiredValuesAreFreedByTheirSize) {
  {
    duckdb::PublishedValue<Counted> value;
    for (int i = 0; i < 100; ++i) {
      value.Publish(kAlways, [] { return Counted{1 << 20, nullptr}; });
      EXPECT_LE(Counted::live, 2);
    }
  }
  {
    duckdb::PublishedValue<Counted> value;
    for (int i = 0; i < 100000; ++i) {
      value.Publish(kAlways, [] { return Counted{0, nullptr}; });
    }
    EXPECT_LT(Counted::live, 10000);
  }
  EXPECT_EQ(Counted::live, 0);
}

TEST(PublishedValueTest, EveryThreadProtectsItsOwnPointer) {
  constexpr size_t kThreads = 200;
  std::vector<int> objects(kThreads);
  std::vector<std::atomic<int*>> sources(kThreads);
  std::latch protecting{kThreads};
  std::latch checked{1};
  std::vector<std::thread> threads;
  for (size_t i = 0; i < kThreads; ++i) {
    sources[i] = &objects[i];
    threads.emplace_back([&, i] {
      duckdb::HazardPointer hazard;
      EXPECT_EQ(hazard.Protect(sources[i]), &objects[i]);
      protecting.count_down();
      checked.wait();
    });
  }
  protecting.wait();
  const duckdb::HazardPointer::Held held;
  for (const auto& object : objects) {
    EXPECT_TRUE(held.Contains(&object));
  }
  checked.count_down();
  for (auto& thread : threads) {
    thread.join();
  }
  const duckdb::HazardPointer::Held after;
  for (const auto& object : objects) {
    EXPECT_FALSE(after.Contains(&object));
  }
}

TEST(PublishedValueTest, ReadersSeeWholeValuesWhileWritersPublish) {
  duckdb::PublishedValue<std::string> value;
  std::atomic<bool> done = false;
  std::vector<std::thread> readers;
  for (int r = 0; r < 4; ++r) {
    readers.emplace_back([&] {
      while (!done) {
        value.Read([](const std::string* current) {
          if (current) {
            EXPECT_EQ(*current, std::string(current->size(), current->front()));
          }
        });
      }
    });
  }
  std::vector<std::thread> writers;
  for (int w = 0; w < 4; ++w) {
    writers.emplace_back([&, w] {
      for (int i = 0; i < 20000; ++i) {
        value.Publish(kAlways, [&] {
          return std::string(32 + i % 64,
                             static_cast<char>('a' + (w + i) % 26));
        });
      }
    });
  }
  for (auto& writer : writers) {
    writer.join();
  }
  done = true;
  for (auto& reader : readers) {
    reader.join();
  }
}

}  // namespace
