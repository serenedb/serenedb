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
#include <functional>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "iresearch/utils/sync/published.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using Texts = irs::Published<std::string>;

TEST(PublishedTest, AReaderSeesEachNewValueOnce) {
  Texts texts;
  Texts::Reader reader;
  EXPECT_FALSE(reader.Refresh(texts));
  EXPECT_FALSE(reader);
  texts.Set("first");
  EXPECT_FALSE(reader.IsNewest(texts));
  EXPECT_TRUE(reader.Refresh(texts));
  EXPECT_EQ("first", *reader);
  EXPECT_FALSE(reader.Refresh(texts));
  EXPECT_TRUE(reader.IsNewest(texts));
  texts.Set("second");
  texts.Set("third");
  EXPECT_EQ("first", *reader);
  EXPECT_TRUE(reader.Refresh(texts));
  EXPECT_EQ("third", *reader);
  EXPECT_EQ(*reader, texts.Newest());
}

TEST(PublishedTest, AReaderNoticesAReset) {
  Texts texts;
  Texts::Reader reader;
  for (int round = 0; round != 3; ++round) {
    texts.Set("value");
    EXPECT_TRUE(texts.HasValue());
    EXPECT_TRUE(reader.Refresh(texts));
    EXPECT_TRUE(reader);
    texts.Reset();
    EXPECT_FALSE(texts.HasValue());
    EXPECT_EQ(std::nullopt, texts.Newest());
    if (round != 1) {
      EXPECT_TRUE(reader.Refresh(texts));
      EXPECT_FALSE(reader);
    }
  }
}

TEST(PublishedTest, OnlyAValueThatReplacesTheLastIsSet) {
  constexpr int kThreads = 4;
  constexpr int kValues = 5000;
  irs::Published<int> least;
  std::vector<std::thread> threads;
  for (int thread = 0; thread != kThreads; ++thread) {
    threads.emplace_back([&, thread] {
      irs::Published<int>::Reader reader;
      for (int i = kValues; i != 0; --i) {
        const int value = i * kThreads + thread;
        least.SetIf(value, std::less<>{});
        reader.Refresh(least);
        ASSERT_LE(*reader, value);
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(kThreads, least.Newest());
  const auto version = least.Version();
  least.SetIf(kThreads, std::less<>{});
  least.SetIf(kThreads + 1, std::less<>{});
  EXPECT_EQ(version, least.Version());
  least.Reset();
  least.SetIf(kThreads + 1, std::less<>{});
  EXPECT_EQ(kThreads + 1, least.Newest());
}

TEST(PublishedTest, ThreadsReadWholeValues) {
  constexpr size_t kThreads = 4;
  constexpr size_t kValues = 20000;
  const auto text_of = [](size_t i) {
    return std::string(i % 100 + 1, static_cast<char>('a' + i % 26));
  };
  Texts texts;
  std::atomic<bool> done{false};
  std::vector<std::thread> threads;
  for (size_t i = 0; i < kThreads; ++i) {
    threads.emplace_back([&] {
      Texts::Reader reader;
      while (!done.load()) {
        if (reader.Refresh(texts)) {
          ASSERT_EQ(std::string(reader->size(), reader->front()), *reader);
        }
      }
    });
  }
  for (size_t i = 0; i < kValues; ++i) {
    texts.Set(text_of(i));
  }
  done.store(true);
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(text_of(kValues - 1), texts.Newest());
}

}  // namespace
