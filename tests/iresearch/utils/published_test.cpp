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
#include <iresearch/utils/published.hpp>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "tests_shared.hpp"

namespace {

using Texts = irs::Published<std::string>;

TEST(PublishedTest, AReaderSeesEachNewValueOnce) {
  Texts texts;
  Texts::Reader reader;
  EXPECT_FALSE(reader.Refresh(texts));
  EXPECT_FALSE(reader);
  texts.Add("first");
  EXPECT_FALSE(reader.IsNewest(texts));
  EXPECT_TRUE(reader.Refresh(texts));
  EXPECT_EQ("first", *reader);
  EXPECT_FALSE(reader.Refresh(texts));
  EXPECT_TRUE(reader.IsNewest(texts));
  texts.Add("second");
  texts.Add("third");
  EXPECT_EQ("first", *reader);
  EXPECT_TRUE(reader.Refresh(texts));
  EXPECT_EQ("third", *reader);
  EXPECT_EQ(texts.Newest(), &*reader);
}

TEST(PublishedTest, AReaderNoticesAReset) {
  Texts texts;
  Texts::Reader reader;
  for (int round = 0; round != 3; ++round) {
    texts.Add("value");
    EXPECT_TRUE(reader.Refresh(texts));
    EXPECT_TRUE(reader);
    texts.Reset();
    EXPECT_EQ(nullptr, texts.Newest());
    if (round != 1) {
      EXPECT_TRUE(reader.Refresh(texts));
      EXPECT_FALSE(reader);
    }
  }
}

TEST(PublishedTest, ValuesStayWhileThreadsReadThem) {
  constexpr size_t kThreads = 4;
  constexpr size_t kValues = 20000;
  const auto text_of = [](size_t i) { return std::string(i % 100 + 1, 'a'); };
  Texts texts;
  std::atomic<bool> done{false};
  std::vector<std::thread> threads;
  for (size_t i = 0; i < kThreads; ++i) {
    threads.emplace_back([&] {
      Texts::Reader reader;
      while (!done.load()) {
        if (reader.Refresh(texts)) {
          ASSERT_EQ(reader->size(),
                    std::string_view{*reader}.find_last_of('a') + 1);
        }
      }
    });
  }
  std::vector<const std::string*> published;
  for (size_t i = 0; i < kValues; ++i) {
    texts.Add(text_of(i));
    published.push_back(texts.Newest());
  }
  done.store(true);
  for (auto& thread : threads) {
    thread.join();
  }
  for (size_t i = 0; i < kValues; ++i) {
    ASSERT_EQ(text_of(i), *published[i]);
  }
}

}  // namespace
