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

#include "iresearch/utils/sort/text_runs.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <numeric>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace irs;

void Check(const std::vector<std::string>& texts, size_t runs) {
  std::vector<duckdb::string_t> values;
  for (const auto& text : texts) {
    values.emplace_back(text.data(), static_cast<uint32_t>(text.size()));
  }
  TextRuns sorted;
  for (size_t run = 0; run != runs; ++run) {
    const size_t first = run * values.size() / runs;
    const size_t end = (run + 1) * values.size() / runs;
    sorted.Add(std::span{values}.subspan(first, end - first),
               static_cast<uint32_t>(first));
  }
  ASSERT_EQ(texts.size(), sorted.Texts());
  for (size_t i = 0; i != texts.size(); ++i) {
    ASSERT_EQ(texts[i], values[i].AsView());
  }
  TextRuns::Merged merged;
  sorted.Merge(merged);
  std::vector<uint32_t> order(texts.size());
  std::iota(order.begin(), order.end(), 0U);
  std::sort(order.begin(), order.end(),
            [&](uint32_t a, uint32_t b) { return texts[a] < texts[b]; });
  ASSERT_EQ(order, merged.ids);
  for (size_t i = 0; i != order.size(); ++i) {
    const std::string_view text = texts[order[i]];
    ASSERT_EQ(text, merged.texts[i]);
    size_t shared = 0;
    if (i != 0) {
      const std::string_view before = texts[order[i - 1]];
      while (shared != std::min(before.size(), text.size()) &&
             before[shared] == text[shared]) {
        ++shared;
      }
    }
    ASSERT_EQ(shared, merged.shared[i]) << "text " << i;
  }
}

std::vector<std::string> Distinct(std::vector<std::string> texts,
                                  std::mt19937& gen) {
  std::sort(texts.begin(), texts.end());
  texts.erase(std::unique(texts.begin(), texts.end()), texts.end());
  std::shuffle(texts.begin(), texts.end(), gen);
  return texts;
}

TEST(TextRunsTest, AnyNumberOfRunsMergesInOrder) {
  std::mt19937 gen{29};
  std::vector<std::string> texts;
  for (int i = 0; i != 5000; ++i) {
    texts.push_back(absl::StrCat("http://host-", gen() % 9, "/path/",
                                 gen() % 50, "/", gen() % 100000));
  }
  texts = Distinct(std::move(texts), gen);
  for (const size_t runs : {1, 2, 3, 4, 7, 16, 33}) {
    SCOPED_TRACE(testing::Message() << runs << " runs");
    ASSERT_NO_FATAL_FAILURE(Check(texts, runs));
  }
}

TEST(TextRunsTest, BeginningsOfOtherTextsAndBytesOfEveryValue) {
  std::mt19937 gen{30};
  std::vector<std::string> texts{""};
  for (int i = 0; i != 3000; ++i) {
    std::string text(gen() % 20, 0);
    for (auto& byte : text) {
      byte = static_cast<char>(gen() % 3 == 0 ? gen() : gen() % 2);
    }
    texts.push_back(text);
    texts.push_back(text.substr(0, gen() % (text.size() + 1)));
  }
  texts = Distinct(std::move(texts), gen);
  for (const size_t runs : {1, 2, 5, 12}) {
    SCOPED_TRACE(testing::Message() << runs << " runs");
    ASSERT_NO_FATAL_FAILURE(Check(texts, runs));
  }
}

TEST(TextRunsTest, ClearedRunsStartOver) {
  TextRuns runs;
  std::vector<duckdb::string_t> first{"b", "a"};
  runs.Add(first, 0);
  runs.Clear();
  std::vector<duckdb::string_t> second{"d", "c"};
  runs.Add(second, 0);
  TextRuns::Merged merged;
  runs.Merge(merged);
  ASSERT_EQ((std::vector<uint32_t>{1, 0}), merged.ids);
  ASSERT_EQ("c", merged.texts[0]);
  ASSERT_EQ("d", merged.texts[1]);
}

}  // namespace
