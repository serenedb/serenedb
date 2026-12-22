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

#include <absl/strings/match.h>
#include <gtest/gtest.h>

#include <span>
#include <string>
#include <string_view>

#include "examples/iresearch/examples.h"

namespace {

void ExpectOutput(int (*example)(), std::span<const std::string_view> parts) {
  testing::internal::CaptureStdout();
  const int code = example();
  const std::string output = testing::internal::GetCapturedStdout();
  EXPECT_EQ(0, code);
  for (const auto part : parts) {
    EXPECT_TRUE(absl::StrContains(output, part)) << part << "\n in\n" << output;
  }
}

TEST(ExamplesTest, basic) {
  constexpr std::string_view kParts[] = {
    "Query 'search' (default field=body): 2 matches",
    "Top 3 results for 'search' (total matches: 2)",
    "Query '+index +search': 0 matches",
    "Query 'database retrieval': 2 matches",
    "Query '\"search engine\"': 1 matches",
    "Query 'rank*': 2 matches",
    "Query '+documents -database': 2 matches",
    "title: \"BM25 Scoring Function\"",
    "Total documents: 5\n  Live documents:  4",
    "Total documents: 4\n  Live documents:  4",
  };
  ExpectOutput(BasicMain, kParts);
}

TEST(ExamplesTest, geo) {
  constexpr std::string_view kParts[] = {
    "Indexed 28 points",
    "max=300m: 2 hit(s) -- {Q, R}",
    "1km <= d <= 5km: 2 hit(s) -- {S, T}",
    "16 hit(s) -- {A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P}",
  };
  ExpectOutput(GeoMain, kParts);
}

TEST(ExamplesTest, text_filters) {
  constexpr std::string_view kParts[] = {
    "expect d0 only: 1 hit(s) -- {d0}",
    "expect d0, d2: 2 hit(s) -- {d0, d2}",
    "expect d0, d1, d2 (>= 1 of 2): 3 hit(s) -- {d0, d1, d2}",
    "expect d0, d2 (matches 'fox'): 2 hit(s) -- {d0, d2}",
    "expect d0, d2, d5 (fox, fox, fix): 3 hit(s) -- {d0, d2, d5}",
    "expect d0, d2, d4, d5 (fox, fox, foxy, fix): 4 hit(s)",
  };
  ExpectOutput(TextFiltersMain, kParts);
}

}  // namespace
