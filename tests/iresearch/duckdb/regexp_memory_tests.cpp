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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <re2/re2.h>

#include <atomic>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/query_result.hpp>
#include <string>
#include <string_view>

#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

std::atomic_size_t gFallbacks = 0;

void CountFallback(const re2::hooks::DFASearchFailure&) {
  gFallbacks.fetch_add(1, std::memory_order_relaxed);
}

std::string Names() {
  std::string pattern = "(";
  for (int i = 0; i < 4000; i += 2) {
    absl::StrAppend(&pattern, i == 0 ? "" : "|", R"(^(?:the\s+)?company )", i,
                    R"(\b)");
  }
  return pattern + ")";
}

}  // namespace

TEST(RegexpMemory, AListOfNamesKeepsTheFastEngine) {
  duckdb::Connection connection;
  const auto names = Names();
  auto* previous = re2::hooks::GetDFASearchFailureHook();
  re2::hooks::SetDFASearchFailureHook(CountFallback);
  const absl::Cleanup restore = [&] {
    re2::hooks::SetDFASearchFailureHook(previous);
  };
  const auto expect = [&](std::string_view value, std::string_view expected) {
    for (const bool constant : {true, false}) {
      SCOPED_TRACE(absl::StrCat(value, constant ? "" : " per row"));
      gFallbacks = 0;
      const auto result = connection.Query(absl::StrCat(
        "SELECT ", value, " FROM (SELECT 'the company ' || i AS s, ",
        constant ? "" : "CASE i % 2999 WHEN 5 THEN 'x' ELSE ", "'", names, "'",
        constant ? "" : " END", " AS p FROM range(3000) r(i))"));
      ASSERT_FALSE(result->HasError()) << result->GetError();
      EXPECT_EQ(expected, result->Collection().GetValue(0, 0).ToString());
      EXPECT_EQ(0, gFallbacks);
    }
  };
  expect("count(*) FILTER (regexp_matches(s, p))", "1500");
  expect("count(*) FILTER (regexp_full_match(s, p))", "1500");
  expect("count(*) FILTER (regexp_extract(s, p) <> '')", "1500");
  expect("count(*) FILTER (regexp_replace(s, p, '') = '')", "1500");
  expect("sum(len(regexp_extract_all(s, p)))", "1500");
  expect("count(*) FILTER (len(string_split_regex(s, p)) = 2)", "1500");
}
