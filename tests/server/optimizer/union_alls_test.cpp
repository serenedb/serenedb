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

#include <cstdint>
#include <iresearch/main/connection.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <string>
#include <string_view>

namespace {

TEST(UnionAllTest, GrowingUnionChains) {
  duckdb::Connection connection{irs::Runtime::Get().Db()};
  constexpr std::string_view kTerm = " union all select 1 as num";
  std::string query{"select 1 as num"};
  query.reserve(query.size() + 550 * kTerm.size());
  int32_t count = 1;
  int32_t target = 0;
  while (target < 500) {
    target = static_cast<int32_t>(target * 1.1 + 1);
    while (count < target) {
      query += kTerm;
      ++count;
    }
    const auto result = connection.Query(query);
    ASSERT_FALSE(result->HasError())
      << "terms " << count << " " << result->GetError();
  }
}

}  // namespace
