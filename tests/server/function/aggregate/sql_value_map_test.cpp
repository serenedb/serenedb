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

#include <absl/hash/hash.h>
#include <gtest/gtest.h>

#include <limits>
#include <string>
#include <string_view>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/string_type.hpp"
#include "server/function/aggregate/sql_value_map.hpp"

TEST(SqlValueMap, FindsEveryEqualKey) {
  const auto alike = []<typename T>(const T& a, const T& b) {
    duckdb::sql_value_map_t<T, int> map;
    map.try_emplace(a);
    EXPECT_TRUE(map.contains(b));
    EXPECT_EQ(absl::HashOf(a), absl::HashOf(b));
  };
  const auto nan = std::numeric_limits<double>::quiet_NaN();
  alike(0.0, -0.0);
  alike(nan, -nan);
  alike(0.0F, -0.0F);
  alike(static_cast<float>(nan), -static_cast<float>(nan));
  alike(duckdb::interval_t{1, 0, 0}, duckdb::interval_t{0, 30, 0});
  alike(duckdb::interval_t{0, 1, 0},
        duckdb::interval_t{0, 0, duckdb::Interval::MICROS_PER_DAY});
  for (const std::string_view text :
       {"", "short", "twelve bytes", "a string longer than twelve bytes"}) {
    const std::string first{text};
    const std::string second{text};
    alike(duckdb::string_t{first}, duckdb::string_t{second});
  }
}
