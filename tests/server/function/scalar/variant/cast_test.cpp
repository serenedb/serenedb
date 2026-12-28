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

#include <array>
#include <cstdint>
#include <cstdlib>

#include "server/session/connection.hpp"

namespace sdb {
namespace {

TEST(VariantCastSqlTest, ValuesNearTheLargestVariant) {
  constexpr std::array<uint32_t, 3> kBoundary{2'000'000'000, 2'000'000'000,
                                              294'867'278};
  // The full cast from blob_offset_overflow.test_slow holds both the input
  // and a 4 GiB result. Reserve that allocation for --long-tests.
  const auto scale = std::getenv("SDB_LONG_TESTS") ? 1 : 1000;
  duckdb::Connection con;
  auto result = con.Query(
    "CREATE TEMP TABLE boundary AS SELECT repeat('a', ?) a, repeat('b', ?) b, "
    "repeat('c', ?) c",
    kBoundary[0] / scale, kBoundary[1] / scale, kBoundary[2] / scale);
  ASSERT_FALSE(result->HasError()) << result->GetError();
  result =
    con.Query("SELECT CAST(ROW(a, b, c) AS VARIANT) IS NOT NULL FROM boundary");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  EXPECT_TRUE(result->Collection().GetValue(0, 0).GetValue<bool>());
}

}  // namespace
}  // namespace sdb
