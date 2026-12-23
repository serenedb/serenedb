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
#include <iresearch/common/limits.hpp>
#include <iresearch/common/types/uhugeint.hpp>
#include <iresearch/common/types/uuid.hpp>
#include <string_view>

namespace {

TEST(UuidTest, UuidRoundTripsUnsignedBoundaries) {
  using duckdb::uhugeint_t;
  using duckdb::UUID;
  const auto max = duckdb::NumericLimits<uhugeint_t>::Maximum();
  const auto check = [](uhugeint_t number, std::string_view text,
                        uint64_t upper, uint64_t lower) {
    SCOPED_TRACE(text);
    EXPECT_EQ(UUID::ToString(UUID::FromUHugeint(number)), text);
    const auto parsed = UUID::ToUHugeint(UUID::FromString(text));
    EXPECT_EQ(parsed.upper, upper);
    EXPECT_EQ(parsed.lower, lower);
  };
  check(uhugeint_t{0}, "00000000-0000-0000-0000-000000000000", 0, 0);
  check(uhugeint_t{1}, "00000000-0000-0000-0000-000000000001", 0, 1);
  check(max, "ffffffff-ffff-ffff-ffff-ffffffffffff", UINT64_MAX, UINT64_MAX);
  check(max - 1, "ffffffff-ffff-ffff-ffff-fffffffffffe", UINT64_MAX,
        UINT64_MAX - 1);
  check(max / 2, "7fffffff-ffff-ffff-ffff-ffffffffffff", 0x7fffffffffffffff,
        UINT64_MAX);
  check(max / 2 + 1, "80000000-0000-0000-0000-000000000000", 0x8000000000000000,
        0);
}

}  // namespace
