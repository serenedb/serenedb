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

#include <cstdint>
#include <limits>

#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/hash/checksum.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::idx_t;
using duckdb::RuntimeConfig;

TEST(ChecksumTest, RepeatedInputAndZeroPosition) {
  int32_t values[] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
  const auto checksum = [&] {
    return duckdb::Checksum(reinterpret_cast<const uint8_t*>(values),
                            sizeof(values));
  };
  const auto original = checksum();
  EXPECT_EQ(checksum(), original);

  values[3] = 1;
  EXPECT_NE(checksum(), original);
  values[3] = 0;
  const auto first = checksum();
  EXPECT_NE(first, 0);
  values[3] = 4;
  values[4] = 0;
  const auto second = checksum();
  EXPECT_NE(first, second);
  EXPECT_NE(original, first);
  EXPECT_NE(original, second);
}

TEST(SlurmMemoryLimitTest, DecimalUnitsAndOverflow) {
  for (const auto* input : {"", "abc", "nan"}) {
    EXPECT_FALSE(RuntimeConfig::ParseMemoryLimitSlurm(input).IsValid())
      << input;
  }
  constexpr idx_t kUnlimited = std::numeric_limits<int64_t>::max();
  struct Case {
    const char* text;
    idx_t bytes;
  };
  constexpr Case kCases[] = {
    {"1000", 1'000'000'000},
    {"10K", 10'000},
    {"2g", 2'000'000'000},
    {"1.5G", 1'500'000'000},
    {"1T", 1'000'000'000'000},
    {"-1", kUnlimited},
    {"inf", kUnlimited},
    {"1000000000T", kUnlimited},
    {"18446744073709552K", kUnlimited},
    {"18446744073709548K", 18'446'744'073'709'547'520ULL},
  };
  for (const auto& [text, bytes] : kCases) {
    const auto parsed = RuntimeConfig::ParseMemoryLimitSlurm(text);
    ASSERT_TRUE(parsed.IsValid()) << text;
    EXPECT_EQ(parsed.GetIndex(), bytes) << text;
  }
}

TEST(DefaultMaxMemoryTest, SmallMachinesAndContainersKeepRoomBesideIt) {
  constexpr idx_t kMiB = idx_t{1} << 20;
  constexpr idx_t kLarge = 65536;
  struct Case {
    idx_t available;
    idx_t machine;
    idx_t limit;
  };
  constexpr Case kCases[] = {
    {1000, 1000, 500},       {2000, 2000, 1000},   {3000, 3000, 1800},
    {4000, 4000, 2800},      {6000, 6000, 4800},   {8000, 8000, 6400},
    {kLarge, kLarge, 52428}, {500, kLarge, 250},   {1000, kLarge, 600},
    {2000, kLarge, 1600},    {4000, kLarge, 3200}, {3500, 4000, 2800},
  };
  for (const auto& [available, machine, limit] : kCases) {
    EXPECT_EQ(
      RuntimeConfig::DefaultMaxMemory(available * kMiB, machine * kMiB) / kMiB,
      limit)
      << available << " MiB on a machine of " << machine << " MiB";
  }
  constexpr auto kUnknown = duckdb::DConstants::INVALID_INDEX;
  EXPECT_EQ(RuntimeConfig::DefaultMaxMemory(kUnknown, kUnknown), kUnknown);
}

}  // namespace
