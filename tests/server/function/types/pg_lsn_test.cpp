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
#include <optional>

#include "server/function/types/pg_lsn.hpp"

namespace sdb {
namespace {

TEST(SubscriptionLsn, ParsesPostgresText) {
  EXPECT_EQ(irs::pg::ParseLsn("0/0"), std::optional<uint64_t>{0});
  EXPECT_EQ(irs::pg::ParseLsn("0/1A2B3C"), std::optional<uint64_t>{0x1A2B3C});
  EXPECT_EQ(irs::pg::ParseLsn("16/B374D848"),
            std::optional<uint64_t>{(uint64_t{0x16} << 32) | 0xB374D848});
  EXPECT_EQ(irs::pg::ParseLsn("ffffffff/ffffffff"),
            std::optional<uint64_t>{UINT64_MAX});
}

TEST(SubscriptionLsn, RejectsMalformedText) {
  EXPECT_FALSE(irs::pg::ParseLsn(""));
  EXPECT_FALSE(irs::pg::ParseLsn("0"));
  EXPECT_FALSE(irs::pg::ParseLsn("/1"));
  EXPECT_FALSE(irs::pg::ParseLsn("1/"));
  EXPECT_FALSE(irs::pg::ParseLsn("g/1"));
  EXPECT_FALSE(irs::pg::ParseLsn("1/2/3"));
  EXPECT_FALSE(irs::pg::ParseLsn("123456789/0"));
}

TEST(SubscriptionLsn, FormatsLikePostgres) {
  EXPECT_EQ(irs::pg::FormatLsn(0), "0/0");
  EXPECT_EQ(irs::pg::FormatLsn(0x1A2B3C), "0/1A2B3C");
  EXPECT_EQ(irs::pg::FormatLsn((uint64_t{0x16} << 32) | 0xB374D848),
            "16/B374D848");
  for (const uint64_t lsn :
       {uint64_t{1}, uint64_t{0xFFFFFFFF}, uint64_t{0x100000000}, UINT64_MAX}) {
    EXPECT_EQ(irs::pg::ParseLsn(irs::pg::FormatLsn(lsn)),
              std::optional<uint64_t>{lsn});
  }
}

}  // namespace
}  // namespace sdb
