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

#include "iresearch/types/date.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "server/function/scalar/date/strftime_format.hpp"

namespace sdb {
namespace {

using duckdb::Date;

TEST(StrfTimeFormatTest, FormatsTimestampFieldsWithoutSeparators) {
  const auto stamp = duckdb::Timestamp::FromDatetime(Date::FromDate(1992, 1, 1),
                                                     duckdb::dtime_t{0});
  EXPECT_EQ(duckdb::StrfTimeFormat::Format(stamp, "%Y%m%d"), "19920101");
}

TEST(StrpTimeFormatTest, TimeFormatRequiresSeconds) {
  duckdb::StrpTimeFormat format;
  ASSERT_TRUE(
    duckdb::StrTimeFormat::ParseFormatSpecifier("%H:%M:%S", format).empty());
  // The format API exposes the parsed fields and their time conversion
  // separately.
  duckdb::StrpTimeFormat::ParseResult result;
  ASSERT_TRUE(format.Parse(duckdb::string_t{"12:34:56"}, result));
  EXPECT_EQ(result.ToTime(), duckdb::Time::FromTime(12, 34, 56));
  EXPECT_FALSE(format.Parse(duckdb::string_t{"12:34"}, result));
  EXPECT_FALSE(result.error_message.empty());
}

}  // namespace
}  // namespace sdb
