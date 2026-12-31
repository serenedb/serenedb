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

#include "server/network/http/client.hpp"

namespace irs::http {
namespace {

TEST(RepeatedHeadersTest, ResponsePreservesOriginalOrderAndFindsFirstField) {
  constexpr auto* kBytes = "Cache-Controlmax-age=600cache-controlno-store";
  constexpr Headers::Range kRanges[] = {{0, 13, 13, 11}, {24, 13, 37, 8}};
  const Headers headers{kBytes, kRanges};
  ASSERT_EQ(headers.size(), 2);
  EXPECT_EQ(headers.Find("CACHE-CONTROL"), "max-age=600");
  EXPECT_EQ(headers[0].name, "Cache-Control");
  EXPECT_EQ(headers[0].value, "max-age=600");
  EXPECT_EQ(headers[1].name, "cache-control");
  EXPECT_EQ(headers[1].value, "no-store");
}

TEST(RepeatedHeadersTest, RequestInsertKeepsFirstValueUntilSet) {
  HeaderMap headers;
  headers.Insert("Cache-Control", "max-age=600");
  headers.Insert("cache-control", "no-store");
  EXPECT_EQ(headers.size(), 1);
  EXPECT_EQ(headers.Find("CACHE-CONTROL"), "max-age=600");
  headers.Set("cache-control", "no-store");
  auto fields = headers.View();
  ASSERT_EQ(fields.size(), 1);
  EXPECT_EQ(fields[0].value, "no-store");
  headers.Erase("CACHE-Control");
  EXPECT_FALSE(headers.Contains("cache-control"));
}

}  // namespace
}  // namespace irs::http
