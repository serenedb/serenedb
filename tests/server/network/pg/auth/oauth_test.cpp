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

#include <chrono>
#include <cstdint>
#include <optional>

#include "server/network/pg/auth/oauth.hpp"

namespace sdb::network::pg {
namespace {

TEST(NetworkPgOauth, AKeySetLastsForItsCacheControlMaxAge) {
  constexpr std::chrono::seconds kDefault = std::chrono::minutes{10};
  constexpr std::chrono::seconds kShortest = std::chrono::minutes{1};
  EXPECT_EQ(KeySetLifetime(std::nullopt), kDefault);
  EXPECT_EQ(KeySetLifetime("public"), kDefault);
  EXPECT_EQ(KeySetLifetime("public, max-age=3600"), std::chrono::seconds{3600});
  EXPECT_EQ(KeySetLifetime("Max-Age=7200 , must-revalidate"),
            std::chrono::seconds{7200});
  EXPECT_EQ(KeySetLifetime("max-age=\"3600\""), std::chrono::seconds{3600});
  EXPECT_EQ(KeySetLifetime("max-age=3600, max-age=60000"),
            std::chrono::seconds{3600});
  EXPECT_EQ(KeySetLifetime("max-age=99999999999999999999"),
            std::chrono::seconds{int64_t{1} << 31});
  EXPECT_EQ(KeySetLifetime("max-age=5"), kShortest);
  EXPECT_EQ(KeySetLifetime("no-cache"), kShortest);
  EXPECT_EQ(KeySetLifetime("max-age=3600, no-store"), kShortest);
  EXPECT_EQ(KeySetLifetime("max-age=soon"), kShortest);
  EXPECT_EQ(KeySetLifetime("max-age=-1"), kShortest);
  EXPECT_EQ(KeySetLifetime("max-age="), kShortest);
}

}  // namespace
}  // namespace sdb::network::pg
