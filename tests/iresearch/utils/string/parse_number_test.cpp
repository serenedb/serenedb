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

#include "iresearch/utils/string/parse_number.hpp"

namespace {

TEST(parse_number_test, reads_the_whole_text) {
  EXPECT_EQ(irs::ParseNumber<uint32_t>("42"), 42);
  EXPECT_EQ(irs::ParseNumber<int64_t>("-42"), -42);
  EXPECT_EQ(irs::ParseNumber<uint32_t>("ff", 16), 255);
  EXPECT_EQ(irs::ParseNumber<double>("2.5"), 2.5);
  for (const std::string_view text : {"", " 1", "1 ", "1x", "x", "+1"}) {
    EXPECT_EQ(irs::ParseNumber<uint32_t>(text), std::nullopt) << text;
  }
  EXPECT_EQ(irs::ParseNumber<uint8_t>("256"), std::nullopt);
}

TEST(parse_number_test, port) {
  EXPECT_EQ(irs::ParsePort("1"), 1);
  EXPECT_EQ(irs::ParsePort("65535"), 65535);
  for (const std::string_view text : {"", "0", "65536", "+80", " 80", "-1"}) {
    EXPECT_EQ(irs::ParsePort(text), std::nullopt) << text;
  }
}

}  // namespace
