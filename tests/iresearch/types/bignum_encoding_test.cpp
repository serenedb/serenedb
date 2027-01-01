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
#include <string>
#include <vector>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/bignum_t.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/text/form.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"

namespace duckdb {
namespace {

TEST(BignumEncodingTest, BigEndianMagnitudeAndComplementedNegativeBytes) {
  ArenaAllocator arena{Allocator::DefaultAllocator()};
  bignum::Text text{nullptr};
  const auto check = [&](const std::string& decimal,
                         const std::vector<uint8_t>& magnitude, bool negative) {
    bignum_t value;
    ASSERT_EQ(text.Read(string_t{decimal}, arena, value), TextFailure::NONE);
    const auto encoded = value.data.AsView();
    ASSERT_EQ(encoded.size(), magnitude.size() + 3);
    const auto mask = negative ? 0xff : 0x00;
    EXPECT_EQ(static_cast<uint8_t>(encoded[0]), 0x80 ^ mask);
    EXPECT_EQ(static_cast<uint8_t>(encoded[1]), mask);
    EXPECT_EQ(static_cast<uint8_t>(encoded[2]), magnitude.size() ^ mask);
    for (size_t i = 0; i < magnitude.size(); ++i) {
      EXPECT_EQ(static_cast<uint8_t>(encoded[i + 3]), magnitude[i] ^ mask);
    }
    EXPECT_EQ(bignum::ToString(value), decimal);
  };
  check("0", {0}, false);
  check("-1", {1}, true);
  const std::string maximum =
    "179769313486231570814527423731704356798070567525844996598917476803"
    "157260780028538760589558632766878171540458953514382464234321326889"
    "464182768467546703537516986049910576551282076245490090389328944075"
    "868508455133942304583236903222948165808559332123348274797826204144"
    "723168738177180919299881250404026184124858368";
  std::vector<uint8_t> magnitude(128);
  for (size_t i = 0; i < 6; ++i) {
    magnitude[i] = 0xff;
  }
  magnitude[6] = 0xf8;
  check(maximum, magnitude, false);
  check("-" + maximum, magnitude, true);
}

}  // namespace
}  // namespace duckdb
