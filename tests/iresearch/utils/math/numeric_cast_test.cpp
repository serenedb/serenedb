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

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::InternalException;
using duckdb::NumericCast;

TEST(NumericCastTest, NarrowingAndSignednessBoundaries) {
  constexpr auto kMaxUnsigned = std::numeric_limits<uint8_t>::max();
  constexpr auto kMaxSigned = std::numeric_limits<int8_t>::max();
  constexpr auto kMinSigned = std::numeric_limits<int8_t>::min();
  EXPECT_EQ(NumericCast<uint16_t>(kMaxUnsigned), kMaxUnsigned);
  EXPECT_EQ(NumericCast<uint16_t>(uint8_t{0}), 0);
  EXPECT_EQ(NumericCast<uint8_t>(uint16_t{kMaxUnsigned}), kMaxUnsigned);
  EXPECT_THROW(NumericCast<uint8_t>(uint16_t{kMaxUnsigned + 1}),
               InternalException);

  EXPECT_EQ(NumericCast<int16_t>(kMaxSigned), kMaxSigned);
  EXPECT_EQ(NumericCast<int16_t>(kMinSigned), kMinSigned);
  EXPECT_EQ(NumericCast<int8_t>(int16_t{kMaxSigned}), kMaxSigned);
  EXPECT_THROW(NumericCast<int8_t>(int16_t{kMaxSigned + 1}), InternalException);
  EXPECT_THROW(NumericCast<int8_t>(int16_t{kMinSigned - 1}), InternalException);

  EXPECT_EQ(NumericCast<int8_t>(uint8_t{kMaxSigned}), kMaxSigned);
  EXPECT_EQ(NumericCast<int8_t>(uint8_t{0}), 0);
  EXPECT_THROW(NumericCast<int8_t>(kMaxUnsigned), InternalException);
  EXPECT_EQ(NumericCast<uint8_t>(kMaxSigned), kMaxSigned);
  EXPECT_THROW(NumericCast<uint8_t>(kMinSigned), InternalException);

  EXPECT_THROW(NumericCast<uint64_t>(int8_t{-1}), InternalException);
  EXPECT_THROW(NumericCast<uint64_t>(int16_t{-1}), InternalException);
  EXPECT_THROW(NumericCast<uint64_t>(int32_t{-1}), InternalException);
  EXPECT_THROW(NumericCast<uint64_t>(int64_t{-1}), InternalException);

  constexpr auto kMax = std::numeric_limits<uint64_t>::max();
  EXPECT_THROW(NumericCast<int64_t>(kMax), InternalException);
  EXPECT_THROW(NumericCast<int32_t>(kMax), InternalException);
  EXPECT_THROW(NumericCast<uint32_t>(kMax), InternalException);
  EXPECT_THROW(NumericCast<int16_t>(kMax), InternalException);
  EXPECT_THROW(NumericCast<uint16_t>(kMax), InternalException);
  EXPECT_THROW(NumericCast<int8_t>(kMax), InternalException);
  EXPECT_THROW(NumericCast<uint8_t>(kMax), InternalException);
}

}  // namespace
