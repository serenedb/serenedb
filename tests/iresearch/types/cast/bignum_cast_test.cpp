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

#include <absl/numeric/int128.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <gtest/gtest.h>

#include <cmath>
#include <random>
#include <string_view>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/types/value.hpp"

namespace duckdb {
namespace {

void CheckCast(const Value& number, std::string_view text) {
  SCOPED_TRACE(text);
  const auto cast = number.DefaultCastAs(LogicalType::BIGNUM);
  EXPECT_EQ(cast.ToString(), text);
  EXPECT_EQ(StringValue::Get(cast), Bignum::VarcharToBignum(text));
}

TEST(BignumCastTest, EveryExponentOfADouble) {
  std::mt19937_64 rng{1023};
  for (int exponent = 0; exponent < 1024; ++exponent) {
    const double mantissas[] = {
      1.0,
      std::nextafter(1.0, 2.0),
      1.5,
      1.0 + std::ldexp(static_cast<double>(rng() >> 12), -52),
      std::nextafter(2.0, 1.0),
    };
    for (const double mantissa : mantissas) {
      const auto value = std::nearbyint(std::ldexp(mantissa, exponent));
      const auto text = absl::StrFormat("%.0f", value);
      CheckCast(Value::DOUBLE(value), text);
      CheckCast(Value::DOUBLE(-value), absl::StrCat("-", text));
    }
  }
  CheckCast(Value::DOUBLE(0.0), "0");
  CheckCast(Value::DOUBLE(-0.0), "0");
  CheckCast(Value::DOUBLE(-0.4), "0");
}

TEST(BignumCastTest, EveryExponentOfAFloat) {
  for (int exponent = 0; exponent < 128; ++exponent) {
    const float mantissas[] = {
      1.0F,
      std::nextafter(1.0F, 2.0F),
      1.5F,
      std::nextafter(2.0F, 1.0F),
    };
    for (const float mantissa : mantissas) {
      const auto value = std::nearbyint(std::ldexp(mantissa, exponent));
      const auto text = absl::StrFormat("%.0f", static_cast<double>(value));
      CheckCast(Value::FLOAT(value), text);
      CheckCast(Value::FLOAT(-value), absl::StrCat("-", text));
    }
  }
}

TEST(BignumCastTest, EveryBitCountOfAWideInteger) {
  for (int bits = 0; bits < 128; ++bits) {
    const auto power = absl::uint128{1} << bits;
    const absl::uint128 numbers[] = {power - 1, power, power + 1};
    for (const auto& number : numbers) {
      const auto value = uhugeint_t::FromUint128(number);
      CheckCast(Value::UHUGEINT(value), value.ToString());
      if (bits < 127) {
        const auto below_zero = -hugeint_t::FromUint128(number);
        CheckCast(Value::HUGEINT(below_zero), below_zero.ToString());
      }
    }
  }
}

}  // namespace
}  // namespace duckdb
