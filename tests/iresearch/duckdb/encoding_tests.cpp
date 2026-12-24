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

#include <array>
#include <bit>
#include <cstdint>
#include <iresearch/common/bit_utils.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/hugeint.hpp>
#include <iresearch/common/limits.hpp>
#include <iresearch/common/serializer/encoding_util.hpp>
#include <iresearch/common/swar.hpp>
#include <iresearch/common/types/decimal.hpp>
#include <iresearch/common/uhugeint.hpp>
#include <random>

#include "tests_shared.hpp"

namespace {

using duckdb::CountZeros;
using duckdb::Decimal;
using duckdb::EncodingUtil;
using duckdb::hugeint_t;
using duckdb::idx_t;
using duckdb::NumericLimits;
using duckdb::SwarWord;
using duckdb::uhugeint_t;

TEST(encoding_test, zero_and_ascii_flags_for_every_byte_pair) {
  for (uint32_t a = 0; a < 256; ++a) {
    for (uint32_t b = 0; b < 256; ++b) {
      const uint8_t bytes[SwarWord::SIZE] = {
        static_cast<uint8_t>(a),
        static_cast<uint8_t>(b),
        0x42,
        0x42,
        0x42,
        0x42,
        0x42,
        0x42,
      };
      uint8_t flags[SwarWord::SIZE];
      for (size_t i = 0; i < SwarWord::SIZE; ++i) {
        flags[i] = bytes[i] == 0 ? 0x80 : 0;
      }
      const auto word = std::bit_cast<uint64_t>(bytes);
      const auto exact = SwarWord::ZeroBytes(word);
      ASSERT_EQ(exact, std::bit_cast<uint64_t>(flags)) << word;
      ASSERT_EQ(SwarWord::IsAscii(word), a < 0x80 && b < 0x80) << word;
      const auto maybe = SwarWord::MaybeZeroBytes(word);
      ASSERT_EQ(exact & ~maybe, 0) << word;
      if (!exact) {
        ASSERT_EQ(maybe, 0) << word;
      }
    }
  }
}

TEST(encoding_test, flagged_bytes_in_memory_order_and_byte_sums) {
  for (uint32_t subset = 0; subset < 256; ++subset) {
    uint8_t bytes[SwarWord::SIZE];
    for (size_t i = 0; i < SwarWord::SIZE; ++i) {
      bytes[i] = (subset >> i) & 1 ? 0 : 1;
    }
    const auto mask = SwarWord::ZeroBytes(std::bit_cast<uint64_t>(bytes));
    EXPECT_EQ(SwarWord::CountFlagged(mask), std::popcount(subset));
    if (subset) {
      EXPECT_EQ(SwarWord::FirstFlagged(mask), std::countr_zero(subset));
    }
  }
  constexpr uint8_t kBytes[] = {1, 2, 3, 4, 5, 6, 7, 8};
  EXPECT_EQ(SwarWord::SumBytes(std::bit_cast<uint64_t>(kBytes)), 36);
  EXPECT_EQ(SwarWord::SumBytes(SwarWord::Repeat(31)), 248);
  EXPECT_EQ(SwarWord::Repeat(0x2c), 0x2c2c2c2c2c2c2c2cULL);
}

TEST(encoding_test,
     leb128_consumes_exactly_one_and_rejects_short_or_overlong_inputs) {
  std::mt19937_64 random{7};
  std::array<uint8_t, 16> bytes;
  uint64_t decoded;
  for (idx_t i = 0; i < 100000; ++i) {
    const uint64_t value = random() >> (random() % 64);
    const auto size = EncodingUtil::EncodeUnsignedLEB128(bytes.data(), value);
    ASSERT_EQ(
      size, EncodingUtil::TryDecodeUnsignedLEB128(bytes.data(), size, decoded));
    ASSERT_EQ(value, decoded);
    ASSERT_EQ(0, EncodingUtil::TryDecodeUnsignedLEB128(bytes.data(), size - 1,
                                                       decoded));
    ASSERT_EQ(size, EncodingUtil::DecodeUnsignedLEB128(bytes.data(), decoded));
    ASSERT_EQ(value, decoded);
  }

  bytes.fill(0x80);
  ASSERT_EQ(0, EncodingUtil::TryDecodeUnsignedLEB128(bytes.data(), bytes.size(),
                                                     decoded));
  ASSERT_THROW(EncodingUtil::DecodeUnsignedLEB128(bytes.data(), decoded),
               duckdb::IOException);
  bytes[1] = 0x01;
  uint8_t small;
  ASSERT_EQ(2, EncodingUtil::TryDecodeUnsignedLEB128(bytes.data(), bytes.size(),
                                                     small));
  ASSERT_EQ(128, small);
  bytes[1] = 0x80;
  ASSERT_EQ(0, EncodingUtil::TryDecodeUnsignedLEB128(bytes.data(), bytes.size(),
                                                     small));
}

TEST(encoding_test, zigzag_maps_signed_integers_to_unsigned_and_back) {
  ASSERT_EQ(0, EncodingUtil::ZigZagEncode(int64_t{0}));
  ASSERT_EQ(1, EncodingUtil::ZigZagEncode(int64_t{-1}));
  ASSERT_EQ(2, EncodingUtil::ZigZagEncode(int64_t{1}));
  ASSERT_EQ(3, EncodingUtil::ZigZagEncode(int64_t{-2}));
  ASSERT_EQ(NumericLimits<uint64_t>::Maximum() - 1,
            EncodingUtil::ZigZagEncode(NumericLimits<int64_t>::Maximum()));
  ASSERT_EQ(NumericLimits<uint64_t>::Maximum(),
            EncodingUtil::ZigZagEncode(NumericLimits<int64_t>::Minimum()));

  std::mt19937_64 random{11};
  for (idx_t i = 0; i < 100000; ++i) {
    const auto value = static_cast<int64_t>(random());
    ASSERT_EQ(value,
              EncodingUtil::ZigZagDecode(EncodingUtil::ZigZagEncode(value)));
    const auto narrow = static_cast<int32_t>(value);
    const auto encoded = EncodingUtil::ZigZagEncode(narrow);
    ASSERT_EQ(narrow, EncodingUtil::ZigZagDecode(encoded));
    ASSERT_EQ(encoded, EncodingUtil::ZigZagEncode(int64_t{narrow}));
  }
}

// Use one buffer per value because narrower encodings are its suffixes.
std::array<uint8_t, 20> BigEndian(hugeint_t value) {
  std::array<uint8_t, 20> bytes;
  auto upper = static_cast<uint64_t>(value.upper);
  auto lower = value.lower;
  for (auto i = bytes.size(); i > 0; --i) {
    bytes[i - 1] = static_cast<uint8_t>(lower);
    lower = (lower >> 8) | (upper << 56);
    upper = static_cast<uint64_t>(static_cast<int64_t>(upper) >> 8);
  }
  return bytes;
}

idx_t MinimalSize(hugeint_t value, const uint8_t* end) {
  for (idx_t size = 1; size < sizeof(hugeint_t); ++size) {
    hugeint_t decoded;
    if (Decimal::TryDecodeBigEndian(end - size, size, decoded) &&
        decoded == value) {
      return size;
    }
  }
  return sizeof(hugeint_t);
}

template<typename T>
void CheckDecimal(std::mt19937_64& random,
                  hugeint_t minimum = NumericLimits<T>::Minimum(),
                  hugeint_t maximum = NumericLimits<T>::Maximum()) {
  for (idx_t i = 0; i < 20000; ++i) {
    hugeint_t value{static_cast<int64_t>(random()), random()};
    value = value >> static_cast<int32_t>(random() % 127);
    const bool fits = value >= minimum && value <= maximum;
    const auto bytes = BigEndian(value);
    const auto* end = bytes.data() + bytes.size();
    for (idx_t size = MinimalSize(value, end); size <= bytes.size();
         size += 1 + random() % 4) {
      T decoded;
      ASSERT_EQ(fits, Decimal::TryDecodeBigEndian(end - size, size, decoded))
        << value.ToString() << " in " << size << " bytes";
      if (fits) {
        ASSERT_TRUE(hugeint_t{decoded} == value)
          << value.ToString() << " in " << size << " bytes";
      }
    }
  }
}

TEST(encoding_test,
     big_endian_twos_complement_decimals_decode_only_when_they_fit) {
  std::mt19937_64 random{3};
  ASSERT_NO_FATAL_FAILURE(CheckDecimal<int16_t>(random));
  ASSERT_NO_FATAL_FAILURE(CheckDecimal<int32_t>(random));
  ASSERT_NO_FATAL_FAILURE(CheckDecimal<int64_t>(random));
  constexpr hugeint_t kInt128Min{NumericLimits<int64_t>::Minimum(), 0};
  constexpr hugeint_t kInt128Max{NumericLimits<int64_t>::Maximum(),
                                 NumericLimits<uint64_t>::Maximum()};
  ASSERT_NO_FATAL_FAILURE(
    CheckDecimal<hugeint_t>(random, kInt128Min, kInt128Max));

  int32_t empty = 1;
  ASSERT_TRUE(Decimal::TryDecodeBigEndian(nullptr, 0, empty));
  ASSERT_EQ(0, empty);
  constexpr uint8_t kWrongSign[] = {0x00, 0xFF, 0xFF};
  int16_t narrow;
  ASSERT_FALSE(
    Decimal::TryDecodeBigEndian(kWrongSign, sizeof(kWrongSign), narrow));
  uint8_t long_wrong_sign[17] = {0x00, 0x80};
  hugeint_t wide;
  ASSERT_FALSE(Decimal::TryDecodeBigEndian(long_wrong_sign,
                                           sizeof(long_wrong_sign), wide));
  long_wrong_sign[0] = 0xFF;
  ASSERT_TRUE(Decimal::TryDecodeBigEndian(long_wrong_sign,
                                          sizeof(long_wrong_sign), wide));
  ASSERT_TRUE(wide == kInt128Min);
}

TEST(encoding_test, counts_leading_and_trailing_zeros_on_32_and_64_bits) {
  ASSERT_EQ(64, CountZeros<uint64_t>::Leading(0));
  ASSERT_EQ(64, CountZeros<uint64_t>::Trailing(0));
  ASSERT_EQ(32, CountZeros<uint32_t>::Leading(0));
  ASSERT_EQ(32, CountZeros<uint32_t>::Trailing(0));
  ASSERT_EQ(0, CountZeros<uint64_t>::Leading(~uint64_t{0}));
  ASSERT_EQ(0, CountZeros<uint32_t>::Trailing(~uint32_t{0}));
  for (idx_t bit = 0; bit < 64; ++bit) {
    const uint64_t one = uint64_t{1} << bit;
    ASSERT_EQ(63 - bit, CountZeros<uint64_t>::Leading(one));
    ASSERT_EQ(bit, CountZeros<uint64_t>::Trailing(one));
    ASSERT_EQ(63 - bit, CountZeros<uint64_t>::Leading(one | 1));
    ASSERT_EQ(bit, CountZeros<uint64_t>::Trailing(one | (uint64_t{1} << 63)));
  }
  for (idx_t bit = 0; bit < 32; ++bit) {
    const uint32_t one = uint32_t{1} << bit;
    ASSERT_EQ(31 - bit, CountZeros<uint32_t>::Leading(one));
    ASSERT_EQ(bit, CountZeros<uint32_t>::Trailing(one));
  }
}

TEST(encoding_test,
     counts_leading_and_trailing_zeros_on_signed_and_unsigned_128_bits) {
  ASSERT_EQ(128, CountZeros<hugeint_t>::Leading(hugeint_t{0}));
  ASSERT_EQ(128, CountZeros<hugeint_t>::Trailing(hugeint_t{0}));
  ASSERT_EQ(128, CountZeros<uhugeint_t>::Leading(uhugeint_t{0}));
  ASSERT_EQ(128, CountZeros<uhugeint_t>::Trailing(uhugeint_t{0}));
  ASSERT_EQ(0, CountZeros<hugeint_t>::Leading(hugeint_t{-1}));
  ASSERT_EQ(0, CountZeros<hugeint_t>::Trailing(hugeint_t{-1}));
  for (idx_t bit = 0; bit < 128; ++bit) {
    const uint64_t upper = bit >= 64 ? uint64_t{1} << (bit - 64) : 0;
    const uint64_t lower = bit < 64 ? uint64_t{1} << bit : 0;
    const uhugeint_t unsigned_one{upper, lower};
    const hugeint_t signed_one{static_cast<int64_t>(upper), lower};
    ASSERT_EQ(127 - bit, CountZeros<uhugeint_t>::Leading(unsigned_one));
    ASSERT_EQ(bit, CountZeros<uhugeint_t>::Trailing(unsigned_one));
    ASSERT_EQ(127 - bit, CountZeros<hugeint_t>::Leading(signed_one));
    ASSERT_EQ(bit, CountZeros<hugeint_t>::Trailing(signed_one));
    ASSERT_EQ(127 - bit,
              CountZeros<uhugeint_t>::Leading(uhugeint_t{upper, lower | 1}));
    ASSERT_EQ(bit, CountZeros<uhugeint_t>::Trailing(
                     uhugeint_t{upper | (uint64_t{1} << 63), lower}));
  }
}

}  // namespace
