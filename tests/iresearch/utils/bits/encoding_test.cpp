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
#include <cstring>
#include <random>

#include "iresearch/types/decimal.hpp"
#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/utils/bits/swar.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::Decimal;
using duckdb::EncodingUtil;
using duckdb::hugeint_t;
using duckdb::idx_t;
using duckdb::NumericLimits;
using duckdb::SwarWord;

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
               irs::DataCorrupted);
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
  ASSERT_EQ(std::numeric_limits<uint64_t>::max() - 1,
            EncodingUtil::ZigZagEncode(std::numeric_limits<int64_t>::max()));
  ASSERT_EQ(std::numeric_limits<uint64_t>::max(),
            EncodingUtil::ZigZagEncode(std::numeric_limits<int64_t>::min()));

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
    if (T exact; fits && duckdb::Hugeint::TryCast(value, exact)) {
      uint8_t shortest[sizeof(hugeint_t)];
      const auto size = Decimal::EncodeShortest(exact, shortest);
      ASSERT_EQ(MinimalSize(value, end), size) << value.ToString();
      ASSERT_EQ(0, std::memcmp(end - size, shortest, size)) << value.ToString();
    }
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
  constexpr hugeint_t kInt128Min{std::numeric_limits<int64_t>::min(), 0};
  constexpr hugeint_t kInt128Max{std::numeric_limits<int64_t>::max(),
                                 std::numeric_limits<uint64_t>::max()};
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

}  // namespace
