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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <iresearch/common/bitpacking.hpp>
#include <iresearch/formats/column/codecs/numeric/alp_algorithm.tpp>
#include <iresearch/utils/default_init_allocator.hpp>
#include <iresearch/utils/packed_block.hpp>
#include <limits>
#include <random>
#include <span>
#include <type_traits>
#include <vector>

#include "gtest/gtest.h"

namespace {

namespace alp = irs::codecs::alp;
namespace bitpack = irs::bitpack;

template<typename T>
using ParquetInteger =
  std::conditional_t<std::is_same_v<T, float>, int32_t, int64_t>;

template<typename V>
void Append(std::vector<uint8_t>& bytes, const V& value) {
  const auto* from = reinterpret_cast<const uint8_t*>(&value);
  bytes.insert(bytes.end(), from, from + sizeof(value));
}

template<typename V>
V Take(const uint8_t*& at) {
  V value;
  std::memcpy(&value, at, sizeof(value));
  at += sizeof(value);
  return value;
}

template<typename T>
std::vector<uint8_t> WriteParquetVector(std::span<const T> values,
                                        alp::Exponents exponents) {
  using Integer = ParquetInteger<T>;
  using Offset = std::make_unsigned_t<Integer>;
  constexpr size_t kPart = 512;
  std::vector<Integer> integers(values.size());
  std::vector<uint16_t> positions(values.size());
  const auto encoded = alp::Encode<Integer, T>(
    values, exponents, integers.data(), positions.data());
  const auto frame = alp::FrameOf<Integer>(integers);
  std::vector<uint8_t> bytes;
  Append(bytes, exponents.exponent);
  Append(bytes, exponents.factor);
  Append(bytes, static_cast<uint16_t>(encoded.exceptions));
  Append(bytes, frame.base);
  Append(bytes, frame.bits);
  const auto header = bytes.size();
  bytes.resize(header + bitpack::PackedBytes(values.size(), frame.bits));
  for (size_t at = 0; at < values.size(); at += kPart) {
    bitpack::PackBlock(
      reinterpret_cast<const Offset*>(integers.data()) + at,
      std::min(kPart, values.size() - at), frame.bits,
      static_cast<Offset>(frame.base),
      bytes.data() + header + bitpack::PackedBytes(at, frame.bits));
  }
  for (size_t i = 0; i != encoded.exceptions; ++i) {
    Append(bytes, positions[i]);
  }
  for (size_t i = 0; i != encoded.exceptions; ++i) {
    Append(bytes, values[positions[i]]);
  }
  return bytes;
}

template<typename T>
std::vector<T> ReadParquetVector(std::span<const uint8_t> bytes, size_t count) {
  using Integer = ParquetInteger<T>;
  using Offset = std::make_unsigned_t<Integer>;
  const auto* at = bytes.data();
  const alp::Exponents exponents{
    .exponent = Take<uint8_t>(at),
    .factor = Take<uint8_t>(at),
  };
  const auto exceptions = Take<uint16_t>(at);
  const auto base = Take<Integer>(at);
  const auto bits = Take<uint8_t>(at);
  const auto* packed = at;
  const auto* positions = packed + bitpack::PackedBytes(count, bits);
  const auto* originals = positions + exceptions * sizeof(uint16_t);
  EXPECT_EQ(originals + exceptions * sizeof(T), bytes.data() + bytes.size());

  const alp::Decoder<T, Offset> decoder{exponents, base, bits};
  std::vector<Offset> integers(count);
  std::vector<T> values(count);
  duckdb::bitpacking::UnpackValues(packed, 0, integers.data(), count, bits,
                                   decoder.Base());
  decoder.Decode(integers.data(), count, values.data());
  EXPECT_TRUE(
    alp::PatchExceptions<T>(positions, originals, exceptions, values));
  return values;
}

template<typename T>
void ExpectSameBits(std::span<const T> values, std::span<const T> expected) {
  using Word = std::conditional_t<std::is_same_v<T, float>, uint32_t, uint64_t>;
  ASSERT_EQ(values.size(), expected.size());
  for (size_t i = 0; i != values.size(); ++i) {
    ASSERT_EQ(std::bit_cast<Word>(values[i]), std::bit_cast<Word>(expected[i]))
      << "value " << i << " is " << values[i] << ", not " << expected[i];
  }
}

template<typename T>
std::vector<T> Decimals(std::mt19937_64& rng, size_t count, int64_t range,
                        T scale) {
  constexpr std::array<T, 5> kNoDecimals{
    std::numeric_limits<T>::quiet_NaN(), std::numeric_limits<T>::infinity(),
    -std::numeric_limits<T>::infinity(), T{-0.0},
    std::numeric_limits<T>::denorm_min()};
  std::vector<T> values(count);
  for (auto& value : values) {
    value =
      rng() % 50 == 0
        ? kNoDecimals[rng() % kNoDecimals.size()]
        : static_cast<T>(static_cast<int64_t>(rng() % (2 * range)) - range) /
            scale;
  }
  return values;
}

TEST(AlpAlgorithmTest, ReadsAndWritesTheExampleOfTheParquetSpecification) {
  const std::array values{1500.0, std::numeric_limits<double>::quiet_NaN(),
                          2500.0, 333.5};
  constexpr uint64_t kPacked =
    11665 | uint64_t{11665} << 15 | uint64_t{21665} << 30;
  std::vector<uint8_t> example;
  Append(example, uint8_t{4});
  Append(example, uint8_t{3});
  Append(example, uint16_t{1});
  Append(example, int64_t{3335});
  Append(example, uint8_t{15});
  Append(example, kPacked);
  Append(example, uint16_t{1});
  Append(example, values[1]);
  ASSERT_EQ(example.size(), 31);

  ExpectSameBits<double>(ReadParquetVector<double>(example, values.size()),
                         values);
  EXPECT_EQ(WriteParquetVector<double>(values, {.exponent = 4, .factor = 3}),
            example);
}

TEST(AlpAlgorithmTest, ParquetVectorsReadBack) {
  std::mt19937_64 rng{1};
  const auto check = [&]<typename T>(int64_t range, T scale) {
    for (const size_t count : {1, 7, 8, 100, 1000, 1024, 32768}) {
      SCOPED_TRACE(testing::Message() << 8 * sizeof(T) << " bits, " << count
                                      << " values, scale " << scale);
      const auto values = Decimals<T>(rng, count, range, scale);
      const std::array samples{
        irs::ScratchVector<T>(values.begin(), values.end())};
      const auto candidates =
        alp::FindCandidates<ParquetInteger<T>, T>(samples);
      ASSERT_FALSE(candidates.empty());
      const auto bytes = WriteParquetVector<T>(
        values, alp::ChooseExponents<ParquetInteger<T>, T>(candidates, values));
      ExpectSameBits<T>(ReadParquetVector<T>(bytes, count), values);
    }
  };
  check.operator()<double>(1'000'000, 100);
  check.operator()<double>(int64_t{1} << 50, 1000);
  check.operator()<double>(int64_t{1} << 53, 1);
  check.operator()<float>(100'000, 100);
  check.operator()<float>(int64_t{1} << 40, 1);
}

TEST(AlpAlgorithmTest, IntegersOf32BitsLeaveLargerValuesAsExceptions) {
  const std::array values{1.0F, 3e9F, -3e9F, 2147483520.0F, 2147483648.0F};
  std::array<int32_t, values.size()> narrow;
  std::array<int64_t, values.size()> wide;
  std::array<uint16_t, values.size()> positions;
  EXPECT_EQ(
    (alp::Encode<int64_t, float>(values, {}, wide.data(), positions.data())
       .exceptions),
    0);
  const auto encoded =
    alp::Encode<int32_t, float>(values, {}, narrow.data(), positions.data());
  ASSERT_EQ(encoded.exceptions, 3);
  EXPECT_EQ(encoded.substitute, 1);
  EXPECT_EQ(positions[0], 1);
  EXPECT_EQ(positions[1], 2);
  EXPECT_EQ(positions[2], 4);
  EXPECT_EQ(narrow, (std::array{1, 1, 1, 2147483520, 1}));
}

TEST(AlpAlgorithmTest, EveryIntegerOfAFloatingPointTypeEncodes) {
  const auto check = []<typename T>() {
    constexpr auto kLast = int64_t{1} << std::numeric_limits<T>::digits;
    std::vector<T> values;
    for (int64_t power = 1; power <= kLast; power *= 2) {
      for (const int64_t integer : {power - 1, power, power + 1}) {
        if (integer <= kLast) {
          values.push_back(static_cast<T>(integer));
          values.push_back(static_cast<T>(integer ? -integer : 0));
        }
      }
    }
    std::vector<int64_t> integers(values.size());
    std::vector<uint16_t> positions(values.size());
    const auto encoded =
      alp::Encode<int64_t, T>(values, {}, integers.data(), positions.data());
    EXPECT_EQ(encoded.exceptions, 0)
      << 8 * sizeof(T) << " bits, the first is " << values[positions[0]];
    EXPECT_TRUE(absl::c_equal(integers, values));
  };
  check.operator()<float>();
  check.operator()<double>();
}

TEST(AlpAlgorithmTest, ValuesWithoutIntegersAreAllExceptions) {
  const std::array values{std::numeric_limits<double>::quiet_NaN(), -0.0};
  std::array<int64_t, values.size()> integers;
  std::array<uint16_t, values.size()> positions;
  const auto encoded =
    alp::Encode<int64_t, double>(values, {}, integers.data(), positions.data());
  EXPECT_EQ(encoded.exceptions, values.size());
  EXPECT_EQ(integers, (std::array<int64_t, 2>{}));
  EXPECT_EQ(alp::FrameOf<int64_t>(integers).bits, 0);
}

TEST(AlpAlgorithmTest, ExceptionsOutsideTheVectorAreRefused) {
  std::array<double, 3> values{};
  const std::array<uint16_t, 2> positions{2, 3};
  const std::array exceptions{1.5, 2.5};
  const auto patch = [&](size_t count) {
    return alp::PatchExceptions<double>(
      reinterpret_cast<const uint8_t*>(positions.data()),
      reinterpret_cast<const uint8_t*>(exceptions.data()), count, values);
  };
  EXPECT_TRUE(patch(1));
  EXPECT_EQ(values, (std::array{0.0, 0.0, 1.5}));
  EXPECT_FALSE(patch(2));
}

template<typename T, typename Offset>
void CheckDecoder(bitpack::BlockLevel level) {
  constexpr unsigned kMaxBits = 8 * sizeof(Offset);
  constexpr size_t kMaxCount = 70;
  constexpr alp::Exponents kExponents{.exponent = 7, .factor = 5};
  std::mt19937_64 rng{sizeof(T) + sizeof(Offset)};
  for (unsigned bits = 0; bits <= kMaxBits; ++bits) {
    const uint64_t most = bits == 0 ? 0 : ~uint64_t{0} >> (64 - bits);
    std::vector<int64_t> bases{0, -1, static_cast<int64_t>(rng()) >> 1};
    for (const unsigned edge : {31, 51, 63}) {
      const uint64_t half = uint64_t{1} << edge;
      for (const uint64_t off : {-1, 0, 1}) {
        bases.push_back(static_cast<int64_t>(-half + off));
        bases.push_back(static_cast<int64_t>(half - 1 - most + off));
      }
    }
    for (const auto base : bases) {
      SCOPED_TRACE(testing::Message() << "width " << bits << ", base " << base);
      const alp::Decoder<T, Offset> decoder{level, kExponents, base, bits};
      std::vector<Offset> integers(kMaxCount);
      std::vector<T> expected(kMaxCount);
      for (size_t i = 0; i != kMaxCount; ++i) {
        const uint64_t offset = i % 9 == 0   ? most
                                : i % 9 == 1 ? 0
                                             : rng() & most;
        integers[i] = static_cast<Offset>(decoder.Base() + offset);
        expected[i] = alp::DecodeValue<T>(
          static_cast<int64_t>(static_cast<uint64_t>(base) + offset),
          kExponents);
      }
      for (const size_t count :
           {size_t{1}, 1 + rng() % (kMaxCount - 1), kMaxCount}) {
        std::vector<T> values(count);
        decoder.Decode(integers.data(), count, values.data());
        ExpectSameBits<T>(values, std::span{expected}.first(count));
        if (testing::Test::HasFatalFailure()) {
          return;
        }
      }
    }
  }
}

TEST(AlpAlgorithmTest, EveryInstructionSetDecodesByTheFormula) {
  for (const auto level :
       {bitpack::BlockLevel::Baseline, bitpack::BlockLevel::Avx512}) {
    if (level > bitpack::BestBlockLevel()) {
      continue;
    }
    SCOPED_TRACE(level == bitpack::BlockLevel::Avx512 ? "avx512" : "baseline");
    CheckDecoder<float, uint32_t>(level);
    CheckDecoder<double, uint32_t>(level);
    CheckDecoder<double, uint64_t>(level);
  }
}

}  // namespace
