////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <vector>

#include "iresearch/utils/sort/ordered_bytes.hpp"

namespace {

using duckdb::Radix;

template<typename T>
void CheckKeys(std::initializer_list<T> values) {
  std::array<uint8_t, sizeof(T)> previous{};
  for (auto it = values.begin(); it != values.end(); ++it) {
    std::array<uint8_t, sizeof(T)> key;
    Radix::EncodeData(key.data(), *it);
    EXPECT_EQ(Radix::DecodeData<T>(key.data()), *it);
    if (it != values.begin()) {
      EXPECT_LT(previous, key);
    }
    previous = key;
  }
}

TEST(OrderedBytesTest, KeysSortInNumericOrder) {
  CheckKeys<int32_t>(
    {-2147483647, -8388608, -32767, -1, 0, 1, 32767, 8388608, 2147483647});
  CheckKeys<int8_t>({-127, -55, -1, 0, 1, 55, 127});
  CheckKeys<int16_t>({-32767, -127, -55, -1, 0, 1, 55, 127, 32767});
  CheckKeys<int64_t>(
    {-9223372036854775807, -72057594037927936, -281474976710656, -1099511627776,
     -2147483647, -8388608, -32767, -1, 0, 1, 32767, 8388608, 2147483647,
     1099511627776, 281474976710656, 72057594037927936, 9223372036854775807});
  CheckKeys<uint8_t>({0, 1, 55, 127, 200, 250});
  CheckKeys<uint16_t>({0, 1, 55, 127, 32767, 40000, 60000});
  CheckKeys<uint32_t>(
    {0, 1, 32767, 8388608, 2147483647, 3047483647, 4047483647});
  CheckKeys<uint64_t>({0, 1, 32767, 8388608, 2147483647, 1099511627776,
                       281474976710656, 72057594037927936});
  CheckKeys<double>({0, 0.1, 488566, 1163404482});
}

template<typename T, typename Encode, typename Decode>
void CheckFloatingKeys(T start, Encode encode, Decode decode) {
  std::vector<T> values{0};
  for (auto value = start; std::isfinite(value); value *= 2) {
    values.push_back(value);
    values.push_back(-value);
  }
  std::ranges::sort(values);
  for (size_t i = 0; i < values.size(); ++i) {
    const auto key = encode(values[i]);
    EXPECT_EQ(decode(key), values[i]);
    if (i > 0) {
      EXPECT_LT(encode(values[i - 1]), key);
    }
  }
  EXPECT_EQ(encode(T{0}), encode(-T{0}));
  EXPECT_GT(encode(std::numeric_limits<T>::quiet_NaN()),
            encode(std::numeric_limits<T>::infinity()));
}

TEST(OrderedBytesTest, FloatingPointKeysKeepExponentOrder) {
  CheckFloatingKeys(0.00001f, Radix::EncodeFloat, Radix::DecodeFloat);
  CheckFloatingKeys(0.0000001, Radix::EncodeDouble, Radix::DecodeDouble);
}

}  // namespace
