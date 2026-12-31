////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include <array>
#include <bit>

#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

template<typename T>
void VencodeFromArray(T expected_value, size_t expected_length) {
  ASSERT_EQ(expected_length, duckdb::EncodingUtil::LEB128Size(expected_value));
  irs::byte_type buf[irs::bytes_io<T>::kMaxVSize]{};

  auto* end = buf;
  irs::WriteVarint<T>(expected_value, end);
  ASSERT_EQ(expected_length, std::distance(buf, end));

  const auto* ptr = buf;
  ASSERT_EQ(expected_value, irs::vread<T>(ptr));
  ASSERT_EQ(expected_length,
            std::distance(static_cast<const irs::byte_type*>(buf), ptr));
}

}  // namespace

TEST(store_utils_tests, count_set_bits_of_every_length) {
  std::array<uint8_t, 40> a;
  std::array<uint8_t, 40> b;
  for (size_t i = 0; i < a.size(); ++i) {
    a[i] = static_cast<uint8_t>(i * 37 + 11);
    b[i] = static_cast<uint8_t>(i * 91 + 5);
  }
  uint64_t common = 0;
  uint64_t different = 0;
  for (size_t size = 0; size < a.size(); ++size) {
    const auto count = [&](auto combine) {
      return irs::CountSetBits(size, combine, a.data(), b.data());
    };
    EXPECT_EQ(count([](uint64_t x, uint64_t y) { return x & y; }), common)
      << size;
    EXPECT_EQ(count([](uint64_t x, uint64_t y) { return x ^ y; }), different)
      << size;
    common += std::popcount(static_cast<uint8_t>(a[size] & b[size]));
    different += std::popcount(static_cast<uint8_t>(a[size] ^ b[size]));
  }
}

TEST(store_utils_tests, vint_from_array) {
  VencodeFromArray(UINT32_C(0), 1);
  VencodeFromArray(UINT32_C(1), 1);
  VencodeFromArray(UINT32_C(100), 1);
  VencodeFromArray(UINT32_C(127), 1);
  VencodeFromArray(UINT32_C(128), 2);
  VencodeFromArray(UINT32_C(16383), 2);
  VencodeFromArray(UINT32_C(16384), 3);
  VencodeFromArray(UINT32_C(32000), 3);
  VencodeFromArray(UINT32_C(2097151), 3);
  VencodeFromArray(UINT32_C(2097152), 4);
  VencodeFromArray(UINT32_C(268435455), 4);
  VencodeFromArray(UINT32_C(268435456), 5);
  VencodeFromArray(std::numeric_limits<uint32_t>::max(), 5);
}

TEST(store_utils_tests, vlong_from_array) {
  VencodeFromArray(UINT64_C(0), 1);
  VencodeFromArray(UINT64_C(1), 1);
  VencodeFromArray(UINT64_C(100), 1);
  VencodeFromArray(UINT64_C(127), 1);
  VencodeFromArray(UINT64_C(128), 2);
  VencodeFromArray(UINT64_C(16383), 2);
  VencodeFromArray(UINT64_C(16384), 3);
  VencodeFromArray(UINT64_C(32000), 3);
  VencodeFromArray(UINT64_C(2097151), 3);
  VencodeFromArray(UINT64_C(2097152), 4);
  VencodeFromArray(UINT64_C(268435455), 4);
  VencodeFromArray(UINT64_C(268435456), 5);
  VencodeFromArray(UINT64_C(34359738367), 5);
  VencodeFromArray(UINT64_C(34359738368), 6);
  VencodeFromArray(UINT64_C(4398046511103), 6);
  VencodeFromArray(UINT64_C(4398046511104), 7);
  VencodeFromArray(UINT64_C(72057594037927935), 8);
  VencodeFromArray(UINT64_C(72057594037927936), 9);
  VencodeFromArray(std::numeric_limits<uint64_t>::max(), 10);
}
