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
#include <climits>
#include <iresearch/types.hpp>
#include <iresearch/utils/bit_utils.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <random>
#include <vector>

#include "tests_shared.hpp"

TEST(bit_utils_test, set_check_bit) {
  using namespace irs;

  unsigned v = 3422;

  for (unsigned i = 0; i < sizeof(v) * 8; ++i) {
    EXPECT_EQ(static_cast<bool>((v >> i) & 1), CheckBit(v, i));

    UnsetBit(v, i);
    EXPECT_FALSE(CheckBit(v, i));
  }
  EXPECT_EQ(0, v);

  byte_type b = 76;

  EXPECT_FALSE(CheckBit(b, 0));
  EXPECT_FALSE(CheckBit(b, 1));
  EXPECT_TRUE(CheckBit(b, 2));
  EXPECT_TRUE(CheckBit(b, 3));
  EXPECT_FALSE(CheckBit(b, 4));
  EXPECT_FALSE(CheckBit(b, 5));
  EXPECT_TRUE(CheckBit(b, 6));
  EXPECT_FALSE(CheckBit(b, 7));

  byte_type b_orig = b;
  SetBit(b, 0, !CheckBit(b, 0));
  SetBit(b, 0, !CheckBit(b, 0));
  SetBit(b, 1, !CheckBit(b, 1));
  SetBit(b, 1, !CheckBit(b, 1));
  SetBit(b, 2, !CheckBit(b, 2));
  SetBit(b, 2, !CheckBit(b, 2));
  SetBit(b, 3, !CheckBit(b, 3));
  SetBit(b, 3, !CheckBit(b, 3));
  SetBit(b, 4, !CheckBit(b, 4));
  SetBit(b, 4, !CheckBit(b, 4));
  SetBit(b, 5, !CheckBit(b, 5));
  SetBit(b, 5, !CheckBit(b, 5));
  SetBit(b, 6, !CheckBit(b, 6));
  SetBit(b, 6, !CheckBit(b, 6));
  SetBit(b, 7, !CheckBit(b, 7));
  SetBit(b, 7, !CheckBit(b, 7));
  EXPECT_EQ(b_orig, b);
}

TEST(bit_utils_test, test_unset_bit) {
  // test compile time
  {
    irs::byte_type b = 0x6c;

    EXPECT_FALSE(irs::CheckBit(b, 0));
    EXPECT_FALSE(irs::CheckBit(b, 1));
    EXPECT_TRUE(irs::CheckBit(b, 2));
    EXPECT_TRUE(irs::CheckBit(b, 3));
    EXPECT_FALSE(irs::CheckBit(b, 4));
    EXPECT_TRUE(irs::CheckBit(b, 5));
    EXPECT_TRUE(irs::CheckBit(b, 6));
    EXPECT_FALSE(irs::CheckBit(b, 7));

    irs::UnsetBit(b, 0, true);
    irs::UnsetBit(b, 1, false);
    irs::UnsetBit(b, 2, true);
    irs::UnsetBit(b, 3, false);
    irs::UnsetBit(b, 4, true);
    irs::UnsetBit(b, 5, false);
    irs::UnsetBit(b, 6, true);
    irs::UnsetBit(b, 7, false);

    EXPECT_FALSE(irs::CheckBit(b, 0));
    EXPECT_FALSE(irs::CheckBit(b, 1));
    EXPECT_FALSE(irs::CheckBit(b, 2));
    EXPECT_TRUE(irs::CheckBit(b, 3));
    EXPECT_FALSE(irs::CheckBit(b, 4));
    EXPECT_TRUE(irs::CheckBit(b, 5));
    EXPECT_FALSE(irs::CheckBit(b, 6));
    EXPECT_FALSE(irs::CheckBit(b, 7));
  }

  // test runtime
  {
    irs::byte_type b = 0x6c;

    EXPECT_FALSE(irs::CheckBit(b, 0));
    EXPECT_FALSE(irs::CheckBit(b, 1));
    EXPECT_TRUE(irs::CheckBit(b, 2));
    EXPECT_TRUE(irs::CheckBit(b, 3));
    EXPECT_FALSE(irs::CheckBit(b, 4));
    EXPECT_TRUE(irs::CheckBit(b, 5));
    EXPECT_TRUE(irs::CheckBit(b, 6));
    EXPECT_FALSE(irs::CheckBit(b, 7));

    irs::UnsetBit(b, 0, true);
    irs::UnsetBit(b, 1, false);
    irs::UnsetBit(b, 2, true);
    irs::UnsetBit(b, 3, false);
    irs::UnsetBit(b, 4, true);
    irs::UnsetBit(b, 5, false);
    irs::UnsetBit(b, 6, true);
    irs::UnsetBit(b, 7, false);

    EXPECT_FALSE(irs::CheckBit(b, 0));
    EXPECT_FALSE(irs::CheckBit(b, 1));
    EXPECT_FALSE(irs::CheckBit(b, 2));
    EXPECT_TRUE(irs::CheckBit(b, 3));
    EXPECT_FALSE(irs::CheckBit(b, 4));
    EXPECT_TRUE(irs::CheckBit(b, 5));
    EXPECT_FALSE(irs::CheckBit(b, 6));
    EXPECT_FALSE(irs::CheckBit(b, 7));
  }
}

TEST(bit_utils_test, select_in_word) {
  std::vector<uint64_t> words{
    ~uint64_t{0},          uint64_t{1},           uint64_t{1} << 63,
    0x8000000100000001ULL, 0xAAAAAAAAAAAAAAAAULL, 0x00000000FFFF0000ULL,
  };
  std::mt19937_64 rng{7};
  for (size_t i = 0; i != 10000; ++i) {
    const uint64_t a = rng();
    const uint64_t b = rng();
    words.push_back(a);
    words.push_back(a & b);
    words.push_back(a & b & rng());
    words.push_back(a | b);
  }
  for (const uint64_t word : words) {
    uint64_t rank = 0;
    for (uint64_t bit = 0; bit != 64; ++bit) {
      if (irs::CheckBit(word, bit)) {
        ASSERT_EQ(bit, irs::SelectInWord(word, rank)) << word << ' ' << rank;
        ++rank;
      }
    }
  }
}

TEST(bit_utils_test, count_shared_bits_of_every_range) {
  constexpr uint32_t kWords = 4;
  constexpr uint32_t kBits = kWords * 64;
  std::array<uint64_t, kWords> lhs;
  std::array<uint64_t, kWords> rhs;
  std::mt19937_64 rng{13};
  for (uint32_t i = 0; i != kWords; ++i) {
    lhs[i] = rng();
    rhs[i] = rng();
  }
  for (uint32_t begin = 0; begin != kBits; ++begin) {
    uint64_t shared = 0;
    for (uint32_t end = begin + 1; end <= kBits; ++end) {
      const auto bit = end - 1;
      shared += irs::CheckBit(lhs[bit / 64] & rhs[bit / 64], bit % 64);
      ASSERT_EQ(shared,
                irs::CountSharedBits(lhs.data(), rhs.data(), begin, end))
        << begin << ' ' << end;
    }
  }
}

TEST(bit_utils_test, materialize_word_lists_set_bits_then_pads) {
  constexpr uint32_t kCanary = 0xDEADBEEF;
  constexpr uint32_t kOffset = 4097;
  constexpr size_t kPad = 8;
  std::vector<uint64_t> words{
    0,
    ~uint64_t{0},
    uint64_t{1},
    uint64_t{1} << 63,
    0x8000000100000001ULL,
    0xAAAAAAAAAAAAAAAAULL,
    0x00000000FFFF0000ULL,
    0xFF00000000000000ULL,
    0x0101010101010101ULL,
  };
  std::mt19937_64 rng{11};
  for (size_t i = 0; i != 10000; ++i) {
    const uint64_t a = rng();
    words.push_back(a);
    words.push_back(a & rng() & rng());
    words.push_back(a | rng() | rng());
  }
  for (const uint64_t word : words) {
    std::vector<uint32_t> buf(64 + irs::doc_limits::kDocsSlack, kCanary);
    const auto count = static_cast<size_t>(
      irs::MaterializeWord(kOffset, word, buf.data()) - buf.data());
    ASSERT_EQ(static_cast<size_t>(std::popcount(word)), count) << word;
    size_t at = 0;
    for (uint32_t bit = 0; bit != 64; ++bit) {
      if (irs::CheckBit(word, bit)) {
        ASSERT_EQ(kOffset + bit, buf[at++]) << word << ' ' << bit;
      }
    }
    for (size_t i = count; i != buf.size(); ++i) {
      const bool padded = word != 0 && i < count + kPad;
      ASSERT_EQ(padded ? kOffset : kCanary, buf[i]) << word << ' ' << i;
    }
  }
}

TEST(bit_utils_test, compress_store_keeps_masked_lanes_in_order) {
  const irs::simd::U32x8 narrow{11, 12, 13, 14, 15, 16, 17, 18};
  for (uint32_t mask = 0; mask != 256; ++mask) {
    std::array<uint32_t, 8> out{};
    ASSERT_EQ(std::popcount(mask),
              irs::CompressStore(out.data(), narrow, mask));
    size_t kept = 0;
    for (uint32_t lane = 0; lane != 8; ++lane) {
      if (irs::CheckBit(mask, lane)) {
        ASSERT_EQ(narrow[lane], out[kept++]) << mask;
      }
    }
  }
  const irs::simd::Vec<uint64_t, 4> wide{
    0x1111111122222222ULL, 0x3333333344444444ULL, 0x5555555566666666ULL,
    0x7777777788888888ULL};
  for (uint32_t mask = 0; mask != 16; ++mask) {
    std::array<uint64_t, 4> out{};
    ASSERT_EQ(std::popcount(mask), irs::CompressStore(out.data(), wide, mask));
    size_t kept = 0;
    for (uint32_t lane = 0; lane != 4; ++lane) {
      if (irs::CheckBit(mask, lane)) {
        ASSERT_EQ(wide[lane], out[kept++]) << mask;
      }
    }
  }
}
