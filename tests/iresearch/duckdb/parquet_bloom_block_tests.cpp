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
#include <cstddef>
#include <cstdint>
#include <iresearch/parquet/parquet_bloom_block.hpp>
#include <random>
#include <vector>

#include "tests_shared.hpp"

namespace {

using duckdb::ParquetBloomBlock;
using Words = std::array<uint32_t, 8>;

constexpr Words kSalt{0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU,
                      0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U};

Words FormatMask(uint64_t hash) {
  Words mask{};
  for (size_t i = 0; i != mask.size(); ++i) {
    mask[i] = uint32_t{1} << ((static_cast<uint32_t>(hash) * kSalt[i]) >> 27);
  }
  return mask;
}

bool FormatCheck(const Words& words, uint64_t hash) {
  const auto mask = FormatMask(hash);
  for (size_t i = 0; i != mask.size(); ++i) {
    if ((words[i] & mask[i]) == 0) {
      return false;
    }
  }
  return true;
}

}  // namespace

TEST(parquet_bloom_block_test, blocks_are_the_ones_the_format_defines) {
  std::mt19937_64 rng{42};
  for (size_t values = 1; values <= 64; values *= 2) {
    ParquetBloomBlock block{};
    Words expected{};
    std::vector<uint64_t> inserted;
    for (size_t i = 0; i != values; ++i) {
      const uint64_t hash = rng();
      inserted.push_back(hash);
      block.Insert(hash);
      const auto mask = FormatMask(hash);
      for (size_t word = 0; word != mask.size(); ++word) {
        expected[word] |= mask[word];
        ASSERT_EQ(expected[word], block.words[word]);
      }
    }
    for (const auto hash : inserted) {
      ASSERT_TRUE(block.Check(hash));
    }
    for (size_t i = 0; i != 1000; ++i) {
      const uint64_t hash = rng();
      ASSERT_EQ(FormatCheck(expected, hash), block.Check(hash));
    }
  }
}

TEST(parquet_bloom_block_test, high_half_of_a_hash_picks_its_block) {
  constexpr uint64_t kLow = 0xFFFFFFFF;
  for (const uint64_t blocks : {1, 2, 3, 1024, 4'000'000}) {
    EXPECT_EQ(0, ParquetBloomBlock::IndexOf(kLow, blocks));
    EXPECT_EQ(blocks - 1, ParquetBloomBlock::IndexOf(~uint64_t{0}, blocks));
    EXPECT_EQ(blocks / 2,
              ParquetBloomBlock::IndexOf(uint64_t{0x80000000} << 32, blocks));
  }
}
