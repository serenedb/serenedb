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

#include <cstdint>
#include <cstring>
#include <random>
#include <vector>

#include "server/formats/parquet/statistics.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

constexpr uint32_t kSalt[8] = {0x47b6137bU, 0x44974d91U, 0x8824ad5bU,
                               0xa2b7289dU, 0x705495c7U, 0x2df1424bU,
                               0x9efc4947U, 0x5c6bfb31U};

TEST(parquet_bloom_filter_test, every_value_sets_one_bit_in_each_word) {
  std::mt19937_64 rng{42};
  for (const duckdb::idx_t entries : {1, 100, 20000}) {
    duckdb::ParquetBloomFilter filter(entries, 0.01);
    const auto& data = *filter.Get();
    const auto blocks = data.len / 32;
    std::vector<uint32_t> expected(blocks * 8);
    std::vector<uint64_t> hashes(entries);
    absl::c_generate(hashes, [&] { return rng(); });
    for (const auto hash : hashes) {
      filter.FilterInsert(hash);
      const auto block = ((hash >> 32) * blocks) >> 32;
      for (size_t i = 0; i != 8; ++i) {
        expected[block * 8 + i] |=
          uint32_t{1} << ((static_cast<uint32_t>(hash) * kSalt[i]) >> 27);
      }
    }
    ASSERT_EQ(0, std::memcmp(expected.data(), data.ptr, data.len));
    for (const auto hash : hashes) {
      ASSERT_TRUE(filter.FilterCheck(hash));
    }
    size_t found = 0;
    for (size_t i = 0; i != 10000; ++i) {
      const auto hash = rng();
      const auto block = ((hash >> 32) * blocks) >> 32;
      bool all = true;
      for (size_t word = 0; word != 8; ++word) {
        all &= (expected[block * 8 + word] >>
                  ((static_cast<uint32_t>(hash) * kSalt[word]) >> 27) &
                1) != 0;
      }
      ASSERT_EQ(all, filter.FilterCheck(hash));
      found += all;
    }
    ASSERT_LT(found, 300);
  }
}

}  // namespace
