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

#include "iresearch/utils/encoding/kept_entries.hpp"

#include <cstddef>
#include <cstdint>
#include <random>
#include <vector>

#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::encoding::KeptEntries;

template<typename C>
void CheckMasks(const KeptEntries& kept, const std::vector<bool>& expected,
                std::mt19937& gen) {
  for (const size_t count : {1, 63, 64, 65, 100, 1000, 1024}) {
    std::vector<C> codes(count);
    for (auto& code : codes) {
      code = static_cast<C>(gen() % expected.size());
    }
    std::vector<uint64_t> mask(count / 64 + 1);
    kept.Mask(codes.data(), count, mask.data());
    for (size_t i = 0; i != count; ++i) {
      ASSERT_EQ(expected[codes[i]], (mask[i / 64] >> i % 64 & 1) != 0)
        << "row " << i << " of " << count << ", entry " << size_t{codes[i]};
    }
    for (size_t i = count; i % 64 != 0; ++i) {
      ASSERT_EQ(0, mask[i / 64] >> i % 64 & 1) << "behind the rows";
    }
  }
}

void Check(const std::vector<bool>& expected, std::mt19937& gen) {
  std::vector<uint64_t> bits(expected.size() / 64 + 1);
  size_t count = 0;
  for (size_t entry = 0; entry != expected.size(); ++entry) {
    bits[entry / 64] |= uint64_t{expected[entry]} << entry % 64;
    count += expected[entry] ? 1 : 0;
  }
  KeptEntries kept;
  ASSERT_FALSE(kept.Known());
  kept.Set(std::move(bits), expected.size());
  ASSERT_TRUE(kept.Known());
  ASSERT_EQ(count == 0, kept.None());
  ASSERT_EQ(count == expected.size(), kept.Every());
  for (size_t entry = 0; entry != expected.size(); ++entry) {
    ASSERT_EQ(expected[entry], kept.Keeps(entry)) << "entry " << entry;
  }
  if (expected.size() <= 256) {
    ASSERT_NO_FATAL_FAILURE(CheckMasks<uint8_t>(kept, expected, gen));
  }
  ASSERT_NO_FATAL_FAILURE(CheckMasks<uint16_t>(kept, expected, gen));
  ASSERT_NO_FATAL_FAILURE(CheckMasks<uint32_t>(kept, expected, gen));
}

TEST(KeptEntriesTest, MasksOfAnySetMatchItsEntries) {
  std::mt19937 gen{41};
  for (const size_t size : {1, 7, 63, 64, 65, 127, 128, 129, 256, 5000}) {
    SCOPED_TRACE(testing::Message() << size << " entries");
    for (const unsigned of_eight : {0, 1, 4, 7, 8}) {
      std::vector<bool> some(size);
      for (size_t entry = 0; entry != size; ++entry) {
        some[entry] = gen() % 8 < of_eight;
      }
      ASSERT_NO_FATAL_FAILURE(Check(some, gen));
    }
    std::vector<bool> range(size);
    for (size_t entry = size / 3; entry <= size / 2; ++entry) {
      range[entry] = true;
    }
    ASSERT_NO_FATAL_FAILURE(Check(range, gen));
  }
}

TEST(KeptEntriesTest, ARangeKeepsItsEntriesOnly) {
  std::mt19937 gen{42};
  std::vector<bool> expected(3000);
  for (size_t entry = 40; entry != 2100; ++entry) {
    expected[entry] = true;
  }
  KeptEntries kept;
  kept.SetRange(40, 2060, expected.size());
  ASSERT_NO_FATAL_FAILURE(CheckMasks<uint32_t>(kept, expected, gen));
  kept.SetRange(0, 0, expected.size());
  ASSERT_TRUE(kept.None());
}

}  // namespace
