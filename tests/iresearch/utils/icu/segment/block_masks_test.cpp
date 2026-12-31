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

#include "iresearch/utils/icu/segment/block_masks.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <random>
#include <string>
#include <vector>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/byte_set.hpp"
#include "tests/iresearch/guarded_memory.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

namespace classify = irs::analysis::classify;
using irs::byte_type;
using irs::ByteClassifier;
using irs::ByteSet;

ByteSet EightRowsOfLeads() {
  ByteSet set;
  for (uint32_t high = 0x8; high <= 0xF; ++high) {
    for (uint32_t low = 0; low <= high - 0x8; ++low) {
      set.Add(static_cast<byte_type>(high << 4 | low));
    }
  }
  return set;
}

ByteSet OneLead() {
  ByteSet set;
  set.Add(0xE2);
  return set;
}

template<bool SkipsAscii>
void CheckFinder(const ByteSet& set) {
  const auto classifier = ByteClassifier::Of(set);
  ASSERT_TRUE(classifier);
  std::mt19937 rng{130};
  tests::GuardedMemory memory{256};
  for (size_t size = 0; size <= 130; ++size) {
    SCOPED_TRACE(size);
    auto* const data = memory.Last(size);
    for (const uint32_t rare : {1, 8, 64}) {
      std::vector<size_t> expected;
      for (size_t i = 0; i != size; ++i) {
        data[i] = static_cast<byte_type>(rng() % rare == 0 ? rng() : 'a');
        if (set.Contains(data[i])) {
          expected.push_back(i);
        }
      }
      classify::ByteFinder<SkipsAscii> finder{data, size, *classifier};
      std::vector<size_t> found;
      for (auto at = finder.Next(0); at < size; at = finder.Next(at + 1)) {
        found.push_back(at);
      }
      ASSERT_EQ(expected, found) << "one of " << rare;
    }
  }
}

TEST(BlockMasksTest, FinderVisitsEveryMember) {
  for (const auto& set : {OneLead(), EightRowsOfLeads()}) {
    CheckFinder<true>(set);
    CheckFinder<false>(set);
  }
  auto with_ascii = OneLead();
  with_ascii.Add('.');
  with_ascii.Add('a');
  CheckFinder<false>(with_ascii);
}

TEST(BlockMasksTest, ClassifiesEveryByteInEveryLane) {
  for (const auto& set : {ByteSet{}, OneLead(), EightRowsOfLeads()}) {
    const auto classifier = ByteClassifier::Of(set);
    ASSERT_TRUE(classifier);
    for (size_t first = 0; first != 256; ++first) {
      std::array<byte_type, classify::kClassifyBlock> block;
      uint32_t expected = 0;
      for (size_t i = 0; i != block.size(); ++i) {
        block[i] = static_cast<byte_type>(first + i);
        expected |= uint32_t{set.Contains(block[i])} << i;
      }
      ASSERT_EQ(expected, classify::ClassifyInSetBlock(
                            classify::Load(block.data()), *classifier))
        << first;
    }
  }
}

TEST(BlockMasksTest, FindsALeadInAnInlinedText) {
  const auto set = EightRowsOfLeads();
  const auto leads = ByteClassifier::Of(set);
  ASSERT_TRUE(leads);
  for (size_t size = 0; size <= duckdb::string_t::INLINE_LENGTH; ++size) {
    std::string text(size, 'a');
    EXPECT_FALSE(classify::HasLead(duckdb::string_t{text}, *leads));
    for (auto& character : text) {
      for (uint32_t b = 0; b != 256; ++b) {
        character = static_cast<char>(b);
        ASSERT_EQ(set.Contains(static_cast<byte_type>(b)),
                  classify::HasLead(duckdb::string_t{text}, *leads))
          << size << " bytes, " << b;
      }
      character = 'a';
    }
  }
}

}  // namespace
