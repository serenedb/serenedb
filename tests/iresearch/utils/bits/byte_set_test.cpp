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
#include <random>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/byte_set.hpp"
#include "iresearch/utils/bits/csv_simd.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "tests/iresearch/guarded_memory.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::byte_type;
using irs::ByteClassifier;
using irs::ByteSet;

ByteSet WithRows(std::span<const uint16_t> rows) {
  ByteSet set;
  for (size_t b = 0; b != 256; ++b) {
    if (((rows[(b >> 4) % rows.size()] >> (b & 0x0F)) & 1) != 0) {
      set.Add(static_cast<byte_type>(b));
    }
  }
  return set;
}

std::array<uint16_t, 16> DifferentRows(std::mt19937& rng) {
  std::array<uint16_t, 16> rows;
  for (size_t i = 0; i != rows.size(); ++i) {
    rows[i] = static_cast<uint16_t>((rng() % 0x1000) << 4 | i | (i == 0) << 15);
  }
  return rows;
}

template<size_t Size, typename Mask>
void CheckBlocks(const ByteSet& set, Mask&& mask) {
  for (size_t first = 0; first != 256; ++first) {
    std::array<byte_type, Size> block;
    uint64_t expected = 0;
    for (size_t i = 0; i != Size; ++i) {
      block[i] = static_cast<byte_type>(first + i);
      expected |= uint64_t{set.Contains(block[i])} << i;
    }
    ASSERT_EQ(expected, mask(block.data())) << "first=" << first;
  }
}

void CheckEveryBlockSize(const ByteSet& set) {
  const auto classifier = ByteClassifier::Of(set);
  ASSERT_TRUE(classifier);
  const auto check = [&]<typename Block> {
    CheckBlocks<sizeof(Block)>(set, [&](const byte_type* block) -> uint64_t {
      const auto hits = classifier->Hits(irs::simd::Load<Block>(block));
      return irs::simd::MoveMask(hits != 0);
    });
  };
  check.operator()<irs::simd::U8x16>();
  check.operator()<irs::simd::U8x32>();
  CheckBlocks<duckdb::CSV_BLOCK_BYTES>(set, [&](const byte_type* block) {
    return duckdb::CsvVector(reinterpret_cast<const char*>(block))
      .Classify(*classifier);
  });
}

TEST(ByteSetTest, RangeHoldsItsEnds) {
  constexpr uint32_t kEnds[] = {0,   1,   15,  16,  63,  64,  127,
                                128, 129, 191, 192, 240, 254, 255};
  for (const auto first : kEnds) {
    for (const auto last : kEnds) {
      ByteSet set;
      set.AddRange(static_cast<byte_type>(first), static_cast<byte_type>(last));
      for (uint32_t b = 0; b != 256; ++b) {
        ASSERT_EQ(first <= b && b <= last,
                  set.Contains(static_cast<byte_type>(b)))
          << first << " to " << last << ", " << b;
      }
    }
  }
}

TEST(ByteClassifierTest, IsMadeAtCompileTime) {
  static constexpr auto kClassifier = *ByteClassifier::Of([] {
    ByteSet set;
    set.AddRange(0x80, 0xFF);
    set.Add('.');
    return set;
  }());
  const auto hits = kClassifier.Hits(irs::simd::U8x16{'.', 0x80, 0xFF, 'a'});
  EXPECT_EQ(0b0111, irs::simd::MoveMask(hits != 0));
}

TEST(ByteClassifierTest, FindsOneByteAndAllOthers) {
  CheckEveryBlockSize({});
  for (uint32_t b = 0; b != 256; ++b) {
    SCOPED_TRACE(b);
    ByteSet set;
    set.Add(static_cast<byte_type>(b));
    CheckEveryBlockSize(set);
    if (b % 16 == 0) {
      ByteSet others;
      others.AddRange(0x00, 0xFF);
      others.words[b / 64] ^= uint64_t{1} << (b % 64);
      CheckEveryBlockSize(others);
    }
  }
}

TEST(ByteClassifierTest, TakesEightDifferentRowsWhateverTheirNumber) {
  std::mt19937 rng{8};
  for (size_t round = 0; round != 20; ++round) {
    const auto rows = DifferentRows(rng);
    for (size_t different = 1; different <= rows.size(); ++different) {
      SCOPED_TRACE(different);
      const auto set = WithRows(std::span{rows}.first(different));
      if (different <= ByteClassifier::kMaxGroups) {
        CheckEveryBlockSize(set);
      } else {
        EXPECT_FALSE(ByteClassifier::Of(set));
      }
    }
  }
}

TEST(ByteClassifierTest, EscaperFindsMembersOfSharedRowsAtEveryLength) {
  std::mt19937 rng{130};
  const auto rows = DifferentRows(rng);
  const auto members = WithRows(std::span{rows}.first(8));
  std::string text;
  std::string others;
  for (uint32_t b = 0; b != 256; ++b) {
    (members.Contains(static_cast<byte_type>(b)) ? text : others)
      .push_back(static_cast<char>(b));
  }
  const duckdb::ByteSet set{text};
  tests::GuardedMemory memory{256};
  for (size_t size = 0; size <= 130; ++size) {
    SCOPED_TRACE(size);
    for (char* const data : {memory.First<char>(), memory.First<char>() + 1,
                             memory.Last<char>(size)}) {
      for (size_t i = 0; i != size; ++i) {
        data[i] = others[rng() % others.size()];
      }
      const std::string_view field{data, size};
      ASSERT_FALSE(set.In(field));
      ASSERT_EQ(size, set.Find(field, 0));
      for (size_t at = 0; at != size; ++at) {
        const auto other = data[at];
        data[at] = text[rng() % text.size()];
        ASSERT_TRUE(set.In(field)) << at;
        ASSERT_EQ(at, set.Find(field, 0));
        ASSERT_EQ(at, set.Find(field, at));
        ASSERT_EQ(size, set.Find(field, at + 1));
        data[at] = other;
      }
    }
  }
}

TEST(ByteClassifierTest, EscaperGroupsTheWholeTextAtOnce) {
  std::string text;
  for (uint32_t low = 0; low != 16; ++low) {
    for (uint32_t high = low; high != 16; ++high) {
      text.push_back(static_cast<char>(high << 4 | low));
    }
  }
  for (uint32_t low = 0; low != 16; ++low) {
    for (uint32_t high = 0; high != low; ++high) {
      text.push_back(static_cast<char>(high << 4 | low));
    }
  }
  const duckdb::ByteSet set{text};
  for (const char byte : text) {
    ASSERT_TRUE(set.In(std::string_view{&byte, 1}));
  }
}

}  // namespace
