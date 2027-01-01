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

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <random>
#include <span>
#include <vector>

#include "iresearch/utils/encoding/lane_bits.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"

namespace {

using namespace irs;
using namespace irs::encoding;

constexpr size_t kMostRows = 1024;

template<typename Word>
void RoundTrips(std::span<const uint8_t> widths) {
  std::mt19937_64 gen{widths.size() * sizeof(Word) + widths.front()};
  std::array<uint8_t, 16> table{};
  std::copy(widths.begin(), widths.end(), table.begin());
  for (const size_t count : {size_t{1}, size_t{7}, size_t{32}, size_t{33},
                             size_t{500}, size_t{1023}, kMostRows}) {
    for (const size_t bit : {size_t{0}, size_t{3}, size_t{8}, size_t{15}}) {
      std::vector<uint8_t> ids(count);
      std::vector<Word> values(count);
      size_t bits = bit;
      for (size_t i = 0; i != count; ++i) {
        ids[i] = static_cast<uint8_t>(gen() % widths.size());
        const unsigned width = table[ids[i]];
        values[i] =
          width == 0 ? 0 : static_cast<Word>(gen() & ~0ULL >> (64 - width));
        bits += width;
      }
      const size_t bytes = (bits + 7) / 8;
      constexpr byte_type kBefore = 0x5A;
      constexpr byte_type kBehind = 0xC3;
      std::vector<byte_type> packed(bytes + 64, kBehind);
      const auto held = static_cast<byte_type>(kBefore & ((1U << bit % 8) - 1));
      packed[bit / 8] = held;
      auto room = values;
      room.resize(count + kLaneBytes);
      std::vector<byte_type> out(bytes + 64, 0);
      out[bit / 8] = held;
      PackLanes(room.data(), ids.data(), table.data(), count, out.data(), bit);
      EXPECT_EQ(held, out[bit / 8] & ((1U << bit % 8) - 1));
      std::copy_n(out.data() + bit / 8, bytes - bit / 8,
                  packed.data() + bit / 8);
      for (const size_t wanted : {count, (count + 1) / 2, size_t{1}}) {
        auto read_ids = ids;
        read_ids.resize(count + kLaneBytes);
        std::vector<Word> back(kMostRows + kLaneBytes);
        UnpackLanes(packed.data(), bit, read_ids.data(), table.data(), count,
                    wanted, back.data());
        for (size_t i = 0; i != wanted; ++i) {
          ASSERT_EQ(values[i], back[i])
            << i << " of " << count << ", bit " << bit << ", "
            << 8 * sizeof(Word) << " bits, width " << size_t{table[ids[i]]};
        }
      }
    }
  }
}

template<typename Word>
void EveryKindOfWidths() {
  constexpr uint8_t kBits = 8 * sizeof(Word);
  for (const auto& widths : std::vector<std::vector<uint8_t>>{
         {0},
         {1},
         {kBits},
         {0, kBits},
         {1, 2, 3},
         {0, 0, 0, 5},
         {kBits - 1, kBits, 1},
         {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, kBits},
         {kBits, kBits / 2, 0, kBits / 4, 3, kBits - 1}}) {
    RoundTrips<Word>(widths);
    ASSERT_FALSE(testing::Test::HasFatalFailure());
  }
}

TEST(LaneBitsTest, WordsOf16Bits) { EveryKindOfWidths<uint16_t>(); }

TEST(LaneBitsTest, WordsOf32Bits) { EveryKindOfWidths<uint32_t>(); }

TEST(LaneBitsTest, WordsOf64Bits) { EveryKindOfWidths<uint64_t>(); }

}  // namespace
