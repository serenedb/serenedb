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

#include <algorithm>
#include <bit>
#include <random>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/formats/column/run_window.hpp"
#include "iresearch/utils/bits/words.hpp"

namespace {

constexpr uint32_t kBits = 64;
constexpr uint64_t kRow = 5 * kBits + 7;
constexpr uint64_t kFarEnd = 100000;

bool IsSet(std::span<const uint64_t> bits, uint32_t row) {
  return bits[row / kBits] >> row % kBits & 1;
}

irs::WindowBits RandomBits(std::mt19937_64& rng, double share, uint32_t end) {
  std::bernoulli_distribution set{share};
  irs::WindowBits bits{};
  for (uint32_t row = 0; row != end; ++row) {
    irs::SetBit(bits[row / kBits], row % kBits, set(rng));
  }
  return bits;
}

void CheckKept(irs::RunWindow& window, std::span<const uint32_t> kept,
               const irs::WindowBits& bits, uint32_t room) {
  uint32_t given = 0;
  while (!window.Take(0) && window.Take(room)) {
    const auto count = window.Count();
    ASSERT_LE(count, room);
    ASSERT_LE(given + count, kept.size());
    const auto picked = window.Pick(bits.data());
    for (uint32_t i = 0; i != count; ++i) {
      ASSERT_EQ(IsSet(picked, i), IsSet(bits, kept[given + i])) << i;
    }
    given += count;
    ASSERT_EQ(window.IsGiven(), given == kept.size());
    ASSERT_TRUE(window.IsGiven() || count + kBits > room);
  }
  ASSERT_EQ(given, kept.size());
}

}  // namespace

TEST(RunWindowTest, KeepsTheLastRowOfEachRunLikeAWalkByRow) {
  std::mt19937_64 rng{20261230};
  irs::RunWindow window;
  for (const auto ended : {0.0, 0.0003, 0.02, 0.5, 0.98, 1.0}) {
    for (const uint32_t end :
         {1u, 64u, 65u, 700u, 2048u, 9000u, irs::kWindowRows}) {
      SCOPED_TRACE(testing::Message() << "ends " << ended << ", rows " << end);
      const auto opened = rng() % 2 == 0
                            ? irs::kWindowRows
                            : std::max<uint32_t>(STANDARD_VECTOR_SIZE, end);
      const auto known = RandomBits(rng, ended, opened);
      const auto cut = RandomBits(rng, rng() % 2 == 0 ? 0 : 0.001, end);
      window.Open(kRow, kFarEnd, opened);
      window.AddChanges(known.data());
      window.CutAt(kRow + end);
      window.AddChanges(cut.data());
      window.Close();
      const auto ends = [&](uint32_t row) {
        return IsSet(known, row) || (row < end && IsSet(cut, row));
      };
      std::vector<uint32_t> kept;
      for (uint32_t row = 0; row != end; ++row) {
        if (ends(row) || row + 1 == end) {
          kept.push_back(row);
        }
      }
      auto next = end - 1;
      while (next != opened && !ends(next)) {
        ++next;
      }
      ASSERT_EQ(window.Next(), next == opened ? kFarEnd : kRow + next + 1);
      ASSERT_EQ(window.RunsPay(), 8 * kept.size() <= 5 * end + 8);
      ASSERT_NO_FATAL_FAILURE(
        CheckKept(window, kept, RandomBits(rng, 0.3, opened),
                  rng() % 2 == 0 ? STANDARD_VECTOR_SIZE : kBits));
    }
  }
}
