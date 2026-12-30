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
constexpr uint64_t kBegin = 5 * kBits;
constexpr uint64_t kFarEnd = 100000;
constexpr double kShares[] = {0, 0.0003, 0.02, 0.5, 0.98, 1};

bool IsSet(const irs::WindowBits& bits, uint32_t row) {
  return bits[row / kBits] >> row % kBits & 1;
}

irs::WindowBits RandomBits(std::mt19937_64& rng, double share) {
  std::bernoulli_distribution set{share};
  irs::WindowBits bits{};
  for (uint32_t row = 0; row != irs::kWindowRows; ++row) {
    irs::SetBit(bits[row / kBits], row % kBits, set(rng));
  }
  return bits;
}

struct Expected {
  std::vector<uint32_t> kept;
  uint64_t next = 0;
};

Expected KeepByRow(const irs::WindowBits& ends, const irs::WindowBits* live,
                   uint32_t first, uint32_t end, uint32_t opened) {
  Expected expected;
  bool given = false;
  for (auto row = first; row != end; ++row) {
    given |= !live || IsSet(*live, row);
    if (!IsSet(ends, row) && row + 1 != end) {
      continue;
    }
    if (given) {
      expected.kept.push_back(row);
    }
    given &= row + 1 == end;
  }
  auto next = end;
  if (given) {
    for (--next; next != opened && !IsSet(ends, next);) {
      ++next;
    }
    ++next;
  }
  expected.next = next <= opened ? kBegin + next : uint64_t{kFarEnd};
  return expected;
}

std::vector<irs::WindowBits> BitsOfRowNumbers() {
  std::vector<irs::WindowBits> bits(std::bit_width(irs::kWindowRows - 1));
  for (uint32_t row = 0; row != irs::kWindowRows; ++row) {
    for (size_t bit = 0; bit != bits.size(); ++bit) {
      irs::SetBit(bits[bit][row / kBits], row % kBits, row >> bit & 1);
    }
  }
  return bits;
}

void CheckKept(irs::RunWindow& window, const Expected& expected,
               const std::vector<uint32_t>& ends, const irs::WindowBits& bits,
               uint32_t room) {
  static const auto kNumbers = BitsOfRowNumbers();
  const auto& kept = expected.kept;
  ASSERT_EQ(window.Next(), expected.next);
  uint32_t given = 0;
  uint32_t ended = 0;
  while (!window.Take(0) && window.Take(room)) {
    const auto count = window.Count();
    ASSERT_LE(count, room);
    ASSERT_LE(given + count, kept.size());
    std::vector<uint32_t> rows(count);
    for (size_t bit = 0; bit != kNumbers.size(); ++bit) {
      const auto picked = window.Pick(kNumbers[bit].data());
      for (uint32_t i = 0; i != count; ++i) {
        rows[i] |= uint32_t{picked[i]} << bit;
      }
    }
    const auto picked = window.Pick(bits.data());
    uint32_t set = 0;
    for (uint32_t i = 0; i != count; ++i) {
      ASSERT_EQ(rows[i], kept[given + i]) << i;
      ASSERT_EQ(picked[i], IsSet(bits, rows[i])) << i;
      set += picked[i];
    }
    ASSERT_EQ(picked.count, set);
    irs::codecs::PickedRuns words;
    ASSERT_EQ(window.EndsBefore(bits.data()), ended);
    window.PickWords(bits.data(), words);
    for (size_t word = 0; word != words.ends.size(); ++word) {
      ASSERT_EQ(words.kept[word] & ~words.ends[word], 0);
      ended += std::popcount(words.ended[word] & words.ends[word]);
    }
    given += count;
    if (given != kept.size()) {
      ASSERT_GT(count + kBits, room);
      ASSERT_FALSE(window.IsGiven());
    }
  }
  ASSERT_EQ(given, kept.size());
  ASSERT_TRUE(window.IsGiven());
  if (given != 0) {
    ASSERT_EQ(ended, std::ranges::count_if(
                       ends, [&](uint32_t row) { return IsSet(bits, row); }));
  }
}

}  // namespace

TEST(RunWindowTest, KeepsOneRowOfEachRunLikeAWalkByRow) {
  std::mt19937_64 rng{20261230};
  irs::RunWindow window;
  for (const auto ended : kShares) {
    for (const auto live : kShares) {
      for (const uint32_t first : {0u, 1u, 63u}) {
        for (const uint32_t end :
             {64u, 65u, 700u, 2048u, 9000u, irs::kWindowRows}) {
          SCOPED_TRACE(testing::Message()
                       << "ends " << ended << ", live " << live << ", rows "
                       << first << " to " << end);
          const auto first_ends = RandomBits(rng, ended);
          auto later_ends = RandomBits(rng, rng() % 2 == 0 ? 0 : 0.001);
          auto ends = first_ends;
          for (auto row = end; row != irs::kWindowRows; ++row) {
            irs::UnsetBit(later_ends[row / kBits], row % kBits);
          }
          for (size_t word = 0; word != ends.size(); ++word) {
            ends[word] |= later_ends[word];
          }
          const auto lives = RandomBits(rng, live);
          const auto bits = RandomBits(rng, 0.3);
          const uint32_t room = rng() % 2 == 0 ? STANDARD_VECTOR_SIZE : 64;
          const auto opened =
            rng() % 2 == 0
              ? irs::kWindowRows
              : std::max<uint32_t>(STANDARD_VECTOR_SIZE,
                                   (end + kBits - 1) / kBits * kBits);
          const auto open = [&] {
            window.Open(kBegin + first, kFarEnd, opened);
            ASSERT_EQ(window.Begin(), kBegin);
            if (ended != 0) {
              window.AddEnds(first_ends.data());
            }
            window.CutAt(kBegin + end);
            if (rng() % 2 == 0 || ends != first_ends) {
              window.AddEnds(later_ends.data());
            }
          };
          ASSERT_NO_FATAL_FAILURE(open());
          window.Keep(lives.data());
          const auto each = KeepByRow(ends, nullptr, first, end, opened);
          const auto live_runs = KeepByRow(ends, &lives, first, end, opened);
          const bool all_live = live_runs.kept.size() == each.kept.size();
          ASSERT_EQ(window.KeepsEachRun(), all_live);
          ASSERT_NO_FATAL_FAILURE(
            CheckKept(window, live_runs, each.kept, bits, room));
          ASSERT_NO_FATAL_FAILURE(open());
          window.Keep();
          ASSERT_TRUE(window.KeepsEachRun());
          ASSERT_NO_FATAL_FAILURE(
            CheckKept(window, each, each.kept, bits, room));
          for (const auto& [until, next] :
               {std::pair{kBegin + first + 1, kBegin + first + 1},
                std::pair{kBegin + 50000, kBegin + 50000},
                std::pair{kFarEnd + 1, kFarEnd}}) {
            ASSERT_NO_FATAL_FAILURE(open());
            window.KeepNone(until);
            ASSERT_NO_FATAL_FAILURE(
              CheckKept(window, {.kept = {}, .next = next}, {}, bits, room));
          }
        }
      }
    }
  }
}
