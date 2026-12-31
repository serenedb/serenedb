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

bool IsSet(std::span<const uint64_t> bits, uint32_t row) {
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
               const irs::WindowBits& bits, uint32_t room) {
  static const auto kNumbers = BitsOfRowNumbers();
  const auto& kept = expected.kept;
  ASSERT_EQ(window.Next(), expected.next);
  uint32_t given = 0;
  while (!window.Take(0) && window.Take(room)) {
    const auto count = window.Count();
    ASSERT_LE(count, room);
    ASSERT_LE(given + count, kept.size());
    std::vector<uint32_t> rows(count);
    for (size_t bit = 0; bit != kNumbers.size(); ++bit) {
      const auto picked = window.Pick(kNumbers[bit].data());
      for (uint32_t i = 0; i != count; ++i) {
        rows[i] |= uint32_t{IsSet(picked, i)} << bit;
      }
    }
    const auto picked = window.Pick(bits.data());
    for (uint32_t i = 0; i != count; ++i) {
      ASSERT_EQ(rows[i], kept[given + i]) << i;
      ASSERT_EQ(IsSet(picked, i), IsSet(bits, rows[i])) << i;
    }
    const auto chosen = window.Rows();
    ASSERT_EQ(chosen.count, count);
    const auto first = window.Taken(bits) - bits.data();
    ASSERT_EQ(chosen.listed.size(), chosen.listed.empty() ? 0 : count);
    for (size_t i = 0; i != chosen.listed.size(); ++i) {
      ASSERT_EQ(first * kBits + chosen.listed[i], kept[given + i]) << i;
    }
    auto row = kept.begin() + given;
    for (size_t word = 0; word != chosen.mask.size(); ++word) {
      irs::ForEachSetBit(chosen.mask[word], [&](uint32_t bit) {
        EXPECT_EQ((first + word) * kBits + bit, *row++);
      });
    }
    ASSERT_EQ(row - kept.begin(), given + count);
    given += count;
    if (given != kept.size()) {
      ASSERT_GT(count + kBits, room);
      ASSERT_FALSE(window.IsGiven());
    }
  }
  ASSERT_EQ(given, kept.size());
  ASSERT_TRUE(window.IsGiven());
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
              window.AddChanges(first_ends.data());
            }
            window.CutAt(kBegin + end);
            if (rng() % 2 == 0 || ends != first_ends) {
              window.AddChanges(later_ends.data());
            }
          };
          ASSERT_NO_FATAL_FAILURE(open());
          irs::RunWork work{.rows = end - first};
          window.Keep(lives.data(), work);
          const auto each = KeepByRow(ends, nullptr, first, end, opened);
          const auto live_runs = KeepByRow(ends, &lives, first, end, opened);
          uint64_t live_rows = 0;
          for (auto row = first; row != end; ++row) {
            live_rows += IsSet(lives, row);
          }
          const auto kept = live_runs.kept.size();
          ASSERT_EQ(work.kept, kept);
          ASSERT_EQ(work.changes, each.kept.size());
          if (end % kBits == 0) {
            ASSERT_EQ(work.live, live_rows);
          }
          ASSERT_NO_FATAL_FAILURE(CheckKept(window, live_runs, bits, room));
          ASSERT_NO_FATAL_FAILURE(open());
          window.Keep(nullptr, work);
          ASSERT_EQ(work.Pays(), 8 * each.kept.size() <= 5 * (end - first) + 8);
          ASSERT_NO_FATAL_FAILURE(CheckKept(window, each, bits, room));
        }
      }
    }
  }
}
