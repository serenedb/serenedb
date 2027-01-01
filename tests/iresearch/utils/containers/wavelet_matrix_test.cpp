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
/// Copyright holder is SereneDB GmbH
////////////////////////////////////////////////////////////////////////////////

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <numeric>
#include <random>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/wavelet_matrix.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

TEST(wavelet_matrix_test, ranks_bits_around_line_boundaries) {
  std::mt19937_64 rng{20261220};
  constexpr size_t kSizes[] = {0, 1, 63, 64, 383, 384, 385, 1000, 5000};
  for (const auto size : kSizes) {
    std::vector<bool> reference(size);
    irs::RankBitVector bits{size};
    for (size_t i = 0; i != size; ++i) {
      if (rng() % 3 == 0) {
        reference[i] = true;
        bits.AddToWord(i / 64, uint64_t{1} << (i % 64));
      }
    }
    bits.Finish();
    EXPECT_EQ(bits.Size(), size);
    size_t ones = 0;
    for (size_t i = 0; i != size; ++i) {
      ASSERT_EQ(bits.Rank1(i), ones) << "size " << size << " at " << i;
      ASSERT_EQ(bits.Contains(i), reference[i]) << "size " << size;
      ones += reference[i];
    }
    EXPECT_EQ(bits.Rank1(size), ones);
  }
}

using Ranges = std::array<irs::WaveletMatrix::Range, 3>;

uint64_t Expected(const std::vector<uint32_t>& values, const Ranges& ranges,
                  size_t count, size_t k) {
  std::vector<uint32_t> in_ranges;
  for (size_t r = 0; r != count; ++r) {
    in_ranges.insert(in_ranges.end(), values.begin() + ranges[r].begin,
                     values.begin() + ranges[r].end);
  }
  std::nth_element(in_ranges.begin(), in_ranges.begin() + k, in_ranges.end());
  return in_ranges[k];
}

irs::WaveletMatrix BuildInChunks(std::vector<uint32_t> values, size_t levels,
                                 size_t chunk_lines, std::mt19937_64& rng) {
  const auto size = values.size();
  const auto chunk = irs::RankBitVector::kLineBits * chunk_lines;
  std::vector<uint32_t> scratch(size);
  irs::WaveletMatrix matrix{size, levels};
  std::vector<size_t> order((size + chunk - 1) / chunk);
  std::iota(order.begin(), order.end(), 0);
  std::vector<size_t> zeros(order.size());
  auto* current = values.data();
  auto* next = scratch.data();
  for (size_t level = 0; level != levels; ++level) {
    std::shuffle(order.begin(), order.end(), rng);
    for (const auto c : order) {
      zeros[c] = matrix.CountZeros(level, current, c * chunk,
                                   std::min(size, (c + 1) * chunk));
    }
    size_t total = 0;
    for (auto& z : zeros) {
      total += std::exchange(z, total);
    }
    matrix.SetZeros(level, total);
    std::shuffle(order.begin(), order.end(), rng);
    for (const auto c : order) {
      matrix.Partition(level, current, next, c * chunk,
                       std::min(size, (c + 1) * chunk), zeros[c]);
    }
    std::swap(current, next);
  }
  return matrix;
}

void ExpectSelects(const irs::WaveletMatrix& matrix,
                   const std::vector<uint32_t>& values, std::mt19937_64& rng) {
  EXPECT_EQ(matrix.Size(), values.size());
  if (values.empty()) {
    return;
  }
  for (size_t query = 0; query != 2000; ++query) {
    Ranges ranges;
    const size_t count = 1 + rng() % ranges.size();
    std::vector<size_t> bounds;
    for (size_t b = 0; b != 2 * count; ++b) {
      bounds.push_back(rng() % (values.size() + 1));
    }
    std::sort(bounds.begin(), bounds.end());
    size_t total = 0;
    for (size_t r = 0; r != count; ++r) {
      ranges[r] = {bounds[2 * r], bounds[2 * r + 1]};
      total += ranges[r].end - ranges[r].begin;
    }
    if (!total) {
      continue;
    }
    const uint64_t k = rng() % total;
    const uint64_t other = rng() % total;
    ASSERT_EQ(matrix.Select(ranges, count, k),
              Expected(values, ranges, count, k))
      << "size " << values.size() << " ranges " << count << " k " << k;
    const auto both = matrix.Select(ranges, count, std::array{k, other});
    ASSERT_EQ(both[0], Expected(values, ranges, count, k));
    ASSERT_EQ(both[1], Expected(values, ranges, count, other));
  }
}

void ExpectCounts(const irs::WaveletMatrix& matrix,
                  const std::vector<uint32_t>& values, std::mt19937_64& rng) {
  const uint64_t limit = uint64_t{1} << matrix.Levels();
  for (size_t query = 0; query != 2000; ++query) {
    size_t begin = rng() % (values.size() + 1);
    size_t end = rng() % (values.size() + 1);
    if (begin > end) {
      std::swap(begin, end);
    }
    const uint64_t value = rng() % (limit + 2);
    ASSERT_EQ(matrix.CountLess({begin, end}, value),
              std::count_if(values.begin() + begin, values.begin() + end,
                            [&](uint32_t v) { return v < value; }))
      << "size " << values.size() << " from " << begin << " to " << end
      << " below " << value;
  }
}

void ExpectBuilds(const std::vector<uint32_t>& values, size_t levels,
                  std::mt19937_64& rng) {
  for (const size_t chunk_lines : {1, 3, 100}) {
    const auto matrix = BuildInChunks(values, levels, chunk_lines, rng);
    ExpectSelects(matrix, values, rng);
    ExpectCounts(matrix, values, rng);
  }
}

TEST(wavelet_matrix_test, selects_over_permutations) {
  std::mt19937_64 rng{20261221};
  constexpr size_t kSizes[] = {0, 1, 2, 3, 64, 384, 385, 1000, 4096, 10007};
  for (const auto size : kSizes) {
    std::vector<uint32_t> values(size);
    std::iota(values.begin(), values.end(), 0);
    std::shuffle(values.begin(), values.end(), rng);
    const auto levels = size > 1 ? std::bit_width(size - 1) : 0;
    ExpectBuilds(values, levels, rng);
  }
}

TEST(wavelet_matrix_test, selects_over_sorted_values_with_duplicates) {
  std::mt19937_64 rng{20261222};
  for (const auto levels : {1, 3, 12}) {
    std::vector<uint32_t> values(3000);
    for (auto& value : values) {
      value = static_cast<uint32_t>(rng() % (uint64_t{1} << levels));
    }
    ExpectBuilds(values, levels, rng);
    std::sort(values.begin(), values.end());
    ExpectBuilds(values, levels, rng);
  }
}

}  // namespace
