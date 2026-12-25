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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iresearch/common/types/hash.hpp>
#include <iresearch/utils/blocked_bloom.hpp>
#include <span>
#include <thread>
#include <vector>

#include "tests_shared.hpp"

namespace {

namespace bloom = irs::bloom;

using Blocks = std::vector<uint64_t>;

std::vector<uint64_t> Hashes(uint64_t first, size_t count) {
  std::vector<uint64_t> hashes(count);
  for (size_t i = 0; i != count; ++i) {
    hashes[i] = duckdb::Hash<uint64_t>(first + i);
  }
  return hashes;
}

Blocks Build(size_t size, std::span<const uint64_t> hashes) {
  Blocks blocks(size);
  bloom::Insert(blocks, hashes.data(), nullptr, hashes.size());
  return blocks;
}

std::vector<uint32_t> Lookup(const Blocks& blocks,
                             std::span<const uint64_t> hashes,
                             const uint32_t* rows, size_t count) {
  std::vector<uint32_t> found(count);
  found.resize(bloom::Lookup(blocks, hashes.data(), rows, count, found.data()));
  return found;
}

double PassedShare(const Blocks& blocks, std::span<const uint64_t> hashes) {
  return static_cast<double>(
           Lookup(blocks, hashes, nullptr, hashes.size()).size()) /
         static_cast<double>(hashes.size());
}

TEST(blocked_bloom_test, grows_while_it_stays_in_the_same_cache) {
  EXPECT_EQ(24, bloom::BitsPerKey(1));
  EXPECT_EQ(24, bloom::BitsPerKey(300'000));
  EXPECT_EQ(16, bloom::BitsPerKey(500'000));
  EXPECT_EQ(12, bloom::BitsPerKey(600'000));
  EXPECT_EQ(24, bloom::BitsPerKey(5'000'000));
  EXPECT_EQ(16, bloom::BitsPerKey(15'000'000));
  EXPECT_EQ(12, bloom::BitsPerKey(20'000'000));
  EXPECT_EQ(24, bloom::BitsPerKey(100'000'000));
}

TEST(blocked_bloom_test, sizes_can_be_halved_down_to_the_smallest) {
  for (const size_t keys :
       {size_t{0}, size_t{1}, size_t{170}, size_t{1'000}, size_t{123'456},
        size_t{600'000}, size_t{7'654'321}, size_t{900'000'000}, ~size_t{0}}) {
    auto blocks = bloom::BlocksFor(keys);
    EXPECT_GE(blocks, bloom::kMinBlocks);
    EXPECT_LE(blocks, bloom::kMaxBlocks);
    if (blocks != bloom::kMaxBlocks) {
      EXPECT_GE(blocks * bloom::kBlockBits, keys * 12);
      EXPECT_LE(static_cast<double>(blocks),
                1.02 * std::max<double>(
                         static_cast<double>(keys) *
                             static_cast<double>(bloom::BitsPerKey(keys)) / 64 +
                           1,
                         bloom::kMinBlocks));
    }
    while (blocks >= 2 * bloom::kMinBlocks) {
      ASSERT_EQ(0, blocks % 2) << keys;
      blocks /= 2;
    }
  }
  EXPECT_EQ(bloom::kMinBlocks, bloom::BlocksWithin(0));
  EXPECT_EQ(bloom::kMinBlocks, bloom::BlocksWithin(1'000));
  for (const size_t bytes : {4'096, 100'000, 12'345'678}) {
    const auto blocks = bloom::BlocksWithin(bytes);
    EXPECT_LE(blocks * sizeof(uint64_t), bytes);
    EXPECT_GE(blocks * sizeof(uint64_t), bytes * 98 / 100);
  }
}

TEST(blocked_bloom_test, finds_every_key_and_few_others) {
  for (const size_t keys : {1, 7, 8, 100, 1'000, 50'000, 550'000}) {
    const auto hashes = Hashes(0, keys);
    const auto blocks = Build(bloom::BlocksFor(keys), hashes);
    std::vector<uint32_t> all(keys);
    absl::c_iota(all, 0);
    EXPECT_EQ(all, Lookup(blocks, hashes, nullptr, keys)) << keys;

    const auto others = Hashes(1'000'000'000, 200'000);
    EXPECT_LT(PassedShare(blocks, others), 0.015) << keys;

    std::vector<uint32_t> expected;
    for (uint32_t i = 0; i != 10'007; ++i) {
      if (bloom::Contains(blocks, others[i])) {
        expected.push_back(i);
      }
    }
    EXPECT_EQ(expected, Lookup(blocks, others, nullptr, 10'007)) << keys;
  }
}

TEST(blocked_bloom_test, selections_report_positions_in_the_selection) {
  const auto hashes = Hashes(0, 5'000);
  std::vector<uint32_t> even;
  for (uint32_t i = 0; i < hashes.size(); i += 2) {
    even.push_back(i);
  }
  Blocks blocks(bloom::BlocksFor(even.size()));
  bloom::Insert(blocks, hashes.data(), even.data(), even.size());

  std::vector<uint32_t> positions(even.size());
  absl::c_iota(positions, 0);
  EXPECT_EQ(positions, Lookup(blocks, hashes, even.data(), even.size()));
  EXPECT_LT(PassedShare(blocks, hashes), 0.51);

  std::vector<uint32_t> reversed(hashes.size());
  absl::c_iota(reversed, 0);
  absl::c_reverse(reversed);
  std::vector<uint32_t> expected;
  for (uint32_t i = 0; i != reversed.size(); ++i) {
    if (bloom::Contains(blocks, hashes[reversed[i]])) {
      expected.push_back(i);
    }
  }
  EXPECT_EQ(expected, Lookup(blocks, hashes, reversed.data(), reversed.size()));
}

TEST(blocked_bloom_test, halving_matches_a_smaller_filter) {
  const auto hashes = Hashes(0, 30'000);
  auto blocks = Build(bloom::BlocksFor(1'000'000), hashes);
  while (blocks.size() >= 2 * bloom::kMinBlocks) {
    bloom::Halve(blocks);
    blocks.resize(blocks.size() / 2);
    ASSERT_EQ(Build(blocks.size(), hashes), blocks) << blocks.size();
  }
}

TEST(blocked_bloom_test, counts_the_keys_it_holds) {
  EXPECT_EQ(0, bloom::Density(Blocks(64)));
  for (const size_t keys : {1'000, 100'000, 1'000'000}) {
    const auto hashes = Hashes(0, keys);
    for (const size_t sized_for : {keys, 10 * keys}) {
      const auto blocks = Build(bloom::BlocksFor(sized_for), hashes);
      const auto counted = static_cast<double>(
        bloom::KeysOf(bloom::Density(blocks), blocks.size()));
      EXPECT_NEAR(static_cast<double>(keys), counted,
                  0.05 * static_cast<double>(keys));
    }
  }
  EXPECT_GT(bloom::KeysOf(1, 64), 64 * 100);
}

TEST(blocked_bloom_test, keys_of_one_partition_use_the_whole_filter) {
  constexpr uint64_t kPartition = uint64_t{0xFFF} << 36;
  auto hashes = Hashes(0, 100'000);
  auto others = Hashes(1'000'000, 100'000);
  for (auto* const all : {&hashes, &others}) {
    for (auto& hash : *all) {
      hash = (hash & ~kPartition) | (uint64_t{0x123} << 36);
    }
  }
  const auto blocks = Build(bloom::BlocksFor(hashes.size()), hashes);
  EXPECT_EQ(1, PassedShare(blocks, hashes));
  EXPECT_LT(PassedShare(blocks, others), 0.015);
}

TEST(blocked_bloom_test, threads_insert_into_one_filter) {
  constexpr size_t kThreads = 8;
  const auto hashes = Hashes(0, 200'000);
  Blocks blocks(bloom::BlocksFor(hashes.size()));
  std::vector<std::thread> threads;
  const auto share = hashes.size() / kThreads;
  for (size_t i = 0; i != kThreads; ++i) {
    threads.emplace_back([&, i] {
      bloom::Insert(blocks, hashes.data() + i * share, nullptr, share);
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(Build(blocks.size(), hashes), blocks);
}

}  // namespace
