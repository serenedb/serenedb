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
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iresearch/common/sorting/loser_tree.hpp>
#include <iresearch/index/iterators.hpp>
#include <limits>
#include <random>
#include <vector>

namespace {

constexpr uint32_t kFinished = std::numeric_limits<uint32_t>::max();

struct Runs {
  std::vector<std::vector<uint32_t>> values;
  std::vector<size_t> next;

  uint32_t Head(size_t run) const {
    return next[run] == values[run].size() ? kFinished
                                           : values[run][next[run]];
  }
  bool operator()(size_t l, size_t r) const {
    const auto left = Head(l);
    const auto right = Head(r);
    return left < right || (left == right && l < r);
  }
};

Runs MakeRuns(size_t count, uint32_t distinct, std::mt19937& rng) {
  Runs runs{.next = std::vector<size_t>(count)};
  for (size_t run = 0; run != count; ++run) {
    auto& values = runs.values.emplace_back(rng() % 40);
    for (auto& value : values) {
      value = rng() % distinct;
    }
    absl::c_sort(values);
    values.erase(std::unique(values.begin(), values.end()), values.end());
  }
  return runs;
}

TEST(LoserTreeTest, MergesRunsInOrderAndTiesByRun) {
  std::mt19937 rng{42};
  for (size_t count = 1; count != 70; ++count) {
    auto runs = MakeRuns(count, 30, rng);
    struct Row {
      uint32_t value;
      size_t run;
      auto operator<=>(const Row&) const = default;
    };
    std::vector<Row> expected;
    for (size_t run = 0; run != count; ++run) {
      for (const auto value : runs.values[run]) {
        expected.emplace_back(value, run);
      }
    }
    absl::c_sort(expected);
    duckdb::LoserTree<> tree;
    tree.Build(count, std::identity{}, runs);
    std::vector<Row> merged;
    while (runs.Head(tree.winner) != kFinished) {
      merged.emplace_back(runs.Head(tree.winner), tree.winner);
      ++runs.next[tree.winner];
      tree.Replay(tree.winner, runs);
    }
    EXPECT_EQ(expected, merged) << count;
  }
}

TEST(LoserTreeTest, TiesAreFoundWithoutMovingAnyRun) {
  std::mt19937 rng{7};
  for (size_t count = 1; count != 70; ++count) {
    for (const uint32_t distinct : {1U, 3U, 50U}) {
      auto runs = MakeRuns(count, distinct, rng);
      duckdb::LoserTree<> tree;
      tree.Build(count, std::identity{}, runs);
      while (runs.Head(tree.winner) != kFinished) {
        const auto value = runs.Head(tree.winner);
        std::vector<size_t> expected;
        for (size_t run = 0; run != count; ++run) {
          if (runs.Head(run) == value) {
            expected.push_back(run);
          }
        }
        std::vector<size_t> ties;
        tree.VisitTies([&](size_t run) { return runs.Head(run) == value; },
                       [&](size_t run) { ties.push_back(run); });
        absl::c_sort(ties);
        ASSERT_EQ(expected, ties) << count;
        for (const auto run : ties) {
          ASSERT_EQ(run, tree.winner) << count;
          ++runs.next[run];
          tree.Replay(run, runs);
        }
      }
    }
  }
}

struct ScoreTraits {
  using Node = uint64_t;

  static constexpr bool Keyed() { return true; }
  static constexpr Node None() { return kFinished; }
  static constexpr uint32_t Leaf(Node node) {
    return static_cast<uint32_t>(node);
  }
  static constexpr uint64_t Key(Node node) { return node >> 32 << 32; }
};

TEST(LoserTreeTest, KeyedReplayKeepsTheHitsOfTheScoreCollector) {
  std::mt19937 rng{11};
  for (const size_t k : {1, 2, 3, 7, 10, 64, 100}) {
    for (const uint32_t distinct : {2U, 9U, 100000U}) {
      std::vector<irs::ScoreDoc> collected(k);
      std::atomic<irs::score_t> threshold{0};
      irs::LoserScoreCollector collector{threshold, collected};
      std::vector<irs::ScoreDoc> hits;
      duckdb::LoserTree<ScoreTraits> tree;
      const auto node = [&](size_t leaf) {
        return uint64_t{std::bit_cast<uint32_t>(hits[leaf].score)} << 32 | leaf;
      };
      for (irs::doc_id_t doc = 1; doc != 5000; ++doc) {
        const auto score = static_cast<irs::score_t>(1 + rng() % distinct);
        collector.Add(score, doc);
        if (hits.size() != k) {
          hits.emplace_back(score, doc);
          if (hits.size() == k) {
            tree.Build(k, node, std::less{});
          }
          continue;
        }
        const auto worst = ScoreTraits::Leaf(tree.winner);
        if (score > hits[worst].score) {
          hits[worst] = {score, doc};
          tree.Replay(node(worst), std::less{});
        }
      }
      EXPECT_EQ(collected, hits) << k << " " << distinct;
    }
  }
}

}  // namespace
