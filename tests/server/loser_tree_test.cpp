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
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iresearch/index/iterators.hpp>
#include <iresearch/utils/ordering/loser_tree.hpp>
#include <limits>
#include <random>
#include <vector>

namespace {

constexpr uint32_t kFinished = std::numeric_limits<uint32_t>::max();

struct Runs {
  std::vector<std::vector<uint32_t>> values;
  std::vector<size_t> next;

  uint32_t Head(size_t run) const {
    return run >= values.size() || next[run] == values[run].size()
             ? kFinished
             : values[run][next[run]];
  }
  bool operator()(size_t l, size_t r) const {
    const auto left = Head(l);
    const auto right = Head(r);
    return left < right || (left == right && l < r);
  }
};

struct RunsBefore {
  const Runs* runs;

  bool operator()(size_t l, size_t r) const { return (*runs)(l, r); }
};

using Tree = irs::ordering::LoserTree<size_t, RunsBefore>;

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
    Tree tree{count, RunsBefore{&runs}, std::identity{}};
    std::vector<Row> merged;
    while (runs.Head(tree.Winner()) != kFinished) {
      const size_t run = tree.Winner();
      merged.emplace_back(runs.Head(run), run);
      ++runs.next[run];
      tree.Replay(run, run);
    }
    EXPECT_EQ(expected, merged) << count;
  }
}

TEST(LoserTreeTest, TiesAreFoundWithoutMovingAnyRun) {
  std::mt19937 rng{7};
  Runs runs;
  Tree tree{RunsBefore{&runs}};
  for (size_t count = 1; count != 70; ++count) {
    for (const uint32_t distinct : {1U, 3U, 50U}) {
      runs = MakeRuns(count, distinct, rng);
      tree.Build(count, std::identity{});
      while (runs.Head(tree.Winner()) != kFinished) {
        const auto value = runs.Head(tree.Winner());
        std::vector<size_t> expected;
        for (size_t run = 0; run != count; ++run) {
          if (runs.Head(run) == value) {
            expected.push_back(run);
          }
        }
        std::vector<size_t> ties;
        tree.VisitTies(
          std::identity{}, [&](size_t run) { return runs.Head(run) == value; },
          [&](size_t run) { ties.push_back(run); });
        absl::c_sort(ties);
        ASSERT_EQ(expected, ties) << count;
        for (const auto run : ties) {
          ASSERT_EQ(run, tree.Winner()) << count;
          ++runs.next[run];
          tree.Replay(run, run);
        }
      }
    }
  }
}

TEST(LoserTreeTest, RunnerUpIsTheNextRunAfterTheWinner) {
  std::mt19937 rng{3};
  for (size_t count = 2; count != 70; ++count) {
    auto runs = MakeRuns(count, 1000, rng);
    const RunsBefore before{&runs};
    Tree tree{count, before, std::identity{}};
    for (size_t step = 0; step != 100; ++step) {
      const size_t winner = tree.Winner();
      size_t expected = winner == 0 ? 1 : 0;
      for (size_t run = 0; run != count; ++run) {
        if (run != winner && before(run, expected)) {
          expected = run;
        }
      }
      ASSERT_EQ(expected, tree.RunnerUp(winner, count)) << count;
      if (runs.Head(winner) == kFinished) {
        break;
      }
      ++runs.next[winner];
      tree.Replay(winner, winner);
    }
  }
}

TEST(LoserTreeTest, TheScoreCollectorKeepsTheBestScores) {
  std::mt19937 rng{11};
  for (const size_t k : {1, 2, 3, 7, 10, 64, 100}) {
    for (const uint32_t distinct : {2U, 9U, 100000U}) {
      std::vector<irs::ScoreDoc> collected(k);
      std::atomic<irs::score_t> threshold{0};
      irs::LoserScoreCollector collector{threshold, collected};
      std::vector<irs::score_t> scores{0};
      for (irs::doc_id_t doc = 1; doc != 5000; ++doc) {
        scores.push_back(static_cast<irs::score_t>(1 + rng() % distinct));
        collector.Add(scores.back(), doc);
      }
      std::vector<irs::score_t> kept;
      for (const auto& hit : collected) {
        EXPECT_EQ(scores[hit.doc], hit.score);
        kept.push_back(hit.score);
      }
      absl::c_sort(kept, std::greater{});
      absl::c_sort(scores, std::greater{});
      scores.resize(k);
      EXPECT_EQ(scores, kept) << k << " " << distinct;
    }
  }
}

}  // namespace
