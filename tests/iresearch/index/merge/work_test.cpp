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
#include <atomic>
#include <barrier>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <random>
#include <span>
#include <thread>
#include <tuple>
#include <vector>

#include "iresearch/index/merge/memory.hpp"
#include "iresearch/index/merge/plan.hpp"
#include "iresearch/index/merge/work.hpp"
#include "iresearch/io/buffer/temporary_memory_manager.hpp"
#include "tests/iresearch/index/merge/support/parallel_merge.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::MergeUnit;
using irs::MergeUnitKind;
using tests::merge::AnyUnitFits;
using tests::merge::Fits;
using tests::merge::MergeSession;

std::vector<size_t> StartAll(irs::MergeWork& work) {
  std::vector<size_t> started;
  while (const auto unit = work.Pick(AnyUnitFits)) {
    work.Start(*unit);
    started.push_back(*unit);
  }
  return started;
}

class Units {
 public:
  size_t Add(MergeUnitKind kind, uint64_t cost = 0, uint32_t part = 0,
             uint64_t memory = 0) {
    _units.push_back(
      {.kind = kind, .part = part, .cost = cost, .memory = memory});
    return _units.size() - 1;
  }
  std::span<const MergeUnit> Get() const noexcept { return _units; }

 private:
  std::vector<MergeUnit> _units;
};

TEST(MergeWorkTest, LargestColumnsGoFirstAndPartsInWrittenOrder) {
  Units units;
  const auto small = units.Add(MergeUnitKind::Column, 5);
  const auto large = units.Add(MergeUnitKind::Column, 50);
  const auto middle = units.Add(MergeUnitKind::Column, 20);
  units.Add(MergeUnitKind::ColumnsCommit);
  const auto norms_commit = units.Add(MergeUnitKind::NormsCommit);
  const auto part0 = units.Add(MergeUnitKind::TermPart, 7, 0);
  const auto part1 = units.Add(MergeUnitKind::TermPart, 9, 1);
  const auto part2 = units.Add(MergeUnitKind::TermPart, 9, 2);
  const auto link0 = units.Add(MergeUnitKind::Postings, 1, 0);
  const auto link1 = units.Add(MergeUnitKind::Postings, 1, 1);
  const auto link2 = units.Add(MergeUnitKind::Postings, 1, 2);
  units.Add(MergeUnitKind::Index);
  irs::MergeWork work{units.Get(), false, 1};
  EXPECT_EQ((std::vector<size_t>{large, middle, small, norms_commit}),
            StartAll(work));
  work.Finish(norms_commit);
  EXPECT_EQ((std::vector<size_t>{part0, part1, part2}), StartAll(work));
  work.Finish(part2);
  work.Finish(part1);
  EXPECT_EQ(std::vector<size_t>{}, StartAll(work));
  work.Finish(part0);
  EXPECT_EQ(std::vector<size_t>{link0}, StartAll(work));
  work.Finish(link0);
  EXPECT_EQ(std::vector<size_t>{link1}, StartAll(work));
  work.Finish(link1);
  EXPECT_EQ(std::vector<size_t>{link2}, StartAll(work));
}

TEST(MergeWorkTest, PartsStayCloseToTheOneWrittenNext) {
  Units units;
  const auto column0 = units.Add(MergeUnitKind::Column, 100);
  const auto column1 = units.Add(MergeUnitKind::Column, 90);
  const auto column2 = units.Add(MergeUnitKind::Column, 80);
  units.Add(MergeUnitKind::ColumnsCommit);
  const auto norms_commit = units.Add(MergeUnitKind::NormsCommit);
  std::vector<size_t> parts;
  std::vector<size_t> links;
  for (uint32_t part = 0; part != 5; ++part) {
    parts.push_back(units.Add(MergeUnitKind::TermPart, 500, part));
  }
  for (uint32_t part = 0; part != 5; ++part) {
    links.push_back(units.Add(MergeUnitKind::Postings, 1, part));
  }
  units.Add(MergeUnitKind::Index);
  irs::MergeWork work{units.Get(), false, 2};
  const auto expect_next = [&](size_t unit) {
    EXPECT_EQ(unit, work.Pick(AnyUnitFits));
    work.Start(unit);
  };
  work.Start(norms_commit);
  work.Finish(norms_commit);
  expect_next(parts[0]);
  expect_next(parts[1]);
  expect_next(column0);
  work.Finish(parts[1]);
  expect_next(column1);
  work.Finish(parts[0]);
  expect_next(links[0]);
  expect_next(parts[2]);
  expect_next(column2);
  expect_next(parts[3]);
  work.Finish(links[0]);
  expect_next(links[1]);
  expect_next(parts[4]);
}

TEST(MergeWorkTest, OneCopyRunsFromTheStartBesideTheEncoding) {
  Units units;
  const auto large = units.Add(MergeUnitKind::Column, 50);
  const auto small_copy = units.Add(MergeUnitKind::ColumnCopy, 2);
  const auto middle = units.Add(MergeUnitKind::Column, 30);
  const auto large_copy = units.Add(MergeUnitKind::ColumnCopy, 5);
  const auto small = units.Add(MergeUnitKind::Column, 20);
  units.Add(MergeUnitKind::ColumnsCommit);
  const auto norms_commit = units.Add(MergeUnitKind::NormsCommit);
  units.Add(MergeUnitKind::Postings, 1);
  units.Add(MergeUnitKind::Index);
  {
    irs::MergeWork work{units.Get(), false, 4};
    EXPECT_EQ((std::vector<size_t>{large_copy, large, middle, small, small_copy,
                                   norms_commit}),
              StartAll(work));
  }
  irs::MergeWork work{units.Get(), false, 2};
  EXPECT_EQ(large_copy, work.Pick(AnyUnitFits));
  work.Start(large_copy);
  EXPECT_EQ(large, work.Pick(AnyUnitFits));
  work.Start(large);
  work.Finish(large_copy);
  EXPECT_EQ(small_copy, work.Pick(AnyUnitFits));
  work.Start(small_copy);
  work.Finish(large);
  EXPECT_EQ(middle, work.Pick(AnyUnitFits));
}

TEST(MergeWorkTest, TheLongestTailStartsFirst) {
  for (const bool norms_longer : {true, false}) {
    Units units;
    const uint64_t norm_cost = norms_longer ? 100 : 10;
    const uint64_t column_cost = norms_longer ? 10 : 100;
    const auto norm0 = units.Add(MergeUnitKind::Norms, norm_cost);
    const auto norm1 = units.Add(MergeUnitKind::Norms, norm_cost);
    const auto column0 = units.Add(MergeUnitKind::Column, column_cost);
    const auto column1 = units.Add(MergeUnitKind::Column, column_cost);
    units.Add(MergeUnitKind::ColumnsCommit);
    units.Add(MergeUnitKind::NormsCommit);
    units.Add(MergeUnitKind::Postings, 1);
    units.Add(MergeUnitKind::Index);
    irs::MergeWork work{units.Get(), false, 4};
    const auto started = StartAll(work);
    if (norms_longer) {
      EXPECT_EQ((std::vector<size_t>{norm0, column0, column1}), started);
    } else {
      EXPECT_EQ((std::vector<size_t>{column0, column1, norm0}), started);
    }
    work.Finish(norm0);
    EXPECT_EQ(std::vector<size_t>{norm1}, StartAll(work));
  }
}

TEST(MergeWorkTest, IvfPartsWaitForTheVectorsAndOthersDoNot) {
  for (const bool ivf : {true, false}) {
    Units units;
    const auto column = units.Add(MergeUnitKind::Column, 10);
    const auto columns_commit = units.Add(MergeUnitKind::ColumnsCommit);
    const auto norms_commit = units.Add(MergeUnitKind::NormsCommit);
    const auto ann = units.Add(MergeUnitKind::Ann, 10);
    const auto part0 = units.Add(MergeUnitKind::TermPart, 5, 0);
    const auto part1 = units.Add(MergeUnitKind::TermPart, 5, 1);
    units.Add(MergeUnitKind::Postings, 1, 0);
    units.Add(MergeUnitKind::Postings, 1, 1);
    units.Add(MergeUnitKind::Index);
    irs::MergeWork work{units.Get(), ivf, 2};
    EXPECT_EQ((std::vector<size_t>{column, norms_commit}), StartAll(work))
      << ivf;
    work.Finish(norms_commit);
    if (ivf) {
      EXPECT_EQ(std::vector<size_t>{}, StartAll(work));
      work.Finish(column);
      EXPECT_EQ(std::vector<size_t>{columns_commit}, StartAll(work));
      work.Finish(columns_commit);
      EXPECT_EQ(std::vector<size_t>{ann}, StartAll(work));
      work.Finish(ann);
    } else {
      EXPECT_EQ((std::vector<size_t>{part0, part1}), StartAll(work));
      work.Finish(column);
      EXPECT_EQ(std::vector<size_t>{columns_commit}, StartAll(work));
      work.Finish(columns_commit);
      EXPECT_EQ(std::vector<size_t>{ann}, StartAll(work));
      work.Finish(ann);
      continue;
    }
    EXPECT_EQ((std::vector<size_t>{part0, part1}), StartAll(work));
  }
}

TEST(MergeWorkTest, TheIndexWaitsForEveryOtherUnit) {
  Units units;
  const auto column = units.Add(MergeUnitKind::Column, 10);
  const auto columns_commit = units.Add(MergeUnitKind::ColumnsCommit);
  const auto norms_commit = units.Add(MergeUnitKind::NormsCommit);
  const auto link = units.Add(MergeUnitKind::Postings, 1);
  const auto index = units.Add(MergeUnitKind::Index);
  irs::MergeWork work{units.Get(), false, 1};
  EXPECT_EQ((std::vector<size_t>{column, norms_commit}), StartAll(work));
  work.Finish(norms_commit);
  EXPECT_EQ(std::vector<size_t>{link}, StartAll(work));
  work.Finish(link);
  EXPECT_EQ(std::vector<size_t>{}, StartAll(work));
  work.Finish(column);
  EXPECT_EQ(std::vector<size_t>{columns_commit}, StartAll(work));
  EXPECT_TRUE(work.Running());
  work.Finish(columns_commit);
  EXPECT_FALSE(work.Running());
  EXPECT_FALSE(work.Done());
  EXPECT_EQ(std::vector<size_t>{index}, StartAll(work));
  work.Finish(index);
  EXPECT_TRUE(work.Done());
  EXPECT_FALSE(work.Pick(AnyUnitFits));
}

TEST(MergeWorkTest, AUnitThatDoesNotFitGivesWayToTheNextRankedOne) {
  Units units;
  const auto small = units.Add(MergeUnitKind::Column, 5, 0, 30);
  const auto large = units.Add(MergeUnitKind::Column, 50, 0, 100);
  const auto middle = units.Add(MergeUnitKind::Column, 20, 0, 10);
  const auto columns_commit = units.Add(MergeUnitKind::ColumnsCommit);
  const auto norms_commit = units.Add(MergeUnitKind::NormsCommit);
  const auto part0 = units.Add(MergeUnitKind::TermPart, 9, 0, 100);
  const auto part1 = units.Add(MergeUnitKind::TermPart, 7, 1, 1);
  units.Add(MergeUnitKind::Postings, 1, 0);
  units.Add(MergeUnitKind::Postings, 1, 1);
  units.Add(MergeUnitKind::Index);
  irs::MergeWork work{units.Get(), false, 4};
  const auto under = [&](uint64_t limit) {
    return [&units, limit](size_t unit) {
      return units.Get()[unit].memory <= limit;
    };
  };
  EXPECT_EQ(middle, work.Pick(under(40)));
  work.Start(middle);
  EXPECT_EQ(small, work.Pick(under(40)));
  work.Start(small);
  EXPECT_EQ(norms_commit, work.Pick(under(40)));
  work.Start(norms_commit);
  EXPECT_FALSE(work.Pick(under(40)));
  EXPECT_EQ(large, work.Pick(AnyUnitFits));
  work.Start(large);
  work.Finish(norms_commit);
  EXPECT_EQ(part1, work.Pick(under(40)));
  work.Start(part1);
  EXPECT_FALSE(work.Pick(under(40)));
  EXPECT_EQ(part0, work.Pick(AnyUnitFits));
  work.Start(part0);
  for (const auto unit : {small, middle, large}) {
    EXPECT_FALSE(work.Pick(AnyUnitFits));
    work.Finish(unit);
  }
  EXPECT_EQ(columns_commit, work.Pick(under(0)));
}

TEST(MergeWorkTest, NormsWaitForTheirTurnWhenTheHeadDoesNotFit) {
  Units units;
  const auto norm0 = units.Add(MergeUnitKind::Norms, 10, 0, 100);
  units.Add(MergeUnitKind::Norms, 10, 0, 1);
  const auto columns_commit = units.Add(MergeUnitKind::ColumnsCommit);
  units.Add(MergeUnitKind::NormsCommit);
  units.Add(MergeUnitKind::Postings, 1);
  units.Add(MergeUnitKind::Index);
  irs::MergeWork work{units.Get(), false, 4};
  const auto under = [&](size_t unit) {
    return units.Get()[unit].memory <= 40;
  };
  EXPECT_EQ(columns_commit, work.Pick(under));
  work.Start(columns_commit);
  EXPECT_FALSE(work.Pick(under));
  EXPECT_EQ(norm0, work.Pick(AnyUnitFits));
}

TEST(MergeWorkTest, AmongEqualPrioritiesTheLowerUnitStartsFirst) {
  for (const bool columns_first : {true, false}) {
    Units units;
    const auto first = units.Add(columns_first ? MergeUnitKind::ColumnsCommit
                                               : MergeUnitKind::NormsCommit);
    const auto second = units.Add(columns_first ? MergeUnitKind::NormsCommit
                                                : MergeUnitKind::ColumnsCommit);
    units.Add(MergeUnitKind::Postings);
    units.Add(MergeUnitKind::Index);
    irs::MergeWork work{units.Get(), false, 1};
    EXPECT_EQ((std::vector<size_t>{first, second}), StartAll(work))
      << columns_first;
  }
}

class Rules {
 public:
  Rules(std::span<const MergeUnit> units, bool ivf)
    : _units{units}, _done(units.size()), _running(units.size()), _ivf{ivf} {}

  void Start(size_t unit) { _running[unit] = true; }
  void Finish(size_t unit) {
    _running[unit] = false;
    _done[unit] = true;
  }

  bool Ready(size_t unit) const {
    const auto& work = _units[unit];
    switch (work.kind) {
      case MergeUnitKind::Norms:
        return AllBefore(unit, MergeUnitKind::Norms);
      case MergeUnitKind::Column:
      case MergeUnitKind::ColumnCopy:
        return true;
      case MergeUnitKind::ColumnsCommit:
        return All(MergeUnitKind::Column) && All(MergeUnitKind::ColumnCopy);
      case MergeUnitKind::NormsCommit:
        return All(MergeUnitKind::Norms);
      case MergeUnitKind::Ann:
        return All(MergeUnitKind::ColumnsCommit);
      case MergeUnitKind::TermPart:
        return PostingsOpen();
      case MergeUnitKind::Postings:
        return PostingsOpen() &&
               Each(MergeUnitKind::TermPart,
                    [&](size_t u) {
                      return _units[u].part != work.part || _done[u];
                    }) &&
               Each(MergeUnitKind::Postings, [&](size_t u) {
                 return _units[u].part >= work.part || _done[u];
               });
      case MergeUnitKind::Index:
        for (size_t u = 0; u != _units.size(); ++u) {
          if (u != unit && !_done[u]) {
            return false;
          }
        }
        return true;
    }
    return false;
  }

  bool Waiting(size_t unit) const { return !_running[unit] && !_done[unit]; }

 private:
  template<typename F>
  bool Each(MergeUnitKind kind, F&& pred) const {
    for (size_t u = 0; u != _units.size(); ++u) {
      if (_units[u].kind == kind && !pred(u)) {
        return false;
      }
    }
    return true;
  }
  bool All(MergeUnitKind kind) const {
    return Each(kind, [&](size_t u) { return _done[u]; });
  }
  bool AllBefore(size_t unit, MergeUnitKind kind) const {
    return Each(kind, [&](size_t u) { return u >= unit || _done[u]; });
  }
  bool PostingsOpen() const {
    return All(MergeUnitKind::NormsCommit) &&
           (!_ivf || All(MergeUnitKind::Ann));
  }

  std::span<const MergeUnit> _units;
  std::vector<bool> _done;
  std::vector<bool> _running;
  bool _ivf;
};

std::vector<MergeUnit> RandomUnits(std::mt19937& rng) {
  std::uniform_int_distribution<size_t> count{0, 5};
  std::uniform_int_distribution<uint64_t> cost{0, 100};
  std::vector<MergeUnit> units;
  for (size_t n = count(rng); n != 0; --n) {
    units.push_back(
      {.kind = MergeUnitKind::Norms, .cost = cost(rng), .memory = cost(rng)});
  }
  for (size_t n = count(rng); n != 0; --n) {
    units.push_back(
      {.kind = rng() % 2 ? MergeUnitKind::Column : MergeUnitKind::ColumnCopy,
       .cost = cost(rng),
       .memory = cost(rng)});
  }
  units.push_back({.kind = MergeUnitKind::ColumnsCommit, .cost = cost(rng)});
  units.push_back({.kind = MergeUnitKind::NormsCommit, .cost = cost(rng)});
  if (rng() % 2) {
    units.push_back(
      {.kind = MergeUnitKind::Ann, .cost = cost(rng), .memory = cost(rng)});
  }
  const auto parts = count(rng);
  for (uint32_t part = 0; part != parts; ++part) {
    units.push_back({.kind = MergeUnitKind::TermPart,
                     .part = part,
                     .cost = cost(rng) % 3,
                     .memory = cost(rng)});
  }
  for (uint32_t part = 0; part != std::max<size_t>(parts, 1); ++part) {
    units.push_back(
      {.kind = MergeUnitKind::Postings, .part = part, .cost = cost(rng)});
  }
  units.push_back({.kind = MergeUnitKind::Index, .cost = cost(rng)});
  return units;
}

class MergeWorkRulesTest
  : public ::testing::TestWithParam<std::tuple<bool, bool, size_t>> {};

TEST_P(MergeWorkRulesTest, EveryReadyUnitStartsAndNoOtherDoes) {
  const auto [ivf, shuffled, threads] = GetParam();
  for (uint32_t seed = 0; seed != 200; ++seed) {
    std::mt19937 rng{seed};
    const auto units = RandomUnits(rng);
    irs::MergeWork work{units, ivf, threads, shuffled};
    Rules rules{units, ivf};
    std::vector<size_t> running;
    size_t finished = 0;
    while (!work.Done()) {
      while (running.size() < threads) {
        const auto unit = work.Pick(AnyUnitFits);
        if (!unit) {
          break;
        }
        ASSERT_TRUE(rules.Waiting(*unit)) << seed << " " << *unit;
        ASSERT_TRUE(rules.Ready(*unit)) << seed << " " << *unit;
        work.Start(*unit);
        rules.Start(*unit);
        running.push_back(*unit);
      }
      if (running.size() < threads) {
        for (size_t unit = 0; unit != units.size(); ++unit) {
          ASSERT_FALSE(rules.Waiting(unit) && rules.Ready(unit))
            << seed << " " << unit;
        }
      }
      ASSERT_FALSE(running.empty()) << seed;
      ASSERT_EQ(!running.empty(), work.Running());
      const auto at = rng() % running.size();
      const auto unit = running[at];
      running.erase(running.begin() + at);
      work.Finish(unit);
      rules.Finish(unit);
      ++finished;
    }
    EXPECT_EQ(units.size(), finished) << seed;
    EXPECT_TRUE(running.empty()) << seed;
  }
}

TEST_P(MergeWorkRulesTest, EveryReadyUnitThatFitsStartsAndNoOtherDoes) {
  const auto [ivf, shuffled, threads] = GetParam();
  for (uint32_t seed = 0; seed != 200; ++seed) {
    std::mt19937 rng{seed};
    const auto units = RandomUnits(rng);
    irs::MergeWork work{units, ivf, threads, shuffled};
    Rules rules{units, ivf};
    irs::MergeMemory budget;
    budget.SetReservation(rng() % 150);
    const auto fits = [&](size_t unit) {
      return Fits(budget, units[unit].memory);
    };
    std::vector<size_t> running;
    size_t finished = 0;
    while (!work.Done()) {
      while (running.size() < threads) {
        const auto unit = work.Pick(fits);
        if (!unit) {
          break;
        }
        ASSERT_TRUE(rules.Waiting(*unit)) << seed << " " << *unit;
        ASSERT_TRUE(rules.Ready(*unit)) << seed << " " << *unit;
        ASSERT_TRUE(fits(*unit)) << seed << " " << *unit;
        work.Start(*unit);
        rules.Start(*unit);
        budget.Open(units[*unit].memory);
        running.push_back(*unit);
      }
      if (running.size() < threads) {
        for (size_t unit = 0; unit != units.size(); ++unit) {
          ASSERT_FALSE(rules.Waiting(unit) && rules.Ready(unit) && fits(unit))
            << seed << " " << unit;
        }
      }
      ASSERT_FALSE(running.empty()) << seed;
      const auto at = rng() % running.size();
      const auto unit = running[at];
      running.erase(running.begin() + at);
      work.Finish(unit);
      rules.Finish(unit);
      budget.Close(units[unit].memory);
      ++finished;
    }
    EXPECT_EQ(units.size(), finished) << seed;
  }
}

INSTANTIATE_TEST_SUITE_P(MergeWorkRulesTest, MergeWorkRulesTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool(),
                                            ::testing::Values(1, 3, 8)));

std::vector<size_t> StartAll(irs::PrepWork& work) {
  std::vector<size_t> started;
  while (const auto unit = work.Pick(AnyUnitFits)) {
    work.Start(*unit);
    started.push_back(*unit);
  }
  return started;
}

TEST(PrepWorkTest, PhasesRunInOrderAndTheLongestGroupGoesFirst) {
  const std::vector<irs::PrepUnit> units{
    {.group = 0, .phase = 0, .cost = 5},
    {.group = 0, .phase = 0, .cost = 9},
    {.group = 0, .phase = 1, .cost = 1},
    {.group = 1, .phase = 0, .cost = 100},
    {.group = irs::kPlanGroup, .cost = 1},
    {.group = 1, .phase = 2, .cost = 1},
  };
  irs::PrepWork work{units};
  EXPECT_EQ((std::vector<size_t>{3, 1, 0}), StartAll(work));
  work.Finish(0);
  EXPECT_EQ(std::vector<size_t>{}, StartAll(work));
  work.Finish(3);
  EXPECT_EQ(std::vector<size_t>{5}, StartAll(work));
  work.Finish(1);
  EXPECT_EQ(std::vector<size_t>{2}, StartAll(work));
  work.Finish(2);
  EXPECT_EQ(std::vector<size_t>{}, StartAll(work));
  EXPECT_TRUE(work.Running());
  work.Finish(5);
  EXPECT_FALSE(work.Running());
  EXPECT_EQ(std::vector<size_t>{4}, StartAll(work));
  EXPECT_FALSE(work.Done());
  work.Finish(4);
  EXPECT_TRUE(work.Done());
  EXPECT_FALSE(work.Pick(AnyUnitFits));
}

TEST(PrepWorkTest, AUnitThatDoesNotFitGivesWayWithinItsPhase) {
  const std::vector<irs::PrepUnit> units{
    {.group = 0, .phase = 0, .cost = 9, .memory = 100},
    {.group = 0, .phase = 0, .cost = 5, .memory = 1},
    {.group = 0, .phase = 1, .cost = 1, .memory = 1},
    {.group = irs::kPlanGroup, .cost = 1},
  };
  irs::PrepWork work{units};
  const auto under = [&](size_t unit) { return units[unit].memory <= 10; };
  EXPECT_EQ(1, work.Pick(under));
  work.Start(1);
  EXPECT_FALSE(work.Pick(under));
  EXPECT_EQ(0, work.Pick(AnyUnitFits));
  work.Start(0);
  EXPECT_FALSE(work.Pick(AnyUnitFits));
  work.Finish(1);
  EXPECT_FALSE(work.Pick(AnyUnitFits));
  work.Finish(0);
  EXPECT_EQ(2, work.Pick(under));
}

std::vector<irs::PrepUnit> RandomPrepUnits(std::mt19937& rng) {
  std::uniform_int_distribution<uint32_t> count{0, 4};
  std::uniform_int_distribution<uint64_t> cost{0, 100};
  std::vector<irs::PrepUnit> units;
  for (uint32_t group = 0, groups = count(rng); group != groups; ++group) {
    for (uint32_t phase = 0, phases = count(rng); phase != phases; ++phase) {
      for (uint32_t index = 0, items = count(rng) % 3; index != items;
           ++index) {
        units.push_back({.group = group,
                         .phase = phase,
                         .index = index,
                         .cost = cost(rng),
                         .memory = cost(rng)});
      }
    }
  }
  units.push_back({.group = irs::kPlanGroup, .cost = 1});
  std::shuffle(units.begin(), units.end(), rng);
  return units;
}

class PrepWorkRulesTest
  : public ::testing::TestWithParam<std::tuple<bool, size_t, bool>> {};

TEST_P(PrepWorkRulesTest, EveryReadyUnitThatFitsStartsAndNoOtherDoes) {
  const auto [shuffled, threads, budgeted] = GetParam();
  for (uint32_t seed = 0; seed != 200; ++seed) {
    std::mt19937 rng{seed};
    const auto units = RandomPrepUnits(rng);
    std::vector<bool> running(units.size());
    std::vector<bool> done(units.size());
    const auto ready = [&](size_t unit) {
      for (size_t u = 0; u != units.size(); ++u) {
        if (u == unit || done[u]) {
          continue;
        }
        if (units[unit].group == irs::kPlanGroup ||
            (units[u].group == units[unit].group &&
             units[u].phase < units[unit].phase)) {
          return false;
        }
      }
      return true;
    };
    irs::PrepWork work{units, shuffled};
    irs::MergeMemory budget;
    budget.SetReservation(budgeted ? rng() % 150
                                   : std::numeric_limits<uint64_t>::max());
    const auto fits = [&](size_t unit) {
      return Fits(budget, units[unit].memory);
    };
    std::vector<size_t> active;
    size_t finished = 0;
    while (!work.Done()) {
      while (active.size() < threads) {
        const auto unit = work.Pick(fits);
        if (!unit) {
          break;
        }
        ASSERT_FALSE(running[*unit] || done[*unit]) << seed << " " << *unit;
        ASSERT_TRUE(ready(*unit)) << seed << " " << *unit;
        ASSERT_TRUE(fits(*unit)) << seed << " " << *unit;
        work.Start(*unit);
        budget.Open(units[*unit].memory);
        running[*unit] = true;
        active.push_back(*unit);
      }
      if (active.size() < threads) {
        for (size_t unit = 0; unit != units.size(); ++unit) {
          ASSERT_FALSE(!running[unit] && !done[unit] && ready(unit) &&
                       fits(unit))
            << seed << " " << unit;
        }
      }
      ASSERT_FALSE(active.empty()) << seed;
      ASSERT_TRUE(work.Running());
      const auto at = rng() % active.size();
      const auto unit = active[at];
      active.erase(active.begin() + at);
      work.Finish(unit);
      budget.Close(units[unit].memory);
      running[unit] = false;
      done[unit] = true;
      ++finished;
    }
    EXPECT_EQ(units.size(), finished) << seed;
    EXPECT_FALSE(work.Running()) << seed;
  }
}

INSTANTIATE_TEST_SUITE_P(PrepWorkRulesTest, PrepWorkRulesTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Values(1, 3, 8),
                                            ::testing::Bool()));

TEST(MergeMemoryTest, AUnitFitsBesideWhatIsHeldAndOpen) {
  irs::MergeMemory memory;
  memory.SetReservation(100);
  memory.Hold(10);
  memory.Open(70);
  EXPECT_TRUE(memory.Within(20));
  EXPECT_FALSE(memory.Within(21));
  memory.Hold(21);
  EXPECT_FALSE(memory.Within(0));
  memory.Close(70);
  EXPECT_TRUE(memory.Within(69));
  EXPECT_FALSE(memory.Within(70));
}

TEST(MergeMemoryTest, DemandFillsTheFreeThreadsWithTheNextUnit) {
  irs::MergeMemory memory;
  memory.Hold(5);
  EXPECT_EQ(5 + 4 * 10, memory.Demand(10, 4));
  memory.Open(30);
  EXPECT_EQ(5 + 30 + 3 * 10, memory.Demand(10, 4));
  for (int unit = 0; unit != 4; ++unit) {
    memory.Open(1);
  }
  EXPECT_EQ(5 + 34 + 10, memory.Demand(10, 4));
}

TEST(MergeMemoryTest, GrowthStaysWithinTheReservation) {
  irs::MergeMemory memory;
  memory.SetReservation(100);
  memory.Open(60);
  EXPECT_TRUE(memory.TryHold(40));
  EXPECT_FALSE(memory.TryHold(1));
  EXPECT_FALSE(memory.TakeReleased());
  memory.Release(40);
  EXPECT_TRUE(memory.TakeReleased());
  EXPECT_FALSE(memory.TakeReleased());
  EXPECT_TRUE(memory.TryHold(1));
  EXPECT_EQ(61, memory.Used());
}

TEST(MergeMemoryTest, GrowthAsksTheStatementForMore) {
  const MergeSession session{1};
  auto& context = session.Context();
  const auto state =
    duckdb::TemporaryMemoryManager::Get(context).Register(context);
  irs::MergeMemory memory;
  memory.Attach(context, *state);
  memory.Request(100);
  EXPECT_EQ(100, state->GetRemainingSize());
  EXPECT_TRUE(memory.Within(100));
  EXPECT_FALSE(memory.Within(101));
  memory.Open(60);
  EXPECT_TRUE(memory.TryHold(50));
  EXPECT_EQ(110, memory.Used());
  EXPECT_EQ(110, state->GetRemainingSize());
  memory.Request(1000);
  memory.SetReservation(110);
  EXPECT_TRUE(memory.TryHold(10));
  EXPECT_EQ(1000, state->GetRemainingSize());
  memory.Request(0);
  EXPECT_EQ(0, state->GetReservation());
  EXPECT_FALSE(memory.Within(0));
  memory.Detach();
  EXPECT_FALSE(memory.TryHold(1));
  EXPECT_EQ(0, state->GetRemainingSize());
}

TEST(MergeMemoryTest, ThreadsThatAskAtOnceAllGetMemory) {
  constexpr size_t kThreads = 4;
  constexpr size_t kRounds = 5000;
  constexpr uint64_t kBytes = 100;
  const MergeSession session{1};
  auto& context = session.Context();
  const auto state =
    duckdb::TemporaryMemoryManager::Get(context).Register(context);
  irs::MergeMemory memory;
  memory.Attach(context, *state);
  std::atomic<size_t> refused{0};
  std::barrier asking{kThreads, [&]() noexcept { memory.Request(1); }};
  std::barrier asked{kThreads};
  std::vector<std::thread> threads;
  for (size_t thread = 0; thread != kThreads; ++thread) {
    threads.emplace_back([&] {
      for (size_t round = 0; round != kRounds; ++round) {
        asking.arrive_and_wait();
        const bool is_held = memory.TryHold(kBytes);
        asked.arrive_and_wait();
        if (is_held) {
          memory.Release(kBytes);
        } else {
          ++refused;
        }
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(0, refused.load());
  EXPECT_EQ(0, memory.Held());
  EXPECT_LE(kThreads * kBytes, memory.Peak());
}

}  // namespace
