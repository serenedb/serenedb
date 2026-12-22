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
#include <absl/cleanup/cleanup.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/index/merge/plan.hpp"
#include "iresearch/index/merge/work.hpp"
#include "iresearch/index/merge/sort_spec.hpp"
#include "iresearch/search/scorers/bm25.hpp"
#include <magic_enum/magic_enum.hpp>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index/doc_generator.hpp"
#include "tests/iresearch/index/merge/support/parallel_merge.hpp"
#include "tests/iresearch/index/merge/support/segment_dump.hpp"
#include "tests/iresearch/index/merge/support/segment_gen.hpp"
#include "tests/iresearch/index/merge/support/term_split.hpp"
#include "tests/iresearch/insert_field.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::merge;
using irs::MergeUnitKind;

constexpr irs::field_id kRangedField = 6;
constexpr irs::field_id kNumberField = 7;
constexpr irs::field_id kVector = kFirstColumn + 1;
constexpr int kVectorDim = 8;

irs::ColumnOptions IvfColumns(irs::field_id id) {
  irs::ColumnOptions out;
  if (id == kVector) {
    out.ann_info = irs::AnnInfo{
      .kind = irs::AnnKind::Ivf,
      .index_id = id,
      .column_id = id,
      .d = kVectorDim,
      .metric = irs::VectorMetric::L2Sqr,
      .quant = {.kind = irs::VectorQuantization::SQ8},
      .sample_factor = 0.5f,
      .posting_size = 64,
    };
  }
  return out;
}

irs::AnnFieldsByColumn IvfAnns() {
  irs::AnnFieldsByColumn anns;
  anns[kVector].push_back(kVector);
  return anns;
}

std::vector<size_t> Drive(irs::MergeWork& work,
                          absl::FunctionRef<bool(size_t)> held) {
  std::vector<size_t> started;
  for (bool finished = true; finished;) {
    finished = false;
    std::vector<size_t> ready;
    while (const auto unit = work.Pick(AnyUnitFits)) {
      work.Start(*unit);
      ready.push_back(*unit);
    }
    for (const auto unit : ready) {
      started.push_back(unit);
      if (!held(unit)) {
        work.Finish(unit);
        finished = true;
      }
    }
  }
  return started;
}

class TermSplitOracleTest : public TermSplitTest,
                            public ::testing::WithParamInterface<
                              std::tuple<irs::MergedDocOrder, size_t, bool>> {};

TEST_P(TermSplitOracleTest, SplitDictionariesMatchTheOracle) {
  const auto [order, threads, shuffled] = GetParam();
  const std::vector<irs::SortKey> spec{{{.column = kKey}}};
  const bool sorted = order != irs::MergedDocOrder::Concatenated;
  Open(order == irs::MergedDocOrder::Interleaved ? spec
                                                 : std::vector<irs::SortKey>{});
  AddSegments(12);
  const auto inputs = Snapshot();
  ASSERT_EQ(12, inputs.size());
  SCOPED_TRACE(absl::StrCat(magic_enum::enum_name(order), ", ", threads,
                            " threads, ", shuffled ? "shuffled" : "scheduled"));
  const auto expected =
    sorted ? ExpectedSortedMerge(inputs, spec) : ExpectedMerge(inputs);
  const auto out = MemoryDir();
  const irs::BM25 bm25;
  auto& plan = MakePlan(out, inputs, sorted ? &spec : nullptr, {},
                        order != irs::MergedDocOrder::Permuted, &bm25);
  ASSERT_TRUE(RunSetup(plan, threads));
  ASSERT_EQ(irs::MergeStage::Prep, plan.Stage());
  const ShuffledUnits shuffle{shuffled};
  ASSERT_TRUE(ExecutePlan(plan));
  const auto parts = TermParts(plan);
  if (threads == 1) {
    EXPECT_TRUE(parts.empty());
  } else {
    for (const auto field : {kIdField, kTagField, kTextField}) {
      const auto it = parts.find(field);
      ASSERT_NE(parts.end(), it) << field;
      EXPECT_LT(1, it->second) << field;
    }
  }
  EXPECT_EQ("", MergedDifference(out, expected));
  const auto merged = Merged(out);
  ASSERT_NE(nullptr, merged);
  const auto text = merged->Fields(kTextField);
  ASSERT_FALSE(text.empty());
  EXPECT_TRUE(text.front()->HasScoreBounds());
  EXPECT_EQ(std::vector<std::string>{}, MergePartFiles());
}

INSTANTIATE_TEST_SUITE_P(
  orders, TermSplitOracleTest,
  ::testing::Combine(::testing::Values(irs::MergedDocOrder::Concatenated,
                                       irs::MergedDocOrder::Interleaved,
                                       irs::MergedDocOrder::Permuted),
                     ::testing::Values(1, 2, 8), ::testing::Bool()));

class TermSplitStatisticsTest
  : public TermSplitTest,
    public ::testing::WithParamInterface<irs::MergedDocOrder> {};

TEST_P(TermSplitStatisticsTest, SplitDictionariesKeepTheStatisticsOfWholeOnes) {
  const auto order = GetParam();
  const std::vector<irs::SortKey> spec{{{.column = kKey}}};
  const bool sorted = order != irs::MergedDocOrder::Concatenated;
  Open(order == irs::MergedDocOrder::Interleaved ? spec
                                                 : std::vector<irs::SortKey>{});
  AddSegments(12);
  const auto inputs = Snapshot();
  const irs::BM25 bm25;
  struct Run {
    size_t threads;
    bool shuffled;
  };
  constexpr Run kRuns[]{
    {1, false}, {8, false}, {4, true}, {4, true}, {4, true},
  };
  std::string whole;
  for (const auto& [threads, shuffled] : kRuns) {
    SCOPED_TRACE(
      absl::StrCat(threads, " threads, ", shuffled ? "shuffled" : "scheduled"));
    const auto out = MemoryDir();
    auto& plan = MakePlan(out, inputs, sorted ? &spec : nullptr, {},
                          order != irs::MergedDocOrder::Permuted, &bm25);
    ASSERT_TRUE(PreparePlan(plan, threads));
    EXPECT_EQ(threads != 1, !TermParts(plan).empty());
    const ShuffledUnits shuffle{shuffled};
    ASSERT_TRUE(ExecutePlan(plan));
    const auto merged = Merged(out);
    ASSERT_NE(nullptr, merged);
    auto stats = DictionaryStats(*merged);
    if (threads == 1) {
      whole = std::move(stats);
      ASSERT_TRUE(absl::StrContains(whole, " run "));
      ASSERT_TRUE(absl::StrContains(whole, " best "));
      continue;
    }
    std::vector<std::string_view> lhs = absl::StrSplit(whole, '\n');
    std::vector<std::string_view> rhs = absl::StrSplit(stats, '\n');
    size_t shown = 0;
    for (size_t i = 0; i != std::min(lhs.size(), rhs.size()) && shown != 40;
         ++i) {
      if (lhs[i] != rhs[i]) {
        ADD_FAILURE() << i << ": " << lhs[i] << " | " << rhs[i];
        ++shown;
      }
    }
    EXPECT_EQ(lhs.size(), rhs.size());
  }
}

INSTANTIATE_TEST_SUITE_P(orders, TermSplitStatisticsTest,
                         ::testing::Values(irs::MergedDocOrder::Concatenated,
                                           irs::MergedDocOrder::Interleaved,
                                           irs::MergedDocOrder::Permuted),
                         [](const auto& info) {
                           return std::string{
                             magic_enum::enum_name(info.param)};
                         });

class TermSplitFeaturesTest
  : public TermSplitTest,
    public ::testing::WithParamInterface<irs::IndexFeatures> {};

TEST_P(TermSplitFeaturesTest, EveryPostingsLayoutMatchesAWholeMerge) {
  Open();
  AddSegments(12, GetParam());
  const auto inputs = Snapshot();
  const irs::BM25 bm25;
  std::string whole;
  for (const size_t threads : {1, 8}) {
    SCOPED_TRACE(threads);
    const auto out = MemoryDir();
    auto& plan = MakePlan(out, inputs, nullptr, {}, true, &bm25);
    ASSERT_TRUE(PreparePlan(plan, threads));
    EXPECT_EQ(threads != 1, TermParts(plan).contains(kTextField));
    ASSERT_TRUE(ExecutePlan(plan));
    EXPECT_EQ("", MergedDifference(out, ExpectedMerge(inputs)));
    const auto merged = Merged(out);
    ASSERT_NE(nullptr, merged);
    auto stats = DictionaryStats(*merged);
    if (threads == 1) {
      whole = std::move(stats);
      continue;
    }
    EXPECT_EQ(whole, stats);
  }
}

INSTANTIATE_TEST_SUITE_P(
  features, TermSplitFeaturesTest,
  ::testing::Values(irs::IndexFeatures::None, irs::IndexFeatures::Freq,
                    irs::IndexFeatures::Freq | irs::IndexFeatures::Pos,
                    irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
                      irs::IndexFeatures::Norm,
                    irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
                      irs::IndexFeatures::Offs));

class TermSplitStepTest
  : public TermSplitTest,
    public ::testing::WithParamInterface<irs::MergedDocOrder> {};

TEST_P(TermSplitStepTest, PostingsStepsOfOneUnitMergeLikeFullSteps) {
  const auto order = GetParam();
  const std::vector<irs::SortKey> spec{{{.column = kKey}}};
  const bool sorted = order != irs::MergedDocOrder::Concatenated;
  Open(order == irs::MergedDocOrder::Interleaved ? spec
                                                 : std::vector<irs::SortKey>{});
  AddSegments(12);
  const auto inputs = Snapshot();
  const auto expected =
    sorted ? ExpectedSortedMerge(inputs, spec) : ExpectedMerge(inputs);
  const irs::BM25 bm25;
  for (const size_t threads : {1, 8}) {
    SCOPED_TRACE(threads);
    std::string stats[2];
    size_t calls[2]{};
    for (const bool stepped : {false, true}) {
      SCOPED_TRACE(stepped ? "one unit per step" : "full steps");
      if (stepped && !duckdb::FaultPoints::Arm("irs::PostingsStepBudget")) {
        GTEST_SKIP() << "built without fault injection";
      }
      const absl::Cleanup disarm = [stepped] {
        if (stepped) {
          duckdb::FaultPoints::Disarm("irs::PostingsStepBudget");
        }
      };
      std::atomic_size_t progress{0};
      const auto out = MemoryDir();
      auto& plan = MakePlan(
        out, inputs, sorted ? &spec : nullptr, [&] { return ++progress != 0; },
        order != irs::MergedDocOrder::Permuted, &bm25);
      ASSERT_TRUE(PreparePlan(plan, threads));
      EXPECT_EQ(threads != 1, !TermParts(plan).empty());
      ASSERT_TRUE(ExecutePlan(plan));
      calls[stepped] = progress;
      EXPECT_EQ("", MergedDifference(out, expected));
      const auto merged = Merged(out);
      ASSERT_NE(nullptr, merged);
      stats[stepped] = DictionaryStats(*merged);
    }
    EXPECT_LT(calls[0], calls[1]);
    EXPECT_EQ(stats[0], stats[1]);
  }
  EXPECT_EQ(std::vector<std::string>{}, MergePartFiles());
}

INSTANTIATE_TEST_SUITE_P(orders, TermSplitStepTest,
                         ::testing::Values(irs::MergedDocOrder::Concatenated,
                                           irs::MergedDocOrder::Interleaved,
                                           irs::MergedDocOrder::Permuted));

TEST_F(TermSplitTest, SplitPiecesMergeAgainLikeWholeOnes) {
  Open();
  std::vector<irs::WrittenSegment> pieces;
  uint64_t first = 0;
  for (const size_t docs : {12288, 4000, 3712}) {
    auto session = _writer->Session();
    session.SetHot(first + 1);
    for (size_t n = 0; n != docs; ++n) {
      auto doc = session.Insert();
      const auto row = first + n;
      tests::StringField id{"id", Key("k", row)};
      id.id = kIdField;
      tests::InsertField(doc, id);
      tests::TextField<std::string> text{"text",
                                         absl::StrCat("row ", row, " alpha")};
      text.id = kTextField;
      text.index_features = irs::IndexFeatures::Freq | irs::IndexFeatures::Pos;
      tests::InsertField(doc, text);
    }
    auto piece = session.Seal();
    session.Abort();
    ASSERT_NE(nullptr, piece.segment);
    pieces.push_back(std::move(piece));
    first += docs;
  }
  tests::Reader source;
  source.Add(std::span{pieces}.first(1));
  const auto single = Segments(source);
  const irs::BM25 bm25;
  const irs::SegmentWriterOptions options{.scorer = &bm25,
                                          .field_options = &_field_options};
  const auto out = MemoryDir();
  const auto merged = MergeInto(out, single, options, 8);
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ("", FirstDifference(ExpectedMerge(single), Dump(*merged)));
  tests::Reader rest;
  rest.Add(std::span{pieces}.subspan(1));
  auto inputs = Segments(rest);
  inputs.insert(inputs.begin(), merged.get());
  const auto again = MergeInto(MemoryDir(), inputs, options, 8);
  ASSERT_NE(nullptr, again);
  EXPECT_EQ("", FirstDifference(ExpectedMerge(inputs), Dump(*again)));
}

TEST_F(TermSplitTest, SplitMergesOnDiskReadTheirOwnPostings) {
  Open();
  AddSegments(6, irs::IndexFeatures::Freq | irs::IndexFeatures::Pos);
  const auto inputs = Snapshot();
  const auto path =
    TestEnv::test_results_dir() /
    absl::StrCat("term_split_",
                 ::testing::UnitTest::GetInstance()->random_seed(), "_",
                 reinterpret_cast<uintptr_t>(this));
  std::filesystem::create_directories(path);
  const absl::Cleanup remove = [&] { std::filesystem::remove_all(path); };
  const tests::IndexDir out{path.string()};
  const irs::SegmentWriterOptions options{.field_options = &_field_options};
  const auto merged = MergeInto(out, inputs, options, 8);
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ("", FirstDifference(ExpectedMerge(inputs), Dump(*merged)));
}

TEST_F(TermSplitTest, AppendsFollowThePartOrderWhicheverPartEndsFirst) {
  Open();
  AddSegments(12);
  const auto inputs = Snapshot();
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs);
  ASSERT_TRUE(PreparePlan(plan, 8));
  const auto units = plan.Units();
  std::vector<size_t> parts;
  for (size_t unit = 0; unit != units.size(); ++unit) {
    if (units[unit].kind == MergeUnitKind::TermPart) {
      parts.push_back(unit);
    }
  }
  ASSERT_LT(2, parts.size());
  for (size_t unit = 0; unit != parts.front(); ++unit) {
    ASSERT_TRUE(RunUnit(plan, unit)) << unit;
  }
  for (auto it = parts.rbegin(); it != parts.rend(); ++it) {
    ASSERT_TRUE(RunUnit(plan, *it)) << *it;
  }
  for (size_t unit = parts.back() + 1; unit != units.size(); ++unit) {
    ASSERT_TRUE(RunUnit(plan, unit)) << unit;
  }
  EXPECT_EQ("", MergedDifference(out, ExpectedMerge(inputs)));
}

TEST_F(TermSplitTest, EachAppendWaitsOnlyForItsOwnPart) {
  Open();
  AddSegments(12);
  const auto inputs = Snapshot();
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs);
  ASSERT_TRUE(PreparePlan(plan, 8));
  const auto units = plan.Units();
  std::vector<size_t> parts;
  std::vector<size_t> links;
  for (size_t unit = 0; unit != units.size(); ++unit) {
    if (units[unit].kind == MergeUnitKind::TermPart) {
      parts.push_back(unit);
    } else if (units[unit].kind == MergeUnitKind::Postings) {
      links.push_back(unit);
    }
  }
  ASSERT_EQ(parts.size(), links.size());
  ASSERT_LT(3, parts.size());
  const auto commit = absl::c_find_if(units, [](const irs::MergeUnit& unit) {
    return unit.kind == MergeUnitKind::NormsCommit;
  });
  ASSERT_NE(units.end(), commit);
  const auto commit_unit = static_cast<size_t>(commit - units.begin());
  std::vector<size_t> by_part(parts.size());
  for (size_t i = 0; i != parts.size(); ++i) {
    EXPECT_EQ(i, units[links[i]].part);
    by_part[units[parts[i]].part] = parts[i];
  }
  const auto is_part = [&](size_t unit) {
    return units[unit].kind == MergeUnitKind::TermPart;
  };
  const auto is_link = [&](size_t unit) {
    return units[unit].kind == MergeUnitKind::Postings;
  };
  irs::MergeWork work{units, plan.Ivf(), 8};
  auto started = Drive(
    work, [&](size_t unit) { return unit == commit_unit || is_part(unit); });
  EXPECT_TRUE(absl::c_linear_search(started, commit_unit));
  EXPECT_TRUE(absl::c_none_of(started, is_part));
  EXPECT_TRUE(absl::c_none_of(started, is_link));
  work.Finish(commit_unit);
  started = Drive(work, is_part);
  absl::c_sort(started);
  EXPECT_EQ(parts, started);
  std::vector<size_t> order{1, 0};
  for (size_t part = parts.size() - 1; part != 1; --part) {
    order.push_back(part);
  }
  std::vector<bool> done(parts.size());
  size_t appended = 0;
  for (const auto part : order) {
    work.Finish(by_part[part]);
    done[part] = true;
    std::vector<size_t> expected;
    for (; appended != done.size() && done[appended]; ++appended) {
      expected.push_back(links[appended]);
    }
    started = Drive(work, [](size_t) { return false; });
    std::erase_if(started, [&](size_t unit) { return !is_link(unit); });
    EXPECT_EQ(expected, started) << part;
  }
  EXPECT_TRUE(work.Done());
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, ExpectedMerge(inputs)));
}

TEST_F(TermSplitTest, StoppedMergesFailAndLeaveNoPartFiles) {
  Open();
  AddSegments(6);
  const auto inputs = Snapshot();
  const irs::SegmentWriterOptions options{.field_options = &_field_options};
  std::atomic_size_t total{0};
  ASSERT_NE(nullptr, MergeInto(MemoryDir(), inputs, options, 4,
                               [&] { return ++total != 0; }));
  for (const auto stop_at :
       {size_t{1}, total / 4, total / 2, total * 3 / 4, total - 1}) {
    SCOPED_TRACE(stop_at);
    std::atomic_size_t calls{0};
    EXPECT_EQ(nullptr, MergeInto(MemoryDir(), inputs, options, 4,
                                 [&] { return ++calls < stop_at; }));
    EXPECT_EQ(std::vector<std::string>{}, MergePartFiles());
  }
}

TEST_F(TermSplitTest, AnAbortedPlanRemovesItsUnappendedParts) {
  Open();
  AddSegments(6);
  const auto inputs = Snapshot();
  const auto out = MemoryDir();
  {
    auto& plan = MakePlan(out, inputs);
    ASSERT_TRUE(PreparePlan(plan, 4));
    const auto units = plan.Units();
    const auto part = absl::c_find_if(units, [](const irs::MergeUnit& unit) {
      return unit.kind == MergeUnitKind::TermPart && unit.part != 0;
    });
    ASSERT_NE(units.end(), part);
    for (size_t unit = 0; units[unit].kind != MergeUnitKind::TermPart; ++unit) {
      ASSERT_TRUE(RunUnit(plan, unit)) << unit;
    }
    ASSERT_TRUE(RunUnit(plan, part - units.begin()));
    EXPECT_NE(std::vector<std::string>{}, MergePartFiles());
    plan.Abort();
    _plan.reset();
  }
  EXPECT_EQ(std::vector<std::string>{}, MergePartFiles());
}

TEST_F(TermSplitTest, EmptyThinAndLongTermPartsMatchTheOracle) {
  constexpr size_t kSegments = 4;
  constexpr size_t kSegmentDocs = 12500;
  constexpr size_t kKeys = kSegments * kSegmentDocs;
  const auto value = [](size_t key) {
    auto value = Key("k", key);
    if (key % 997 == 0) {
      value.append(5000, Letter(key));
    }
    return value;
  };
  Open();
  for (size_t s = 0; s != kSegments; ++s) {
    auto batch = _writer->Session();
    for (size_t n = 0; n != kSegmentDocs; ++n) {
      auto doc = batch.Insert();
      tests::StringField id{"id", value(n * kSegments + s)};
      id.id = kIdField;
      tests::InsertField(doc, id);
    }
    _writer->Commit(batch);
  }
  std::vector<std::string> removed;
  for (size_t key = kKeys / 4; key != kKeys * 3 / 4; ++key) {
    if (key < kKeys / 2 || key % 500 != 0) {
      removed.emplace_back(value(key));
    }
  }
  RemoveTerms(*_writer, kIdField, removed);
  const auto inputs = Snapshot();
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs);
  ASSERT_TRUE(PreparePlan(plan, 8));
  EXPECT_LE(8, TermParts(plan)[kIdField]);
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, ExpectedMerge(inputs)));
}

TEST_F(TermSplitTest, ASplitFieldLeftWithOneTermMatchesTheOracle) {
  Open();
  for (size_t s = 0; s != 2; ++s) {
    auto batch = _writer->Session();
    for (size_t n = 0; n != 5000; ++n) {
      auto doc = batch.Insert();
      tests::StringField id{"id", Key("k", n)};
      id.id = kIdField;
      tests::InsertField(doc, id);
    }
    _writer->Commit(batch);
  }
  std::vector<std::string> removed;
  for (size_t n = 0; n != 5000; ++n) {
    if (n != 2500) {
      removed.push_back(Key("k", n));
    }
  }
  RemoveTerms(*_writer, kIdField, removed);
  const auto inputs = Snapshot();
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs);
  ASSERT_TRUE(PreparePlan(plan, 4));
  EXPECT_LE(2, TermParts(plan)[kIdField]);
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, ExpectedMerge(inputs)));
}

TEST_F(TermSplitTest, CutsBalanceTermCountsWhateverTheTermLengths) {
  const std::vector<size_t> sizes{40000, 12000, 3000, 500, 1};
  std::mt19937_64 rng{7};
  std::vector<std::string> terms;
  Open();
  for (size_t s = 0; s != sizes.size(); ++s) {
    std::vector<std::string> keys;
    for (size_t n = 0; n != sizes[s]; ++n) {
      auto key = Key("k", n * sizes.size() + s);
      if (2 * n >= sizes[s]) {
        for (size_t c = 0; c != 300; ++c) {
          key.push_back(Letter(rng()));
        }
      }
      keys.push_back(std::move(key));
    }
    AddKeySegment(keys);
    terms.insert(terms.end(), keys.begin(), keys.end());
  }
  ExpectBalancedCuts(std::move(terms), 8);
}

TEST_F(TermSplitTest, CutsBalanceInputsWhoseLongTermsComeFirst) {
  constexpr size_t kInputs = 16;
  std::mt19937_64 rng{13};
  std::vector<std::string> terms;
  Open();
  for (size_t s = 0; s != kInputs; ++s) {
    std::vector<std::string> keys;
    for (size_t n = 0; n != 3000; ++n) {
      if (2 * n < 3000) {
        auto key = Key("a", n * kInputs + s);
        for (size_t c = 0; c != 300; ++c) {
          key.push_back(Letter(rng()));
        }
        keys.push_back(std::move(key));
      } else {
        keys.push_back(Key("b", n * kInputs + s));
      }
    }
    AddKeySegment(keys);
    terms.insert(terms.end(), keys.begin(), keys.end());
  }
  ExpectBalancedCuts(std::move(terms), 8);
}

TEST_F(TermSplitTest, CutsStayBalancedOverManyInputs) {
  constexpr size_t kInputs = 64;
  std::mt19937_64 rng{11};
  std::vector<std::string> terms;
  Open();
  for (size_t s = 0; s != kInputs; ++s) {
    std::vector<std::string> keys;
    for (size_t n = 0; n != 3000; ++n) {
      keys.push_back(Key("k", rng() % 100000 * kInputs + s));
    }
    absl::c_sort(keys);
    keys.erase(std::ranges::unique(keys).begin(), keys.end());
    AddKeySegment(keys);
    terms.insert(terms.end(), keys.begin(), keys.end());
  }
  ExpectBalancedCuts(std::move(terms), 8);
}

TEST_F(TermSplitTest, NumbersSplitUnlessTheyBuildRangeLevels) {
  Open();
  for (size_t s = 0; s != 4; ++s) {
    auto batch = _writer->Session();
    for (size_t n = 0; n != 5000; ++n) {
      auto doc = batch.Insert();
      tests::LongField ranged;
      ranged.id = kRangedField;
      ranged.value(static_cast<int64_t>(n * 4 + s));
      tests::InsertField(doc, ranged);
      tests::LongField number;
      number.id = kNumberField;
      number.index_features = irs::IndexFeatures::None;
      number.value(static_cast<int64_t>(n * 4 + s) - 7000);
      tests::InsertField(doc, number);
    }
    _writer->Commit(batch);
  }
  const auto inputs = Snapshot();
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs);
  ASSERT_TRUE(PreparePlan(plan, 4));
  auto parts = TermParts(plan);
  EXPECT_FALSE(parts.contains(kRangedField));
  EXPECT_LE(2, parts[kNumberField]);
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, ExpectedMerge(inputs)));
}

TEST_F(TermSplitTest, PartsBesideIvfClustersWaitForThem) {
  _writer = OpenWriter(
    _dir, WriterOptions(DEFAULT_ROW_GROUP_SIZE, IvfColumns, {}, IvfAnns()));
  const auto type =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, kVectorDim);
  std::mt19937_64 rng{17};
  std::uniform_real_distribution<float> coord{-1.f, 1.f};
  for (size_t s = 0; s != 2; ++s) {
    auto batch = _writer->Session();
    for (size_t n = 0; n != 10000; ++n) {
      auto doc = batch.Insert();
      tests::StringField id{"id", Key(absl::StrCat("s", s, "-"), n)};
      id.id = kIdField;
      tests::InsertField(doc, id);
      std::vector<duckdb::Value> coords;
      for (int j = 0; j != kVectorDim; ++j) {
        coords.push_back(duckdb::Value::FLOAT(coord(rng)));
      }
      WriteValue(
        doc, kVector, type,
        duckdb::Value::ARRAY(duckdb::LogicalType::FLOAT, std::move(coords)));
    }
    _writer->Commit(batch);
  }
  const auto inputs = Snapshot();
  const irs::FunctionFieldOptions ivf_options{
    IvfColumns, irs::tests::MakeNormColumnIdProvider(), DEFAULT_ROW_GROUP_SIZE,
    IvfAnns()};
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs, nullptr, {}, true, nullptr, &ivf_options);
  ASSERT_TRUE(PreparePlan(plan, 4));
  const auto units = plan.Units();
  const auto ann = absl::c_find_if(units, [](const irs::MergeUnit& unit) {
    return unit.kind == MergeUnitKind::Ann;
  });
  ASSERT_NE(units.end(), ann);
  const auto ann_unit = static_cast<size_t>(ann - units.begin());
  const auto is_part = [&](size_t unit) {
    return units[unit].kind == MergeUnitKind::TermPart;
  };
  EXPECT_LE(2, absl::c_count_if(units, [](const irs::MergeUnit& unit) {
              return unit.kind == MergeUnitKind::TermPart;
            }));
  ASSERT_TRUE(plan.Ivf());
  irs::MergeWork work{units, plan.Ivf(), 4};
  auto started = Drive(work, [&](size_t unit) { return unit == ann_unit; });
  EXPECT_TRUE(absl::c_linear_search(started, ann_unit));
  EXPECT_TRUE(absl::c_none_of(started, is_part));
  work.Finish(ann_unit);
  started = Drive(work, [](size_t) { return false; });
  EXPECT_TRUE(absl::c_any_of(started, is_part));
  EXPECT_TRUE(work.Done());
  ASSERT_TRUE(ExecutePlan(plan));
  const auto merged = Merged(out);
  ASSERT_NE(nullptr, merged);
  auto expected = ExpectedMerge(inputs);
  auto actual = Dump(*merged);
  for (auto* dump : {&expected, &actual}) {
    std::erase_if(dump->fields,
                  [](const DumpField& field) { return field.id == kVector; });
  }
  EXPECT_EQ("", FirstDifference(expected, actual));
}

}  // namespace
