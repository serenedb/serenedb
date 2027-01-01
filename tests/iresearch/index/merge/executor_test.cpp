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
#include <absl/synchronization/notification.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/index/compaction_policy.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/merge/admission.hpp"
#include "iresearch/index/merge/plan.hpp"
#include "iresearch/index/merge/run.hpp"
#include "iresearch/index/merge/work.hpp"
#include "iresearch/index/segment/segment.hpp"
#include "iresearch/io/files/page_residency.hpp"
#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/system/time_point.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index/merge/support/parallel_merge.hpp"
#include "tests/iresearch/index/merge/support/segment_dump.hpp"
#include "tests/iresearch/index/merge/support/segment_gen.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::merge;
using irs::MergeUnitKind;

constexpr irs::field_id kHnswColumn = kFirstColumn + 1;
constexpr irs::field_id kIvfColumn = kFirstColumn + 2;

irs::ColumnOptions PlainColumns(irs::field_id) { return {}; }

irs::ColumnOptions VectorColumns(irs::field_id id) {
  irs::ColumnOptions options;
  if (id == kHnswColumn) {
    options.ann_info =
      irs::AnnInfo{.kind = irs::AnnKind::Hnsw, .index_id = kHnswColumn};
  } else if (id == kIvfColumn) {
    options.ann_info =
      irs::AnnInfo{.kind = irs::AnnKind::Ivf, .index_id = kIvfColumn};
  }
  return options;
}

irs::AnnFieldsByColumn VectorAnns() {
  irs::AnnFieldsByColumn anns;
  anns[kHnswColumn].push_back(kHnswColumn);
  anns[kIvfColumn].push_back(kIvfColumn);
  return anns;
}

class MergeExecutorTest : public ::testing::Test {
 protected:
  MergeExecutorTest() = default;
  explicit MergeExecutorTest(size_t docs) : _docs{docs} {}

  void SetUp() final {
    _writer = OpenWriter(
      _dir, WriterOptions(duckdb::DEFAULT_ROW_GROUP_SIZE, PlainColumns));
    Generator gen{57};
    size_t next_id = 0;
    for (const double delete_ratio : {0.0, 0.3, 0.0, 0.1}) {
      SegmentShape shape;
      shape.docs = _docs;
      shape.delete_ratio = delete_ratio;
      shape.null_ratio = 0.1;
      shape.columns = {0, 1, 2, 3, 4, 5, 6};
      shape.mixed = irs::IndexFeatures::Freq | irs::IndexFeatures::Norm;
      WriteSegment(*_writer, gen, shape, next_id);
    }
    _reader = _writer->GetSnapshot();
    _inputs = Segments(_reader);
    ASSERT_EQ(4, _inputs.size());
    ResetDocMap();
  }

  void ResetDocMap() {
    _doc_map.clear();
    for (const auto* input : _inputs) {
      _doc_map.emplace_back(input);
    }
  }

  std::unique_ptr<irs::MergePlan> MakeUnprepared(
    const tests::IndexDir& out, const irs::IndexFieldOptions& field_options,
    const irs::MergeProgress& progress, irs::MergeProgress makes_way = {}) {
    _id = irs::NextSegmentId(out.SegmentIds());
    _tracker = &out.Tracker(irs::FileName(_id));
    _options = {.field_options = &field_options};
    return std::make_unique<irs::MergePlan>(
      out.Directory(), *_tracker, _doc_map, _options, progress,
      /*presorted=*/true, std::move(makes_way));
  }

  std::unique_ptr<irs::MergePlan> MakePlan(
    const tests::IndexDir& out, const irs::IndexFieldOptions& field_options,
    size_t threads = 1, const irs::MergeProgress& progress = {},
    bool planned = true, irs::MergeProgress makes_way = {}) {
    auto plan =
      MakeUnprepared(out, field_options, progress, std::move(makes_way));
    EXPECT_TRUE(planned ? PreparePlan(*plan, threads)
                        : RunSetup(*plan, threads));
    EXPECT_EQ(planned ? irs::MergeStage::Work : irs::MergeStage::Prep,
              plan->Stage());
    return plan;
  }

  std::string MergedDifference(const tests::IndexDir& out,
                               irs::MergePlan& plan) {
    const auto segment =
      irs::OpenWritten(out.Directory(), *_tracker, _id, plan.Docs(),
                       plan.TakeColumns(), plan.TakeInputs(), {});
    if (!segment) {
      return "merged segment did not open";
    }
    const irs::SegmentView merged{*segment, nullptr, nullptr, 0};
    return FirstDifference(ExpectedMerge(_inputs), Dump(merged));
  }

  size_t _docs = 300;
  tests::IndexDir _dir = MemoryDir();
  std::unique_ptr<Writer> _writer;
  tests::Reader _reader;
  std::vector<const irs::SegmentView*> _inputs;
  irs::FunctionFieldOptions _plain{PlainColumns,
                                   tests::MakeNormColumnIdProvider(),
                                   duckdb::DEFAULT_ROW_GROUP_SIZE,
                                   {}};
  irs::FunctionFieldOptions _vectors{
    VectorColumns, tests::MakeNormColumnIdProvider(),
    duckdb::DEFAULT_ROW_GROUP_SIZE, VectorAnns()};
  irs::MergeDocMap _doc_map;
  irs::SegmentWriterOptions _options;
  uint64_t _id = 0;
  irs::FileTracker* _tracker = nullptr;
};

size_t Find(const irs::MergePlan& plan, MergeUnitKind kind,
            irs::field_id id = irs::field_limits::invalid()) {
  const auto units = plan.Units();
  const auto it = std::ranges::find_if(units, [&](const irs::MergeUnit& unit) {
    return unit.kind == kind &&
           (!irs::field_limits::valid(id) || unit.id == id);
  });
  EXPECT_NE(units.end(), it);
  return static_cast<size_t>(it - units.begin());
}

std::vector<size_t> StartReady(irs::MergeWork& work) {
  std::vector<size_t> started;
  while (const auto unit = work.Pick(AnyUnitFits)) {
    work.Start(*unit);
    started.push_back(*unit);
  }
  absl::c_sort(started);
  return started;
}

std::vector<size_t> UnitsOf(const irs::MergePlan& plan, MergeUnitKind kind) {
  std::vector<size_t> out;
  const auto units = plan.Units();
  for (size_t unit = 0; unit != units.size(); ++unit) {
    if (units[unit].kind == kind) {
      out.push_back(unit);
    }
  }
  return out;
}

void FinishNorms(irs::MergeWork& work, std::span<const size_t> norms) {
  for (size_t i = 0; i + 1 < norms.size(); ++i) {
    work.Finish(norms[i]);
    EXPECT_EQ(std::vector<size_t>{norms[i + 1]}, StartReady(work)) << i;
  }
  work.Finish(norms.back());
}

TEST_F(MergeExecutorTest,
       NormsChainWhileColumnsMergeAndPostingsWaitForTheCommit) {
  const auto out = MemoryDir();
  const auto plan = MakePlan(out, _plain);
  const auto norms = UnitsOf(*plan, MergeUnitKind::Norms);
  const auto columns = UnitsOf(*plan, MergeUnitKind::Column);
  ASSERT_GE(norms.size(), 2);
  ASSERT_EQ(7, columns.size());
  const auto columns_commit = Find(*plan, MergeUnitKind::ColumnsCommit);
  const auto norms_commit = Find(*plan, MergeUnitKind::NormsCommit);
  const auto postings = Find(*plan, MergeUnitKind::Postings);
  const auto index = Find(*plan, MergeUnitKind::Index);
  irs::MergeWork work{plan->Units(), plan->Ivf(), 4};
  auto first = columns;
  first.push_back(norms.front());
  absl::c_sort(first);
  EXPECT_EQ(first, StartReady(work));
  FinishNorms(work, norms);
  EXPECT_EQ(std::vector<size_t>{norms_commit}, StartReady(work));
  work.Finish(norms_commit);
  EXPECT_EQ(std::vector<size_t>{postings}, StartReady(work));
  work.Finish(postings);
  EXPECT_EQ(std::vector<size_t>{}, StartReady(work));
  for (const auto column : columns) {
    work.Finish(column);
  }
  EXPECT_EQ(std::vector<size_t>{columns_commit}, StartReady(work));
  work.Finish(columns_commit);
  EXPECT_EQ(std::vector<size_t>{index}, StartReady(work));
  work.Finish(index);
  EXPECT_TRUE(work.Done());
  ASSERT_TRUE(ExecutePlan(*plan));
  EXPECT_EQ("", MergedDifference(out, *plan));
}

TEST_F(MergeExecutorTest, ColumnsAndPostingsCarryTheirCost) {
  const auto out = MemoryDir();
  const auto plan = MakePlan(out, _plain);
  const auto units = plan->Units();
  for (const auto& unit : units) {
    if (unit.kind == MergeUnitKind::Column) {
      EXPECT_NE(0, unit.cost) << unit.id;
    }
  }
  EXPECT_NE(0, units[Find(*plan, MergeUnitKind::Postings)].cost);
}

TEST_F(MergeExecutorTest, VectorsBuildAfterTheColumnsCommitBeforePostings) {
  const auto out = MemoryDir();
  const auto plan = MakePlan(out, _vectors);
  const auto norms = UnitsOf(*plan, MergeUnitKind::Norms);
  const auto columns = UnitsOf(*plan, MergeUnitKind::Column);
  const auto columns_commit = Find(*plan, MergeUnitKind::ColumnsCommit);
  const auto norms_commit = Find(*plan, MergeUnitKind::NormsCommit);
  const auto ann = Find(*plan, MergeUnitKind::Ann);
  const auto postings = Find(*plan, MergeUnitKind::Postings);
  const auto index = Find(*plan, MergeUnitKind::Index);
  const auto units = plan->Units();
  EXPECT_EQ(
    1, std::ranges::count(units, MergeUnitKind::Ann, &irs::MergeUnit::kind));
  EXPECT_GT(units[ann].cost, 0);
  ASSERT_TRUE(plan->Ivf());
  irs::MergeWork work{units, plan->Ivf(), 4};
  StartReady(work);
  FinishNorms(work, norms);
  EXPECT_EQ(std::vector<size_t>{norms_commit}, StartReady(work));
  work.Finish(norms_commit);
  EXPECT_EQ(std::vector<size_t>{}, StartReady(work));
  for (const auto column : columns) {
    work.Finish(column);
  }
  EXPECT_EQ(std::vector<size_t>{columns_commit}, StartReady(work));
  work.Finish(columns_commit);
  EXPECT_EQ(std::vector<size_t>{ann}, StartReady(work));
  work.Finish(ann);
  EXPECT_EQ(std::vector<size_t>{postings}, StartReady(work));
  work.Finish(postings);
  EXPECT_EQ(std::vector<size_t>{index}, StartReady(work));

  if (!duckdb::FaultPoints::Arm("irs::MergeUnit::Skip")) {
    GTEST_SKIP() << "built without fault injection";
  }
  const absl::Cleanup disarm = [] {
    duckdb::FaultPoints::Disarm("irs::MergeUnit::Skip");
  };
  EXPECT_TRUE(ExecutePlan(*plan));
}

TEST_F(MergeExecutorTest, VectorUnitsWithoutIvfLeavePostingsFree) {
  irs::AnnFieldsByColumn hnsw_anns;
  hnsw_anns[kHnswColumn].push_back(kHnswColumn);
  irs::FunctionFieldOptions hnsw_only{
    [](irs::field_id id) {
      return id == kIvfColumn ? irs::ColumnOptions{} : VectorColumns(id);
    },
    tests::MakeNormColumnIdProvider(), duckdb::DEFAULT_ROW_GROUP_SIZE,
    std::move(hnsw_anns)};
  const auto out = MemoryDir();
  const auto plan = MakePlan(out, hnsw_only);
  ASSERT_FALSE(plan->Ivf());
  const auto norms_commit = Find(*plan, MergeUnitKind::NormsCommit);
  const auto postings = Find(*plan, MergeUnitKind::Postings);
  irs::MergeWork work{plan->Units(), plan->Ivf(), 4};
  StartReady(work);
  FinishNorms(work, UnitsOf(*plan, MergeUnitKind::Norms));
  EXPECT_EQ(std::vector<size_t>{norms_commit}, StartReady(work));
  work.Finish(norms_commit);
  EXPECT_EQ(std::vector<size_t>{postings}, StartReady(work));
}

TEST_F(MergeExecutorTest, FailedUnitStopsTheOthers) {
  if (!duckdb::FaultPoints::Arm("irs::MergeUnit")) {
    GTEST_SKIP() << "built without fault injection";
  }
  const absl::Cleanup disarm = [] {
    duckdb::FaultPoints::Disarm("irs::MergeUnit");
  };
  std::atomic<size_t> calls{0};
  const auto out = MemoryDir();
  const auto plan = MakePlan(out, _plain, 1, [&] {
    calls.fetch_add(1);
    return true;
  });
  const auto prepared = calls.load();
  EXPECT_THROW(std::ignore = ExecutePlan(*plan), irs::SqlException);
  duckdb::FaultPoints::Disarm("irs::MergeUnit");
  for (size_t unit = 0; unit != plan->Units().size(); ++unit) {
    EXPECT_FALSE(RunUnit(*plan, unit)) << unit;
  }
  EXPECT_EQ(prepared, calls.load());
}

TEST_F(MergeExecutorTest, NoUnitStartsAfterAFailure) {
  const auto merge = [&](const irs::MergeProgress& progress) {
    ResetDocMap();
    const auto out = MemoryDir();
    std::atomic_bool prepared{false};
    const auto plan = MakePlan(
      out, _plain, 1, [&] { return !prepared.load() || progress(); }, false);
    prepared.store(true);
    return ExecutePlan(*plan);
  };
  std::atomic<size_t> total{0};
  ASSERT_TRUE(merge([&] {
    total.fetch_add(1);
    return true;
  }));
  ASSERT_LT(2, total.load());
  for (const auto fail_at : {size_t{1}, total.load() / 2, total.load()}) {
    SCOPED_TRACE(fail_at);
    std::atomic<size_t> calls{0};
    EXPECT_FALSE(merge([&] { return calls.fetch_add(1) + 1 < fail_at; }));
    EXPECT_EQ(fail_at, calls.load());
  }
}

TEST_F(MergeExecutorTest, AnAbortedPlanRunsNoUnit) {
  std::atomic<size_t> calls{0};
  const auto out = MemoryDir();
  const auto plan = MakePlan(
    out, _plain, 1,
    [&] {
      calls.fetch_add(1);
      return true;
    },
    false);
  const auto prepared = calls.load();
  plan->Abort();
  EXPECT_FALSE(ExecutePlan(*plan));
  EXPECT_EQ(prepared, calls.load());
}

TEST_F(MergeExecutorTest, StoppedMergeFails) {
  std::atomic_bool executing{false};
  std::atomic<size_t> calls{0};
  const auto out = MemoryDir();
  const auto plan = MakePlan(
    out, _plain, 1, [&] { return !executing.load() || calls.fetch_add(1) < 3; },
    false);
  executing = true;
  EXPECT_FALSE(ExecutePlan(*plan));
}

TEST_F(MergeExecutorTest, SetupRunsInTheStatementOneInputPerStep) {
  const auto out = MemoryDir();
  std::atomic<const irs::MergePlan*> merging{nullptr};
  std::atomic<size_t> setup_steps{0};
  const auto plan = MakeUnprepared(out, _plain, [&] {
    if (merging.load()->Stage() == irs::MergeStage::Setup) {
      setup_steps.fetch_add(1);
    }
    return true;
  });
  merging = plan.get();
  const MergeSession session{4};
  ASSERT_TRUE(ExecuteMerge(session.Context(), *plan));
  EXPECT_EQ(_inputs.size(), setup_steps.load());
  EXPECT_EQ(duckdb::TaskScheduler::QueryThreads(session.Context()),
            plan->Threads());
  EXPECT_EQ("", MergedDifference(out, *plan));
}

TEST_F(MergeExecutorTest, ASetupStoppedBetweenInputsPlansNothing) {
  for (size_t stop_at = 1; stop_at <= _inputs.size(); ++stop_at) {
    SCOPED_TRACE(stop_at);
    ResetDocMap();
    const auto out = MemoryDir();
    std::atomic<size_t> calls{0};
    const auto plan = MakeUnprepared(
      out, _plain, [&] { return calls.fetch_add(1) + 1 < stop_at; });
    const MergeSession session{1};
    EXPECT_FALSE(ExecuteMerge(session.Context(), *plan));
    EXPECT_EQ(stop_at, calls.load());
    EXPECT_EQ(irs::MergeStage::Setup, plan->Stage());
  }
}

TEST_F(MergeExecutorTest, FailedMergeReleasesItsInputs) {
  if (!duckdb::FaultPoints::Arm("irs::ExecuteMerge")) {
    GTEST_SKIP() << "built without fault injection";
  }
  absl::Cleanup disarm = [] {
    duckdb::FaultPoints::Disarm("irs::ExecuteMerge");
  };
  const auto everything =
    irs::index_utils::MakePolicy(irs::index_utils::CompactionCount{});
  EXPECT_THROW(std::ignore = _writer->Compact(everything), irs::SqlException);
  EXPECT_EQ(4, _writer->GetSnapshot().size());
  std::move(disarm).Invoke();
  EXPECT_EQ(4, _writer->Compact(everything));
  EXPECT_EQ(1, _writer->GetSnapshot().size());
}

TEST_F(MergeExecutorTest, AMergeThatWaitsForAnotherEndsWithItsStatement) {
  if (!duckdb::FaultPoints::Arm("irs::ExecuteMerge::NoMemory")) {
    GTEST_SKIP() << "built without fault injection";
  }
  const absl::Cleanup disarm = [] {
    duckdb::FaultPoints::Disarm("irs::ExecuteMerge::NoMemory");
  };
  constexpr auto kBlocked = std::chrono::milliseconds{50};
  duckdb::StateWithBlockableTasks blocked;
  const auto other = std::make_shared<irs::MergeWaker>(blocked);
  const auto admission = irs::MergeAdmission::Get();
  ASSERT_TRUE(admission->Admit(other, true));
  const absl::Cleanup leave = [&] { admission->Leave(*other, true); };
  for (const bool cancelled : {true, false}) {
    SCOPED_TRACE(cancelled);
    ResetDocMap();
    const auto out = MemoryDir();
    const auto plan = MakeUnprepared(out, _plain, {});
    const MergeSession session{4};
    auto& context = session.Context();
    if (!cancelled) {
      context.SetDeadline(static_cast<duckdb::idx_t>(
        duckdb::TimePoint::Now() +
        duckdb::TimePoint::FromNanos(
          std::chrono::nanoseconds{kBlocked}.count())));
    }
    auto merge = std::async(std::launch::async,
                            [&] { return ExecuteMerge(context, *plan); });
    if (cancelled) {
      EXPECT_NE(merge.wait_for(kBlocked), std::future_status::ready);
      context.Interrupt();
    }
    EXPECT_THROW(std::ignore = merge.get(), irs::QueryCanceled);
  }
}

TEST_F(MergeExecutorTest, AMergeTakesAsManyWorkersAsItKeepsBusy) {
  std::function<void()> ask;
  bool waits = false;
  const auto out = MemoryDir();
  bool written = false;
  const auto plan = MakePlan(
    out, _plain, 4,
    [&] {
      if (waits) {
        const duckdb::TaskScheduler::BlockingScope blocking;
        absl::SleepFor(absl::Milliseconds(5));
      }
      if (ask) {
        std::exchange(ask, {})();
      }
      return true;
    },
    /*planned=*/true, [&] { return !written; });
  while (duckdb::PageResidency::ReadRecently()) {
    absl::SleepFor(absl::Milliseconds(10));
  }
  const MergeSession session{4};
  duckdb::StateWithBlockableTasks blocked;
  irs::MergeRun run{session.Context(), *plan, blocked};
  const auto woken = std::make_shared<duckdb::InterruptDoneSignalState>();
  const duckdb::InterruptState interrupt{std::weak_ptr{woken}};
  irs::MergeRun::Worker busy;
  std::deque<irs::MergeRun::Worker> others;
  const auto step_and_ask = [&] {
    auto answer = duckdb::SourceResultType::FINISHED;
    ask = [&] { answer = run.Step(others.emplace_back(), interrupt); };
    EXPECT_EQ(run.Step(busy, interrupt),
              duckdb::SourceResultType::HAVE_MORE_OUTPUT);
    EXPECT_FALSE(ask);
    ask = {};
    return answer;
  };
  duckdb::TaskScheduler scheduler;
  scheduler.SetThreads(1, 0);
  scheduler.RelaunchThreads();
  absl::Notification done;
  duckdb::TaskExecutor executor{
    scheduler, scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND)};
  executor.ScheduleTask(
    [&] {
      EXPECT_EQ(step_and_ask(), duckdb::SourceResultType::BLOCKED);
      EXPECT_EQ(step_and_ask(), duckdb::SourceResultType::HAVE_MORE_OUTPUT);
      while (others.back().item) {
        EXPECT_EQ(run.Step(others.back(), interrupt),
                  duckdb::SourceResultType::HAVE_MORE_OUTPUT);
      }
      waits = true;
      for (int i = 0; i < 4; ++i) {
        EXPECT_EQ(run.Step(busy, interrupt),
                  duckdb::SourceResultType::HAVE_MORE_OUTPUT);
      }
      EXPECT_EQ(step_and_ask(), duckdb::SourceResultType::BLOCKED);
      written = true;
      EXPECT_EQ(step_and_ask(), duckdb::SourceResultType::HAVE_MORE_OUTPUT);
      waits = false;
      for (bool over = false; !over;) {
        over = run.Step(busy, interrupt) == duckdb::SourceResultType::FINISHED;
        for (auto& other : others) {
          over &=
            run.Step(other, interrupt) == duckdb::SourceResultType::FINISHED;
        }
      }
      done.Notify();
    },
    "Merge");
  EXPECT_TRUE(done.WaitForNotificationWithTimeout(absl::Seconds(30)));
  executor.WorkOnTasks();
  EXPECT_EQ("", MergedDifference(out, *plan));
}

TEST_F(MergeExecutorTest, ThreadedMergesMatchTheInputs) {
  for (const size_t threads : {1, 2, 3, 8, 64}) {
    SCOPED_TRACE(threads);
    ResetDocMap();
    const auto out = MemoryDir();
    const auto plan = MakePlan(out, _plain, threads, {}, false);
    ASSERT_TRUE(ExecutePlan(*plan));
    EXPECT_EQ("", MergedDifference(out, *plan));
  }
}

TEST_F(MergeExecutorTest, ShuffledMergesMatchTheInputs) {
  for (const uint64_t seed : {1, 2, 3, 4, 5, 6, 7, 8}) {
    SCOPED_TRACE(seed);
    ResetDocMap();
    const auto out = MemoryDir();
    const auto plan = MakePlan(out, _plain, 1 + seed % 4, {}, false);
    const ShuffledUnits shuffle;
    ASSERT_TRUE(ExecutePlan(*plan));
    EXPECT_EQ("", MergedDifference(out, *plan));
  }
}

TEST_F(MergeExecutorTest, SerialShuffledMergesMatchTheInputs) {
  for (const uint64_t seed : {1, 2, 3, 4}) {
    SCOPED_TRACE(seed);
    ResetDocMap();
    const auto out = MemoryDir();
    const auto plan = MakePlan(out, _plain, seed, {}, false);
    const MergeSession serial{1};
    const ShuffledUnits shuffle;
    ASSERT_TRUE(ExecuteMerge(serial.Context(), *plan));
    EXPECT_EQ("", MergedDifference(out, *plan));
  }
}

TEST(MergeProfileTest, WallTimeReplacesTheSumOfSteps) {
  irs::MergeProfile profile;
  profile.Add(irs::MergeStep::Columns, 30);
  profile.Add(irs::MergeStep::Postings, 20);
  EXPECT_EQ(50, profile.TotalNanos());
  profile.SetWallNanos(35);
  EXPECT_EQ(35, profile.TotalNanos());
  EXPECT_EQ(30, profile.Nanos(irs::MergeStep::Columns));
  const auto copy = profile;
  EXPECT_EQ(35, copy.TotalNanos());
  irs::MergeProfile assigned;
  assigned = copy;
  EXPECT_EQ(20, assigned.Nanos(irs::MergeStep::Postings));
}

}  // namespace
