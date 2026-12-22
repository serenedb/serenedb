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

#include <absl/strings/str_cat.h>

#include <atomic>
#include "iresearch/utils/error/exception.hpp"
#include "server/storage/merge_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include <stdexcept>
#include <string>
#include <tuple>
#include <vector>

#include "tests/iresearch/index/merge/support/term_split.hpp"
#include "tests/server/storage/merge_session.hpp"

namespace sdb::test {
namespace {

using namespace ::tests::merge;
using irs::MergeUnitKind;

class TermSplitStatementTest : public TermSplitTest {};

SegmentPtr MergeInto(duckdb::ClientContext& context,
                     const ::tests::IndexDir& out,
                     std::span<const irs::SegmentView* const> inputs,
                     const irs::SegmentWriterOptions& options,
                     const irs::MergeProgress& progress = {}) {
  auto doc_map = irs::MakeMergeDocMap(inputs);
  return Own(irs::RunningMerge{context, out.Directory(),
                               irs::NextSegmentId(out.SegmentIds()), doc_map,
                               options, progress}
               .Finish());
}

TEST_F(TermSplitStatementTest, StoppedStatementsFailAndLeaveNoPartFiles) {
  Open();
  AddSegments(6);
  const auto inputs = Snapshot();
  const irs::SegmentWriterOptions options{.field_options = &_field_options};
  const MergeSession session{4};
  std::atomic_size_t total{0};
  const auto merged = MergeInto(session.Context(), MemoryDir(), inputs, options,
                                [&] { return ++total != 0; });
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ("", FirstDifference(ExpectedMerge(inputs), Dump(*merged)));
  for (const auto stop_at :
       {size_t{1}, total / 4, total / 2, total * 3 / 4, total - 1}) {
    SCOPED_TRACE(stop_at);
    const auto out = MemoryDir();
    std::atomic_size_t calls{0};
    EXPECT_EQ(nullptr, MergeInto(session.Context(), out, inputs, options,
                                 [&] { return ++calls < stop_at; }));
    EXPECT_EQ(std::vector<std::string>{}, out.Files());
    EXPECT_EQ(std::vector<std::string>{}, MergePartFiles());
  }
}

TEST_F(TermSplitStatementTest,
       AThrowingStepFailsItsStatementAndLeavesNoPartFiles) {
  Open();
  AddSegments(6);
  const auto inputs = Snapshot();
  const irs::SegmentWriterOptions options{.field_options = &_field_options};
  const MergeSession session{4};
  std::atomic_size_t total{0};
  ASSERT_NE(nullptr, MergeInto(session.Context(), MemoryDir(), inputs, options,
                               [&] { return ++total != 0; }));
  for (const auto throw_at : {total / 4, total / 2, total * 3 / 4, total - 1}) {
    SCOPED_TRACE(throw_at);
    const auto out = MemoryDir();
    std::atomic_size_t calls{0};
    EXPECT_THROW(
      std::ignore = MergeInto(session.Context(), out, inputs, options,
                              [&] {
                                if (++calls == throw_at) {
                                  throw std::runtime_error{"stop"};
                                }
                                return true;
                              }),
      std::runtime_error);
    EXPECT_EQ(std::vector<std::string>{}, out.Files());
    EXPECT_EQ(std::vector<std::string>{}, MergePartFiles());
  }
  const auto merged =
    MergeInto(session.Context(), MemoryDir(), inputs, options);
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ("", FirstDifference(ExpectedMerge(inputs), Dump(*merged)));
}

TEST_F(TermSplitStatementTest, AnInterruptedStatementLeavesNoPartFiles) {
  Open();
  AddSegments(6);
  const auto inputs = Snapshot();
  const irs::SegmentWriterOptions options{.field_options = &_field_options};
  const MergeSession session{4};
  std::atomic_size_t total{0};
  ASSERT_NE(nullptr, MergeInto(session.Context(), MemoryDir(), inputs, options,
                               [&] { return ++total != 0; }));
  const auto traced = MemoryDir();
  StepRecorder recorder;
  auto& plan = MakePlan(traced, inputs, nullptr, recorder.Progress());
  ASSERT_TRUE(
    RunSetup(plan, duckdb::TaskScheduler::QueryThreads(session.Context())));
  ASSERT_EQ(4, plan.Threads());
  ASSERT_TRUE(recorder.Drive(plan));
  const auto running_steps = recorder.LargestSteps(plan.Threads());
  ASSERT_GT(total - total / 2, running_steps);
  const auto out = MemoryDir();
  std::atomic_size_t calls{0};
  std::atomic_size_t after{0};
  EXPECT_THROW(std::ignore = MergeInto(session.Context(), out, inputs, options,
                                       [&] {
                                         if (++calls == total / 2) {
                                           session.Context().Interrupt();
                                         } else if (calls > total / 2) {
                                           ++after;
                                         }
                                         return true;
                                       }),
               duckdb::InterruptException);
  EXPECT_GE(running_steps, after.load());
  EXPECT_EQ(std::vector<std::string>{}, out.Files());
  EXPECT_EQ(std::vector<std::string>{}, MergePartFiles());
}

TEST_F(TermSplitStatementTest, AnInterruptStopsTheStatementAtTheEndOfItsStep) {
  Open();
  AddSegments(3);
  const auto inputs = Snapshot();
  const irs::SegmentWriterOptions options{.field_options = &_field_options};
  const auto traced = MemoryDir();
  StepRecorder recorder;
  {
    const MergeSession session{1};
    auto& plan = MakePlan(traced, inputs, nullptr, recorder.Progress());
    ASSERT_TRUE(
      RunSetup(plan, duckdb::TaskScheduler::QueryThreads(session.Context())));
    ASSERT_EQ(1, plan.Threads());
    ASSERT_TRUE(recorder.Drive(plan));
  }
  ASSERT_LT(10, recorder.Calls());
  ASSERT_LT(0, recorder.RestOfStep(recorder.Calls() - 2));
  for (size_t interrupt_at = 2; interrupt_at <= recorder.Calls();
       ++interrupt_at) {
    SCOPED_TRACE(interrupt_at);
    const MergeSession session{1};
    const auto out = MemoryDir();
    size_t calls = 0;
    size_t after = 0;
    EXPECT_THROW(
      std::ignore = MergeInto(session.Context(), out, inputs, options,
                              [&] {
                                if (++calls == interrupt_at) {
                                  session.Context().Interrupt();
                                } else if (calls > interrupt_at) {
                                  ++after;
                                }
                                return true;
                              }),
      duckdb::InterruptException);
    EXPECT_EQ(recorder.RestOfStep(interrupt_at - 1), after);
    EXPECT_EQ(std::vector<std::string>{}, out.Files());
  }
}

TEST_F(TermSplitStatementTest, ParkedTasksWakeWhenTheUnitRunningAloneFails) {
  Open();
  AddSegments(6);
  const auto inputs = Snapshot();
  const irs::SegmentWriterOptions options{.field_options = &_field_options};
  const MergeSession session{8};
  const auto traced = MemoryDir();
  StepRecorder recorder;
  auto& plan = MakePlan(traced, inputs, nullptr, recorder.Progress());
  ASSERT_TRUE(
    RunSetup(plan, duckdb::TaskScheduler::QueryThreads(session.Context())));
  ASSERT_LT(1, plan.Threads());
  ASSERT_TRUE(recorder.Drive(plan));
  const auto alone = recorder.CallsOf([&](irs::StageUnit unit) {
    return unit.stage == irs::MergeStage::Prep
             ? plan.PrepUnits()[unit.unit].group == irs::kPlanGroup
             : plan.Units()[unit.unit].kind == MergeUnitKind::Index;
  });
  ASSERT_EQ(3, alone.size());
  ASSERT_FALSE(TermParts(plan).empty());
  for (const auto at : alone) {
    for (const bool throws : {false, true}) {
      SCOPED_TRACE(absl::StrCat(at, throws ? ", throws" : ", stops"));
      const auto out = MemoryDir();
      std::atomic_size_t calls{0};
      const auto merge = [&] {
        return MergeInto(session.Context(), out, inputs, options, [&] {
          if (++calls != at + 1) {
            return true;
          }
          if (throws) {
            throw std::runtime_error{"stop"};
          }
          return false;
        });
      };
      if (throws) {
        EXPECT_THROW(std::ignore = merge(), std::runtime_error);
      } else {
        EXPECT_EQ(nullptr, merge());
      }
      EXPECT_EQ(at + 1, calls.load());
      EXPECT_EQ(std::vector<std::string>{}, out.Files());
      EXPECT_EQ(std::vector<std::string>{}, MergePartFiles());
    }
  }
}

}  // namespace
}  // namespace sdb::test
