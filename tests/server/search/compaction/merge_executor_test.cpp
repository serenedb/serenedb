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
#include <absl/strings/str_cat.h>
#include <absl/synchronization/notification.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <functional>
#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/memory_file_system.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/formats/posting/reader.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/iterators.hpp>
#include <iresearch/index/merge/doc_map.hpp>
#include <iresearch/index/merge/merge_executor.hpp>
#include <iresearch/index/merge/merge_plan.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <string_view>
#include <thread>
#include <tuple>
#include <vector>

#include "connector/column_id.h"
#include "connector/search_sink_writer.hpp"
#include "gtest/gtest.h"
#include "hook_file_system.hpp"
#include "index/merge/support/parallel_merge.hpp"
#include "index_dir.hpp"
#include "search/merge_registry.h"

namespace {

using namespace sdb;
using namespace sdb::connector;

duckdb::DatabaseInstance& TestDb() { return ::irs::Runtime::Get().Db(); }

tests::IndexDir MemoryDir() {
  static constinit std::atomic<uint64_t> gDirs{0};
  return {TestDb(),
          absl::StrCat(duckdb::MemoryFileSystem::PREFIX, "merge_executor/",
                       gDirs.fetch_add(1, std::memory_order_relaxed))};
}

duckdb::ClientContext& TestContext() {
  static auto* conn = new duckdb::Connection{TestDb()};
  return *conn->context;
}

[[nodiscard]] auto PinWorkers(duckdb::idx_t total, duckdb::idx_t external) {
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(TestDb());
  scheduler.SetThreads(total, external);
  scheduler.RelaunchThreads();
  return absl::Cleanup{[&scheduler] {
    const auto& config = duckdb::DBConfig::GetConfig(TestDb());
    scheduler.SetThreads(
      config.options.maximum_threads,
      duckdb::Settings::Get<duckdb::ExternalThreadsSetting>(config));
    scheduler.RelaunchThreads();
  }};
}

catalog::ColumnTokenizer KeywordTokenizer(irs::field_id) {
  static auto gTokenizer = std::make_shared<catalog::Tokenizer>(
    search::Features{}, irs::analysis::TokenizerOptions{
                          .config = irs::KeywordTokenizer::Options{}});
  return {.analyzer = irs::analysis::TokenizerPool::Acquire(
            gTokenizer->Bind(TestContext(), duckdb::LogicalType::VARCHAR),
            TestContext()),
          .features = irs::IndexFeatures::None};
}

constexpr ColumnId kValueColumn{1};

class NoIndexFileSystem final : public tests::HookFileSystem {
 public:
  using tests::HookFileSystem::HookFileSystem;

  void OnCreate(std::string_view name) final {
    if (name.ends_with(".idx")) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("cannot create ", name));
    }
  }
};

struct Planned {
  uint64_t id = 0;
  irs::FileTracker* tracker = nullptr;
};

Planned PlanOutput(const tests::IndexDir& out) {
  const auto id = irs::NextSegmentId(out.SegmentIds());
  return {.id = id, .tracker = &out.Tracker(irs::FileName(id))};
}

irs::MergeDocMap DocMapOf(std::span<const irs::SegmentView> segments) {
  irs::MergeDocMap doc_map;
  for (const auto& segment : segments) {
    doc_map.emplace_back(&segment);
  }
  return doc_map;
}

struct Finished {
  std::function<void()> Callback() {
    return [this] {
      thread = std::this_thread::get_id();
      done.Notify();
    };
  }

  bool Await() const {
    return done.WaitForNotificationWithTimeout(absl::Seconds(60));
  }

  absl::Notification done;
  std::atomic<std::thread::id> thread;
};

class EngineMergeExecutorTest : public ::testing::Test {
 protected:
  void SetUp() override {
    for (int64_t segment = 0; segment != 4; ++segment) {
      std::vector<int64_t> rowids(3000 + segment * 700);
      std::iota(rowids.begin(), rowids.end(), segment * 100000);
      Insert(rowids);
    }
  }

  void Reopen(std::vector<irs::SortKey> sort) {
    _dir.Clear();
    _options.sort =
      sort.empty()
        ? nullptr
        : std::make_shared<const std::vector<irs::SortKey>>(std::move(sort));
  }

  void Insert(std::span<const int64_t> rowids) {
    auto trx = _dir.Session(_options);
    {
      DuckDBSearchSinkInsertWriter sink{
        trx, KeywordTokenizer, std::array<ColumnId, 1>{kValueColumn},
        NoEntryInfoProvider(), catalog::PkColumnKind::Has};
      for (size_t first = 0; first < rowids.size();
           first += STANDARD_VECTOR_SIZE) {
        const auto n =
          std::min<size_t>(STANDARD_VECTOR_SIZE, rowids.size() - first);
        duckdb::Vector ids{duckdb::LogicalType::BIGINT, n};
        duckdb::Vector values{duckdb::LogicalType::VARCHAR, n};
        auto* id_data = duckdb::FlatVector::GetDataMutable<int64_t>(ids);
        auto* value_data =
          duckdb::FlatVector::GetDataMutable<duckdb::string_t>(values);
        for (size_t i = 0; i < n; ++i) {
          id_data[i] = rowids[first + i];
          value_data[i] = duckdb::StringVector::AddString(
            values, absl::StrCat("v", rowids[first + i] * 10));
        }
        sink.Init(n, &ids);
        sink.SwitchColumn(
          ColumnDescriptor{kValueColumn, duckdb::LogicalType::VARCHAR}, values,
          n);
        sink.Finish();
      }
    }
    _dir.Commit(trx);
  }

  std::optional<irs::WrittenSegment> Compact(
    size_t threads = 1, const irs::MergeProgress& progress = {},
    irs::MergeProfile* profile = nullptr) {
    const auto reader = _dir.Read();
    auto doc_map = DocMapOf(reader);
    const tests::merge::MergeSession session{threads};
    return irs::MergeSegments(session.Context(), _dir.Directory(),
                              irs::NextSegmentId(_dir.SegmentIds()), doc_map,
                              _options.Writer(), progress, profile);
  }

  std::unique_ptr<irs::RunningMerge> Start(
    const tests::merge::MergeSession& session, irs::MergeDocMap& doc_map,
    const tests::IndexDir& out, const irs::MergeProgress& progress = {}) {
    return std::make_unique<irs::RunningMerge>(
      session.Context(), out.Directory(), irs::NextSegmentId(out.SegmentIds()),
      doc_map, _options.Writer(), progress);
  }

  size_t CountProgress() {
    const auto reader = _dir.Read();
    auto doc_map = DocMapOf(reader);
    const auto out = MemoryDir();
    const tests::merge::MergeSession session{4};
    std::atomic<size_t> calls{0};
    const auto merge = Start(session, doc_map, out, [&] {
      calls.fetch_add(1);
      return true;
    });
    const auto merged = merge->Finish();
    EXPECT_TRUE(merged && merged->segment);
    return calls.load();
  }

  static std::vector<int64_t> Read(const irs::SegmentView& segment,
                                   irs::field_id id) {
    std::vector<int64_t> out;
    const auto& columns = segment.Base().Reader();
    const auto* column = columns.Column(id);
    if (!column) {
      return out;
    }
    irs::ReadContext ctx{columns};
    auto state = column->InitScan(ctx);
    irs::ColumnReader::VectorScratch scratch{column->Type()};
    uint64_t row = 0;
    while (row < column->RowCount()) {
      const auto take =
        std::min<uint64_t>(column->RowCount() - row, STANDARD_VECTOR_SIZE);
      auto& values = scratch.Reset();
      column->Scan(state, values, take);
      duckdb::UnifiedVectorFormat format;
      values.ToUnifiedFormat(format);
      const auto* data = duckdb::UnifiedVectorFormat::GetData<int64_t>(format);
      for (duckdb::idx_t i = 0; i < take; ++i) {
        out.push_back(data[format.sel->get_index(i)]);
      }
      row += take;
    }
    return out;
  }

  static std::vector<int64_t> Rows(std::span<const irs::SegmentView> reader) {
    std::vector<int64_t> out;
    for (const auto& segment : reader) {
      const auto rowids = Read(segment, kGeneratedPKId);
      EXPECT_EQ(segment.Docs(), rowids.size());
      const auto* mask = segment.Deleted();
      for (size_t row = 0; row < rowids.size(); ++row) {
        if (!mask || !mask->Contains(row)) {
          out.push_back(rowids[row]);
        }
      }
    }
    std::ranges::sort(out);
    return out;
  }

  std::vector<int64_t> Rows() const { return Rows(_dir.Read()); }

  static std::vector<std::tuple<irs::field_id, irs::bstring, int64_t>> Postings(
    std::span<const irs::SegmentView> reader) {
    std::vector<std::tuple<irs::field_id, irs::bstring, int64_t>> out;
    for (const auto& segment : reader) {
      const auto rowids = Read(segment, kGeneratedPKId);
      for (const auto id : segment.FieldIds()) {
        for (const auto* field : segment.Fields(id)) {
          const auto postings =
            irs::OpenPostings(*field, irs::IndexFeatures::None);
          for (auto it = field->iterator(); it->next();) {
            const irs::bstring term{it->value()};
            postings->Reset(it->cookie(), {});
            const auto* mask = segment.Deleted();
            irs::doc_id_t docs[irs::doc_limits::kBlockSize];
            uint32_t freqs[irs::doc_limits::kBlockSize];
            while (const auto count = postings->NextDocs(docs, freqs)) {
              for (uint32_t i = 0; i < count; ++i) {
                if (!mask || !mask->Contains(docs[i])) {
                  out.emplace_back(id, term, rowids[docs[i]]);
                }
              }
            }
          }
        }
      }
    }
    std::ranges::sort(out);
    return out;
  }

  std::vector<std::tuple<irs::field_id, irs::bstring, int64_t>> Postings()
    const {
    return Postings(_dir.Read());
  }

  tests::IndexDir _dir = MemoryDir();
  tests::IndexOptions _options;
};

TEST_F(EngineMergeExecutorTest, MergesKeepEveryRow) {
  const auto before = Rows();
  ASSERT_EQ(4, _dir.Read().size());
  irs::MergeProfile profile;
  const auto merged = Compact(1, {}, &profile);
  ASSERT_TRUE(merged && merged->segment);
  EXPECT_GT(profile.TotalNanos(), 0);
  const auto view = merged->View();
  EXPECT_EQ(before, Rows({&view, 1}));
}

TEST_F(EngineMergeExecutorTest, MergedPostingsKeepEveryRowsTerms) {
  const auto before = Postings();
  ASSERT_EQ(Rows().size(), before.size());
  const auto merged = Compact();
  ASSERT_TRUE(merged && merged->segment);
  const auto view = merged->View();
  EXPECT_EQ(before, Postings({&view, 1}));
}

TEST_F(EngineMergeExecutorTest, MergesNeedNoSchedulerWorker) {
  const auto before = Rows();
  const auto restore = PinWorkers(1, 1);
  const auto merged = Compact();
  ASSERT_TRUE(merged && merged->segment);
  const auto view = merged->View();
  EXPECT_EQ(before, Rows({&view, 1}));
}

TEST_F(EngineMergeExecutorTest, StoppedMergeKeepsTheInputs) {
  const auto before = Rows();
  std::atomic<size_t> calls{0};
  const auto merged = Compact(1, [&] { return calls.fetch_add(1) < 2; });
  EXPECT_FALSE(merged);
  EXPECT_EQ(4, _dir.Read().size());
  EXPECT_EQ(before, Rows());
}

TEST_F(EngineMergeExecutorTest, StopAtAnyPointFailsTheMerge) {
  const auto reader = _dir.Read();
  const auto merge = [&](const irs::MergeProgress& progress) {
    auto doc_map = DocMapOf(reader);
    const auto out = MemoryDir();
    const auto planned = PlanOutput(out);
    const irs::SegmentWriterOptions options{};
    irs::MergePlan plan{out.Directory(), *planned.tracker, doc_map, options,
                        progress};
    if (!tests::merge::RunSetup(plan, 8)) {
      return false;
    }
    return tests::merge::ExecutePlan(plan);
  };
  std::atomic<size_t> calls{0};
  ASSERT_TRUE(merge([&] {
    calls.fetch_add(1);
    return true;
  }));
  const auto total = calls.load();
  ASSERT_LT(8, total);
  for (const auto stop : {size_t{0}, total / 8, total / 4, total / 2}) {
    std::atomic<size_t> seen{0};
    EXPECT_FALSE(merge([&] { return seen.fetch_add(1) < stop; })) << stop;
  }
}

TEST_F(EngineMergeExecutorTest, SortedMergesInterleaveTheirInputs) {
  Reopen(std::vector<irs::SortKey>{{{.column = kGeneratedPKId}}});
  for (int64_t segment = 0; segment != 4; ++segment) {
    std::vector<int64_t> rowids(3000);
    for (size_t i = 0; i != rowids.size(); ++i) {
      rowids[i] = static_cast<int64_t>(i) * 4 + segment;
    }
    Insert(rowids);
  }
  const auto before = Rows();
  const auto postings = Postings();
  irs::MergeProfile profile;
  const auto merged = Compact(1, {}, &profile);
  ASSERT_TRUE(merged && merged->segment);
  EXPECT_GT(profile.Nanos(irs::MergeStep::Prepare), 0);
  const auto view = merged->View();
  EXPECT_EQ(before, Read(view, kGeneratedPKId));
  EXPECT_EQ(postings, Postings({&view, 1}));
}

TEST_F(EngineMergeExecutorTest, SortedMergesPartitionOnSeveralThreads) {
  Reopen(std::vector<irs::SortKey>{{{.column = kGeneratedPKId}}});
  for (int64_t segment = 0; segment != 6; ++segment) {
    std::vector<int64_t> rowids(3000);
    for (size_t i = 0; i != rowids.size(); ++i) {
      rowids[i] = static_cast<int64_t>(i) * 6 + segment;
    }
    Insert(rowids);
  }
  const auto before = Rows();
  const auto postings = Postings();
  irs::MergeProfile profile;
  const auto merged = Compact(4, {}, &profile);
  ASSERT_TRUE(merged && merged->segment);
  EXPECT_GT(profile.Nanos(irs::MergeStep::Postings), 0);
  const auto view = merged->View();
  EXPECT_EQ(before, Read(view, kGeneratedPKId));
  EXPECT_EQ(postings, Postings({&view, 1}));
}

TEST_F(EngineMergeExecutorTest, AnIncompleteOrderFailsTheSortedMerge) {
  if (!duckdb::FaultPoints::Arm("irs::KeyOrder::Finish")) {
    GTEST_SKIP() << "built without fault injection";
  }
  const absl::Cleanup remove = [] {
    duckdb::FaultPoints::Disarm("irs::KeyOrder::Finish");
  };
  const std::vector<irs::SortKey> spec{{{.column = kGeneratedPKId}}};
  Reopen(spec);
  Insert(std::vector<int64_t>{0, 2, 4, 6});
  Insert(std::vector<int64_t>{1, 3, 5, 7});
  const auto reader = _dir.Read();
  auto doc_map = DocMapOf(reader);
  const auto out = MemoryDir();
  const auto planned = PlanOutput(out);
  const irs::SegmentWriterOptions options{.sort = &spec};
  irs::MergePlan plan{out.Directory(), *planned.tracker, doc_map, options, {}};
  EXPECT_THROW(tests::merge::PreparePlan(plan, 4), irs::SqlException);
  EXPECT_TRUE(plan.Units().empty());
}

TEST_F(EngineMergeExecutorTest, AFailedUnitStopsTheUnitsStillRunning) {
  if (!duckdb::FaultPoints::Arm("irs::MergeUnit")) {
    GTEST_SKIP() << "built without fault injection";
  }
  duckdb::FaultPoints::Disarm("irs::MergeUnit");
  const absl::Cleanup remove = [] {
    duckdb::FaultPoints::Disarm("irs::MergeUnit");
  };
  const auto reader = _dir.Read();
  const tests::merge::MergeSession session{4};
  auto doc_map = DocMapOf(reader);
  std::atomic<std::thread::id> watched;
  size_t calls = 0;
  absl::Notification inside;
  absl::Notification failed;
  const irs::MergeProgress progress = [&] {
    if (std::this_thread::get_id() == watched.load() && ++calls == 2) {
      inside.Notify();
      failed.WaitForNotification();
    }
    return true;
  };
  const auto out = MemoryDir();
  const auto planned = PlanOutput(out);
  const irs::SegmentWriterOptions options{};
  irs::MergePlan plan{out.Directory(), *planned.tracker, doc_map, options,
                      progress};
  ASSERT_TRUE(tests::merge::PreparePlan(
    plan, duckdb::TaskScheduler::QueryThreads(session.Context())));
  const auto units = plan.Units();
  const auto column = absl::c_find_if(units, [](const irs::MergeUnit& unit) {
    return unit.kind == irs::MergeUnitKind::Column ||
           unit.kind == irs::MergeUnitKind::ColumnCopy;
  });
  ASSERT_NE(column, units.end());
  const auto running = static_cast<size_t>(column - units.begin());
  bool finished = true;
  std::thread unit{[&] {
    watched = std::this_thread::get_id();
    finished = tests::merge::RunUnit(plan, running);
  }};
  inside.WaitForNotification();
  duckdb::FaultPoints::Arm("irs::MergeUnit");
  EXPECT_THROW(
    std::ignore = tests::merge::ExecuteMerge(session.Context(), plan),
    irs::SqlException);
  duckdb::FaultPoints::Disarm("irs::MergeUnit");
  failed.Notify();
  unit.join();
  EXPECT_FALSE(finished);
}

TEST_F(EngineMergeExecutorTest, UnitErrorReachesTheCaller) {
  const auto reader = _dir.Read();
  auto doc_map = DocMapOf(reader);
  const auto out = MemoryDir();
  NoIndexFileSystem failing_fs{out.Fs()};
  const tests::IndexDir failing{out.Db(), failing_fs, out.Root()};
  const auto planned = PlanOutput(failing);
  const irs::SegmentWriterOptions options{};
  irs::MergePlan plan{
    failing.Directory(), *planned.tracker, doc_map, options, {}};
  ASSERT_TRUE(tests::merge::RunSetup(plan, 1));
  EXPECT_THROW(std::ignore = tests::merge::ExecutePlan(plan),
               irs::SqlException);
}

TEST_F(EngineMergeExecutorTest, AStartedMergeFinishesWithNoThreadDrivingIt) {
  const auto before = Rows();
  const auto reader = _dir.Read();
  auto doc_map = DocMapOf(reader);
  const auto out = MemoryDir();
  const tests::merge::MergeSession session{4};
  Finished finished;
  absl::Notification installed;
  const auto merge = Start(session, doc_map, out, [&] {
    installed.WaitForNotification();
    return true;
  });
  merge->OnFinished(finished.Callback());
  installed.Notify();
  ASSERT_TRUE(finished.Await());
  EXPECT_NE(std::this_thread::get_id(), finished.thread.load());
  const auto merged = merge->Finish();
  ASSERT_TRUE(merged && merged->segment);
  const auto view = merged->View();
  EXPECT_EQ(before, Rows({&view, 1}));
}

TEST_F(EngineMergeExecutorTest, AMergeReportsThePartsItPlannedAndFinished) {
  const auto reader = _dir.Read();
  auto doc_map = DocMapOf(reader);
  const auto out = MemoryDir();
  const tests::merge::MergeSession session{4};
  Finished finished;
  absl::Notification installed;
  std::unique_ptr<irs::RunningMerge> merge;
  std::atomic<bool> partial{false};
  merge = Start(session, doc_map, out, [&] {
    installed.WaitForNotification();
    const auto status = merge->Status();
    if (status.parts_done < status.parts_planned) {
      partial.store(true);
    }
    return true;
  });
  merge->OnFinished(finished.Callback());
  installed.Notify();
  ASSERT_TRUE(finished.Await());
  const auto status = merge->Status();
  EXPECT_TRUE(partial.load());
  EXPECT_LT(2, status.parts_planned);
  EXPECT_EQ(status.parts_planned, status.parts_done);
  EXPECT_LT(0, status.peak_memory);
  EXPECT_LE(status.memory, status.peak_memory);
  const auto merged = merge->Finish();
  ASSERT_TRUE(merged && merged->segment);
}

TEST_F(EngineMergeExecutorTest,
       ARegistryEntryDroppedUnfinishedUnlistsOnlyItself) {
  const auto reader = _dir.Read();
  auto doc_map = DocMapOf(reader);
  const auto out = MemoryDir();
  const tests::merge::MergeSession session{4};
  Finished finished;
  const auto merge = Start(session, doc_map, out);
  merge->OnFinished(finished.Callback());
  constexpr duckdb::idx_t kDatabase = 7;
  search::MergeRegistry registry;
  std::optional<search::MergeRegistry::Entry> first;
  std::optional<search::MergeRegistry::Entry> second;
  first.emplace(registry,
                search::MergeInfo{
                  .merge_id = 1, .database = kDatabase, .relation = 10},
                *merge);
  second.emplace(registry,
                 search::MergeInfo{
                   .merge_id = 2, .database = kDatabase, .relation = 20},
                 *merge);
  ASSERT_EQ(size_t{2}, registry.Running(kDatabase).size());
  first.reset();
  const auto rows = registry.Running(kDatabase);
  ASSERT_EQ(size_t{1}, rows.size());
  EXPECT_EQ(uint64_t{2}, rows[0].info.merge_id);
  EXPECT_EQ(duckdb::idx_t{20}, rows[0].info.relation);
  second.reset();
  EXPECT_TRUE(registry.Running(kDatabase).empty());
  ASSERT_TRUE(finished.Await());
  const auto merged = merge->Finish();
  ASSERT_TRUE(merged && merged->segment);
}

TEST_F(EngineMergeExecutorTest,
       AStartedMergeThatFailsCallsBackAndThrowsOnFinish) {
  const auto reader = _dir.Read();
  auto doc_map = DocMapOf(reader);
  const auto out = MemoryDir();
  NoIndexFileSystem failing_fs{out.Fs()};
  const tests::IndexDir failing{out.Db(), failing_fs, out.Root()};
  const tests::merge::MergeSession session{4};
  Finished finished;
  absl::Notification installed;
  auto merge = Start(session, doc_map, failing, [&] {
    installed.WaitForNotification();
    return true;
  });
  merge->OnFinished(finished.Callback());
  installed.Notify();
  ASSERT_TRUE(finished.Await());
  EXPECT_NE(std::this_thread::get_id(), finished.thread.load());
  EXPECT_THROW(std::ignore = merge->Finish(), irs::SqlException);
  merge.reset();
  EXPECT_TRUE(out.Files().empty());
}

TEST_F(EngineMergeExecutorTest, AStoppedStartedMergeCallsBackAndLeavesNoFiles) {
  const auto before = Rows();
  const auto stop = CountProgress() / 2;
  const auto reader = _dir.Read();
  auto doc_map = DocMapOf(reader);
  const auto out = MemoryDir();
  const tests::merge::MergeSession session{4};
  Finished finished;
  std::atomic<size_t> calls{0};
  auto merge =
    Start(session, doc_map, out, [&] { return calls.fetch_add(1) < stop; });
  merge->OnFinished(finished.Callback());
  ASSERT_TRUE(finished.Await());
  EXPECT_FALSE(merge->Finish());
  merge.reset();
  EXPECT_TRUE(out.Files().empty());
  EXPECT_EQ(before, Rows());
}

TEST_F(EngineMergeExecutorTest, ADroppedRunningMergeStopsAndLeavesNoFiles) {
  const auto reader = _dir.Read();
  auto doc_map = DocMapOf(reader);
  const auto out = MemoryDir();
  const tests::merge::MergeSession session{4};
  absl::Notification inside;
  absl::Notification release;
  std::atomic<bool> held{false};
  auto merge = Start(session, doc_map, out, [&] {
    if (!out.Files().empty() && !held.exchange(true)) {
      inside.Notify();
      release.WaitForNotification();
    }
    return true;
  });
  ASSERT_TRUE(inside.WaitForNotificationWithTimeout(absl::Seconds(60)));
  EXPECT_FALSE(out.Files().empty());
  std::thread drop{[&] { merge.reset(); }};
  release.Notify();
  drop.join();
  EXPECT_TRUE(out.Files().empty());
}

TEST_F(EngineMergeExecutorTest, AnIdleMergeWaitsWhileAnotherMergeHasAUnitOpen) {
  if (!duckdb::FaultPoints::Arm("irs::ExecuteMerge::NoMemory")) {
    GTEST_SKIP() << "built without fault injection";
  }
  const absl::Cleanup disarm = [] {
    duckdb::FaultPoints::Disarm("irs::ExecuteMerge::NoMemory");
  };
  const auto before = Rows();
  const auto reader = _dir.Read();
  auto first_map = DocMapOf(reader);
  auto second_map = DocMapOf(reader);
  const auto first_out = MemoryDir();
  const auto second_out = MemoryDir();
  const tests::merge::MergeSession first_session{4};
  const tests::merge::MergeSession second_session{4};
  absl::Notification inside;
  absl::Notification release;
  std::atomic_bool held{false};
  Finished second_finished;
  const auto first = Start(first_session, first_map, first_out, [&] {
    if (!held.exchange(true)) {
      inside.Notify();
      release.WaitForNotification();
    }
    return true;
  });
  ASSERT_TRUE(inside.WaitForNotificationWithTimeout(absl::Seconds(60)));
  const auto second = Start(second_session, second_map, second_out);
  second->OnFinished(second_finished.Callback());
  EXPECT_FALSE(
    second_finished.done.WaitForNotificationWithTimeout(absl::Seconds(1)));
  release.Notify();
  ASSERT_TRUE(second_finished.Await());
  const auto second_merged = second->Finish();
  const auto first_merged = first->Finish();
  ASSERT_TRUE(first_merged && first_merged->segment);
  ASSERT_TRUE(second_merged && second_merged->segment);
  const auto first_view = first_merged->View();
  const auto second_view = second_merged->View();
  EXPECT_EQ(before, Rows({&first_view, 1}));
  EXPECT_EQ(before, Rows({&second_view, 1}));
}

TEST_F(EngineMergeExecutorTest,
       IdleMergesStartNoPartWhileAMergeThatFitsNowhereWaits) {
  constexpr std::string_view kWait = "irs::MergeAdmission::Wait";
  if (!duckdb::FaultPoints::Arm("irs::MergeAdmission::Wait")) {
    GTEST_SKIP() << "built without fault injection";
  }
  const auto parked = absl::StrCat(kWait, ":parked");
  const auto resume = absl::StrCat(kWait, ":release");
  const absl::Cleanup disarm = [&] {
    duckdb::FaultPoints::Disarm(kWait);
    duckdb::FaultPoints::Disarm(parked);
    duckdb::FaultPoints::Disarm(resume);
    duckdb::FaultPoints::Disarm("irs::ExecuteMerge::NoMemory");
  };
  const auto before = Rows();
  const auto reader = _dir.Read();
  auto running_map = DocMapOf(reader);
  auto waiting_map = DocMapOf(reader);
  auto idle_map = DocMapOf(reader);
  const auto running_out = MemoryDir();
  const auto waiting_out = MemoryDir();
  const auto idle_out = MemoryDir();
  const tests::merge::MergeSession running_session{4};
  const tests::merge::MergeSession waiting_session{4};
  const tests::merge::MergeSession idle_session{4};
  absl::Notification inside;
  absl::Notification release;
  absl::Notification idle_started;
  std::atomic_bool held{false};
  std::array<Finished, 3> finished;
  const auto running = Start(running_session, running_map, running_out, [&] {
    if (!held.exchange(true)) {
      inside.Notify();
      release.WaitForNotification();
    }
    return true;
  });
  running->OnFinished(finished[0].Callback());
  const absl::Cleanup unblock = [&] {
    duckdb::FaultPoints::Arm(resume);
    if (!release.HasBeenNotified()) {
      release.Notify();
    }
  };
  ASSERT_TRUE(inside.WaitForNotificationWithTimeout(absl::Seconds(60)));
  ASSERT_TRUE(duckdb::FaultPoints::Arm("irs::ExecuteMerge::NoMemory"));
  const auto waiting = Start(waiting_session, waiting_map, waiting_out);
  waiting->OnFinished(finished[1].Callback());
  const auto deadline = absl::Now() + absl::Seconds(60);
  while (!duckdb::FaultPoints::Armed(parked) && absl::Now() < deadline) {
    absl::SleepFor(absl::Milliseconds(1));
  }
  ASSERT_TRUE(duckdb::FaultPoints::Armed(parked));
  duckdb::FaultPoints::Arm(resume);
  std::atomic_bool idle_stepped{false};
  const auto idle = Start(idle_session, idle_map, idle_out, [&] {
    if (!idle_stepped.exchange(true)) {
      idle_started.Notify();
    }
    return true;
  });
  idle->OnFinished(finished[2].Callback());
  EXPECT_FALSE(idle_started.WaitForNotificationWithTimeout(absl::Seconds(1)));
  release.Notify();
  for (auto& merge_finished : finished) {
    ASSERT_TRUE(merge_finished.Await());
  }
  for (auto* merge : {running.get(), waiting.get(), idle.get()}) {
    const auto merged = merge->Finish();
    ASSERT_TRUE(merged && merged->segment);
    const auto view = merged->View();
    EXPECT_EQ(before, Rows({&view, 1}));
  }
}

TEST_F(EngineMergeExecutorTest, MergesThatNeverFitTakeTurnsAndAllFinish) {
  if (!duckdb::FaultPoints::Arm("irs::ExecuteMerge::NoMemory")) {
    GTEST_SKIP() << "built without fault injection";
  }
  const absl::Cleanup disarm = [] {
    duckdb::FaultPoints::Disarm("irs::ExecuteMerge::NoMemory");
  };
  constexpr size_t kMerges = 3;
  const auto before = Rows();
  const auto reader = _dir.Read();
  std::vector<irs::MergeDocMap> doc_maps;
  std::vector<tests::IndexDir> outs;
  std::vector<std::unique_ptr<tests::merge::MergeSession>> sessions;
  std::array<Finished, kMerges> finished;
  std::vector<std::unique_ptr<irs::RunningMerge>> merges;
  doc_maps.reserve(kMerges);
  for (size_t i = 0; i != kMerges; ++i) {
    doc_maps.push_back(DocMapOf(reader));
    outs.push_back(MemoryDir());
    sessions.push_back(std::make_unique<tests::merge::MergeSession>(4));
  }
  for (size_t i = 0; i != kMerges; ++i) {
    merges.push_back(Start(*sessions[i], doc_maps[i], outs[i]));
    merges.back()->OnFinished(finished[i].Callback());
  }
  for (size_t i = 0; i != kMerges; ++i) {
    ASSERT_TRUE(finished[i].Await()) << i;
    const auto merged = merges[i]->Finish();
    ASSERT_TRUE(merged && merged->segment) << i;
    const auto view = merged->View();
    EXPECT_EQ(before, Rows({&view, 1})) << i;
  }
}

}  // namespace
