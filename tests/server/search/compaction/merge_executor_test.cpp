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
#include <absl/time/time.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <duckdb.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/memory_file_system.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/formats/column/segment_columns.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/iterators.hpp>
#include <iresearch/index/merge/doc_map.hpp>
#include <iresearch/index/merge/merge_executor.hpp>
#include <iresearch/index/merge/merge_plan.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <limits>
#include <numeric>
#include <span>
#include <thread>
#include <tuple>
#include <vector>

#include "connector/column_id.h"
#include "connector/search_sink_writer.hpp"
#include "gtest/gtest.h"
#include "hook_file_system.hpp"
#include "index/merge/support/parallel_merge.hpp"
#include "index_dir.hpp"

namespace {

using namespace sdb;
using namespace sdb::connector;

duckdb::DatabaseInstance& TestDb() {
  return ::irs::DuckDBEngine::Instance().instance();
}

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
    search::Features{},
    irs::analysis::TokenizerConfig{.config = irs::KeywordTokenizer::Options{}});
  return {.analyzer = gTokenizer->Acquire(TestContext()),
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
  irs::MergeDocMap doc_map{{irs::IResourceManager::gNoop}};
  for (const auto& segment : segments) {
    doc_map.emplace_back(&segment, irs::IResourceManager::gNoop);
  }
  return doc_map;
}

class MergeExecutorTest : public ::testing::Test {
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
    _options.sort = sort.empty()
                      ? nullptr
                      : std::make_shared<const std::vector<irs::SortKey>>(
                          std::move(sort));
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

  irs::WrittenSegment Compact(
    duckdb::shared_ptr<duckdb::DedicatedPool> pool = tests::merge::MergePool(1),
    const irs::MergeProgress& progress = {},
    irs::MergeProfile* profile = nullptr) {
    const auto reader = _dir.Read();
    auto doc_map = DocMapOf(reader);
    return irs::MergeSegments(_dir.Directory(),
                              irs::NextSegmentId(_dir.SegmentIds()), doc_map,
                              _options.Writer(), std::move(pool), progress,
                              profile);
  }

  static std::vector<int64_t> Read(const irs::SegmentView& segment,
                                   irs::field_id id) {
    std::vector<int64_t> out;
    const auto& columns = segment.Base().Columns();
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
      values.ToUnifiedFormat(take, format);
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
        const auto doc =
          static_cast<irs::doc_id_t>(row) + irs::doc_limits::min();
        if (!mask || !mask->Contains(doc)) {
          out.push_back(rowids[row]);
        }
      }
    }
    std::ranges::sort(out);
    return out;
  }

  std::vector<int64_t> Rows() const { return Rows(_dir.Read()); }

  static std::vector<std::tuple<irs::field_id, irs::bstring, int64_t>>
  Postings(std::span<const irs::SegmentView> reader) {
    std::vector<std::tuple<irs::field_id, irs::bstring, int64_t>> out;
    for (const auto& segment : reader) {
      const auto rowids = Read(segment, kGeneratedPKId);
      for (const auto id : segment.FieldIds()) {
        for (const auto* field : segment.Fields(id)) {
          for (auto it = field->iterator(); it->next();) {
            const irs::bstring term{it->value()};
            auto postings = it->postings(irs::IndexFeatures::None);
            const auto* mask = segment.Deleted();
            irs::doc_id_t docs[irs::doc_limits::kBlockSize];
            uint32_t freqs[irs::doc_limits::kBlockSize];
            while (const auto count = postings->NextDocs(docs, freqs)) {
              for (uint32_t i = 0; i < count; ++i) {
                if (!mask || !mask->Contains(docs[i])) {
                  out.emplace_back(id, term,
                                   rowids[docs[i] - irs::doc_limits::min()]);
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

TEST_F(MergeExecutorTest, MergesKeepEveryRow) {
  const auto before = Rows();
  ASSERT_EQ(4, _dir.Read().size());
  irs::MergeProfile profile;
  const auto merged = Compact(tests::merge::MergePool(1), {}, &profile);
  ASSERT_TRUE(merged.segment);
  EXPECT_GT(profile.TotalNanos(), 0);
  const auto view = merged.View();
  EXPECT_EQ(before, Rows({&view, 1}));
}

TEST_F(MergeExecutorTest, MergedPostingsKeepEveryRowsTerms) {
  const auto before = Postings();
  ASSERT_EQ(Rows().size(), before.size());
  const auto merged = Compact();
  ASSERT_TRUE(merged.segment);
  const auto view = merged.View();
  EXPECT_EQ(before, Postings({&view, 1}));
}

TEST_F(MergeExecutorTest, MergesNeedNoSchedulerWorker) {
  const auto before = Rows();
  const auto restore = PinWorkers(1, 1);
  const auto merged = Compact();
  ASSERT_TRUE(merged.segment);
  const auto view = merged.View();
  EXPECT_EQ(before, Rows({&view, 1}));
}

class NotifyTask final : public duckdb::Task {
 public:
  explicit NotifyTask(absl::Notification& done) : _done{done} {}

  duckdb::TaskExecutionResult Execute(duckdb::TaskExecutionMode) final {
    _done.Notify();
    return duckdb::TaskExecutionResult::TASK_FINISHED;
  }

 private:
  absl::Notification& _done;
};

TEST_F(MergeExecutorTest, UnitsLeaveTheSchedulerWorkersToOtherTasks) {
  const auto reader = _dir.Read();
  auto doc_map = DocMapOf(reader);
  std::atomic<bool> armed{false};
  std::atomic<std::thread::id> driver;
  std::atomic<bool> held{false};
  absl::Notification worker_inside;
  absl::Notification ran;
  const irs::MergeProgress progress = [&] {
    if (!armed.load()) {
      return true;
    }
    if (std::this_thread::get_id() == driver.load()) {
      worker_inside.WaitForNotificationWithTimeout(absl::Seconds(10));
    } else if (!held.exchange(true)) {
      worker_inside.Notify();
      ran.WaitForNotificationWithTimeout(absl::Seconds(10));
    }
    return true;
  };
  const auto out = MemoryDir();
  const auto planned = PlanOutput(out);
  const irs::SegmentWriterOptions options{};
  irs::MergePlan plan{out.Directory(), *planned.tracker, doc_map, options,
                      progress};
  ASSERT_TRUE(plan.Prepare(tests::merge::MergePool(1)));
  const auto restore = PinWorkers(1, 0);
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(TestDb());
  armed = true;
  bool merged = false;
  std::thread merge{[&] {
    driver = std::this_thread::get_id();
    merged = irs::ExecuteMerge(plan);
  }};
  EXPECT_TRUE(worker_inside.WaitForNotificationWithTimeout(absl::Seconds(10)));
  const auto producer = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  scheduler.ScheduleTask(*producer, duckdb::make_shared_ptr<NotifyTask>(ran));
  EXPECT_TRUE(ran.WaitForNotificationWithTimeout(absl::Seconds(5)));
  merge.join();
  EXPECT_TRUE(merged);
}

TEST_F(MergeExecutorTest, StoppedMergeKeepsTheInputs) {
  const auto before = Rows();
  std::atomic<size_t> calls{0};
  const auto merged = Compact(tests::merge::MergePool(1),
                              [&] { return calls.fetch_add(1) < 2; });
  EXPECT_FALSE(merged.segment);
  EXPECT_EQ(4, _dir.Read().size());
  EXPECT_EQ(before, Rows());
}

TEST_F(MergeExecutorTest, StopAtAnyPointFailsTheMerge) {
  const auto reader = _dir.Read();
  const auto merge = [&](const irs::MergeProgress& progress) {
    auto doc_map = DocMapOf(reader);
    const auto out = MemoryDir();
    const auto planned = PlanOutput(out);
    const irs::SegmentWriterOptions options{};
    irs::MergePlan plan{out.Directory(), *planned.tracker, doc_map, options,
                        progress};
    if (!plan.Prepare(tests::merge::MergePool(8))) {
      return false;
    }
    return irs::ExecuteMerge(plan);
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

TEST_F(MergeExecutorTest, SortedMergesInterleaveTheirInputs) {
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
  const auto merged = Compact(tests::merge::MergePool(1), {}, &profile);
  ASSERT_TRUE(merged.segment);
  EXPECT_GT(profile.Nanos(irs::MergeStep::Prepare), 0);
  const auto view = merged.View();
  EXPECT_EQ(before, Read(view, kGeneratedPKId));
  EXPECT_EQ(postings, Postings({&view, 1}));
}

TEST_F(MergeExecutorTest, SortedMergesPartitionOnTheirPool) {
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
  const auto merged = Compact(tests::merge::MergePool(4), {}, &profile);
  ASSERT_TRUE(merged.segment);
  EXPECT_GT(profile.Nanos(irs::MergeStep::Postings), 0);
  const auto view = merged.View();
  EXPECT_EQ(before, Read(view, kGeneratedPKId));
  EXPECT_EQ(postings, Postings({&view, 1}));
}

TEST_F(MergeExecutorTest, AnUnsortedInputFailsTheSortedMerge) {
  const std::vector<irs::SortKey> spec{{{.column = kGeneratedPKId}}};
  Reopen({});
  Insert(std::vector<int64_t>{1, 3, 5, 7});
  Insert(std::vector<int64_t>{6, 4, 2, 0});
  const auto reader = _dir.Read();
  auto doc_map = DocMapOf(reader);
  const auto out = MemoryDir();
  const auto planned = PlanOutput(out);
  const irs::SegmentWriterOptions options{.sort = &spec};
  irs::MergePlan plan{out.Directory(), *planned.tracker, doc_map, options, {}};
  ASSERT_TRUE(plan.Prepare(tests::merge::MergePool(4)));
  EXPECT_THROW(std::ignore = irs::ExecuteMerge(plan), irs::SqlException);
  EXPECT_TRUE(plan.Units().empty());
}

TEST_F(MergeExecutorTest, AnIncompleteOrderFailsTheSortedMerge) {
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
  EXPECT_THROW(tests::merge::PreparePlan(plan, tests::merge::MergePool(4)),
               irs::SqlException);
  EXPECT_TRUE(plan.Units().empty());
}

TEST_F(MergeExecutorTest, AFailedUnitStopsTheUnitsStillRunning) {
  if (!duckdb::FaultPoints::Arm("irs::MergeUnit")) {
    GTEST_SKIP() << "built without fault injection";
  }
  duckdb::FaultPoints::Disarm("irs::MergeUnit");
  const absl::Cleanup remove = [] {
    duckdb::FaultPoints::Disarm("irs::MergeUnit");
  };
  const auto reader = _dir.Read();
  const tests::merge::MergeSession session{4};
  for (const bool statement : {false, true}) {
    SCOPED_TRACE(statement ? "statement" : "pool");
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
    ASSERT_TRUE(statement ? tests::merge::PreparePlan(
                              plan, irs::MergeWorkersOf(session.Context()))
                          : tests::merge::PreparePlan(
                              plan, tests::merge::MergePool(1)));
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
      finished = plan.RunUnit(running);
    }};
    inside.WaitForNotification();
    duckdb::FaultPoints::Arm("irs::MergeUnit");
    if (statement) {
      EXPECT_THROW(std::ignore = irs::ExecuteMerge(session.Context(), plan),
                   irs::SqlException);
    } else {
      EXPECT_THROW(std::ignore = irs::ExecuteMerge(plan), irs::SqlException);
    }
    duckdb::FaultPoints::Disarm("irs::MergeUnit");
    failed.Notify();
    unit.join();
    EXPECT_FALSE(finished);
  }
}

TEST_F(MergeExecutorTest, UnitErrorReachesTheCaller) {
  const auto reader = _dir.Read();
  auto doc_map = DocMapOf(reader);
  const auto out = MemoryDir();
  NoIndexFileSystem failing_fs{out.Fs()};
  const tests::IndexDir failing{out.Db(), failing_fs, out.Root()};
  const auto planned = PlanOutput(failing);
  const irs::SegmentWriterOptions options{};
  irs::MergePlan plan{failing.Directory(), *planned.tracker, doc_map, options,
                      {}};
  ASSERT_TRUE(plan.Prepare(tests::merge::MergePool(1)));
  EXPECT_THROW(std::ignore = irs::ExecuteMerge(plan), irs::SqlException);
}

}  // namespace
