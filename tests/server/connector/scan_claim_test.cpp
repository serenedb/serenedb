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

#include <array>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/index/segment.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <memory>
#include <vector>

#include "app/embedded.h"
#include "connector/scan/scan_state.h"
#include "gtest/gtest.h"

namespace sdb::connector {
namespace {

duckdb::DuckDB NewDatabase(uint32_t threads) {
  duckdb::DBConfig config;
  config.options.maximum_threads = threads;
  return app::NewInstance(config);
}

TEST(ScanClaim, IvfWorkersSharePoolWithoutChangingUnits) {
  auto db = NewDatabase(8);
  duckdb::Connection con{db};
  const irs::Segment segment{
    1, 65536, 0,
    std::make_shared<const irs::SegmentReader>(
      *db.instance, std::vector<std::unique_ptr<irs::ColumnReader>>{})};
  const std::array views{irs::SegmentView{segment, nullptr, nullptr, 0}};
  ScanBindData bind;
  bind.relation.row_group_size = 4096;
  VectorScorerOptions vs{};
  vs.posting_size = 1024;
  vs.nprobe = 64;
  vs.top_k = 10;
  const auto plan = [&] {
    auto g = std::make_unique<ScanGlobalState>();
    g->scan = &bind;
    g->shape = ScanShape::Ann;
    g->vector_scorer = &vs;
    g->reader = views;
    g->total_segments = views.size();
    g->segment_order = {0};
    BuildClaimPlan(*g, *con.context);
    return g;
  };

  const auto first = plan();
  EXPECT_EQ(first->workers, 8U);
  EXPECT_EQ(first->units.Size(), 16U);
  {
    const auto second = plan();
    EXPECT_EQ(second->workers, 4U);
    EXPECT_EQ(second->units.Size(), 16U);
    const auto third = plan();
    ASSERT_EQ(third->workers, 2U);
    ASSERT_EQ(third->units.Size(), 16U);
    EXPECT_EQ(first->workers, 8U);

    std::array<ScanLocalState, 2> workers;
    std::array<uint32_t, 16> seen{};
    for (uint32_t i = 0; i != workers.size(); ++i) {
      auto& local = workers[i];
      local.worker = i;
      ASSERT_TRUE(ClaimUnit(*third, local));
      EXPECT_EQ(local.unit.rg_begin, i * 8);
    }
    for (auto& local : workers) {
      do {
        ASSERT_LT(local.unit.rg_begin, seen.size());
        EXPECT_EQ(local.unit.rg_end, local.unit.rg_begin + 1);
        ++seen[local.unit.rg_begin];
        FinishUnit(*third, local);
      } while (ClaimUnit(*third, local));
    }
    EXPECT_TRUE(third->units.Done());
    for (auto count : seen) {
      EXPECT_EQ(count, 1U);
    }
  }
  EXPECT_EQ(plan()->workers, 4U);
  vs.exact = true;
  const auto exact = plan();
  EXPECT_EQ(exact->workers, 8U);
  vs.exact = false;
  vs.nprobe = 4;
  const auto small = plan();
  EXPECT_EQ(small->workers, 1U);
  vs.nprobe = 64;
  EXPECT_EQ(plan()->workers, 4U);
  ASSERT_FALSE(con.Query("SET threads = 3")->HasError());
  EXPECT_EQ(plan()->workers, 3U);
}

TEST(ScanClaim, ScanBudgetIsLocalToScheduler) {
  auto db = NewDatabase(2);
  auto other = NewDatabase(4);
  auto& pool = duckdb::TaskScheduler::GetScheduler(*db.instance);
  auto& independent = duckdb::TaskScheduler::GetScheduler(*other.instance);
  using Budget = duckdb::TaskScheduler::ScanBudget;
  const Budget first{pool};
  const Budget second{pool};
  const Budget third{pool};
  EXPECT_EQ(first.MaxThreads(), 2U);
  EXPECT_EQ(second.MaxThreads(), 1U);
  EXPECT_EQ(third.MaxThreads(), 1U);
  EXPECT_EQ(Budget{independent}.MaxThreads(), 4U);
}

}  // namespace
}  // namespace sdb::connector
