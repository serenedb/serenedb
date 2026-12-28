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
#include <memory>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/segment.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "server/execution/index_scan/state.hpp"
#include "server/session/connection.hpp"
#include "server/storage/store_version.hpp"

namespace sdb::connector {
namespace {

class ScanClaim : public ::testing::Test {
 protected:
  ScanClaim() {
    Exec("SET GLOBAL threads = 8");
    _bind.relation.row_group_size = 4096;
    _vs.posting_size = 1024;
    _vs.nprobe = 64;
    _vs.top_k = 10;
  }
  ~ScanClaim() override {
    Exec("SET GLOBAL threads = " + std::to_string(_threads));
  }

  void Exec(const std::string& sql) {
    const auto result = _con.Query(sql);
    ASSERT_FALSE(result->HasError()) << sql << ": " << result->GetError();
  }

  std::unique_ptr<ScanGlobalState> Plan() {
    auto g = std::make_unique<ScanGlobalState>();
    g->scan = &_bind;
    g->view.version = &_version;
    g->shape = ScanShape::Ann;
    g->vector_scorer = &_vs;
    g->reader = _views;
    g->total_segments = _views.size();
    g->segment_order = {0};
    BuildClaimPlan(*g, *_con.context);
    return g;
  }

  const uint64_t _threads = irs::Runtime::Get().Scheduler().NumberOfThreads();
  duckdb::Connection _con;
  const irs::Segment _segment{
    1, 65536, 0,
    std::make_shared<const irs::SegmentReader>(
      std::vector<std::unique_ptr<irs::ColumnReader>>{})};
  const std::array<irs::SegmentView, 1> _views{
    irs::SegmentView{_segment, nullptr, nullptr, 0}};
  const search::StoreVersion _version;
  ScanBindData _bind;
  VectorScorerOptions _vs{};
};

TEST_F(ScanClaim, WorkersCoverEveryUnitOnce) {
  Exec("SET threads = 2");
  const auto plan = Plan();
  ASSERT_EQ(plan->workers, 2U);
  ASSERT_EQ(plan->units.Size(), 16U);
  std::array<ScanLocalState, 2> workers;
  std::array<uint32_t, 16> seen{};
  for (uint32_t i = 0; i != workers.size(); ++i) {
    auto& local = workers[i];
    local.worker = i;
    ASSERT_TRUE(ClaimUnit(*plan, local));
    EXPECT_EQ(local.unit.rg_begin, i * 8);
  }
  for (auto& local : workers) {
    do {
      ASSERT_LT(local.unit.rg_begin, seen.size());
      EXPECT_EQ(local.unit.rg_end, local.unit.rg_begin + 1);
      ++seen[local.unit.rg_begin];
      FinishUnit(*plan, local);
    } while (ClaimUnit(*plan, local));
  }
  EXPECT_TRUE(plan->units.Done());
  for (const auto count : seen) {
    EXPECT_EQ(count, 1U);
  }
}

TEST_F(ScanClaim, OtherSearchesDoNotChangeThePlan) {
  const auto first = Plan();
  const auto second = Plan();
  EXPECT_EQ(first->workers, 8U);
  EXPECT_EQ(second->workers, first->workers);
  EXPECT_EQ(second->units.Size(), first->units.Size());
}

TEST_F(ScanClaim, FewCodesKeepTheSegmentWhole) {
  _vs.nprobe = 4;
  const auto plan = Plan();
  EXPECT_EQ(plan->workers, 1U);
  EXPECT_EQ(plan->units.Size(), 1U);
}

}  // namespace
}  // namespace sdb::connector
