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

#include <absl/cleanup/cleanup.h>

#include <iresearch/common/fault_points.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/search/filters/query_profile.hpp>
#include <iresearch/search/queries/docs_mask_query.hpp>
#include <iresearch/search/queries/posting_heads.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "connector/scan/scan_plan.hpp"
#include "connector/scan/scan_state.hpp"

namespace sdb::connector {

const irs::QueryBuilder& EnsureSegmentQuery(ScanGlobalState& g,
                                            ScanLocalState* l,
                                            uint32_t seg_idx) {
  g.segments[seg_idx].prepare.Call([&] {
    irs::PrepareCollector* collector = nullptr;
    if (g.collector) {
      SDB_ASSERT(l);
      if (l->thread_slot == std::numeric_limits<uint32_t>::max()) {
        l->thread_slot = g.thread_slots.fetch_add(1, std::memory_order_relaxed);
        SDB_ASSERT(l->thread_slot < g.collect_threads);
      }
      collector = g.collector->Get();
    }
    const auto& segment = g.reader[seg_idx];
    const auto parallel = irs::On(*g.client_context);
    const irs::PrepareContext ctx{
      .collector = collector,
      .thread = collector != nullptr ? l->thread_slot : 0,
      .needs_terms = g.needs_terms,
      .profile = g.profile ? &g.profile->Query() : nullptr,
      .parallel = parallel};
    const auto index_only = g.ClaimedIndexOnly();
    const auto& filter = !UsesColumnForms(g, segment) ? *g.filter
                         : index_only                 ? *index_only
                                                      : MatchAllFilter();
    g.queries[seg_idx] = g.vector_scorer == nullptr
                           ? irs::PrepareMasked(filter, segment, ctx)
                           : irs::PrepareFilter(*g.filter, segment, ctx);
    if (g.head_prefetch_min != 0) {
      irs::PrefetchPostingHeads(*g.queries[seg_idx], g.head_prefetch_min);
    }
  });
  return *g.queries[seg_idx];
}

bool LeavesStage(duckdb::TableFunctionInput& input, ScanStage& stage) {
  if (stage.waiting != 0 || !ScanBarrier::CanPark(input) ||
      (!duckdb::TaskScheduler::ShouldYield() &&
       !SDB_FAILURE_ARMED("scan_stage_yields"))) {
    return false;
  }
  stage.parks = true;
  if (stage.waiting != 0) {
    return false;
  }
  input.async_result = duckdb::AsyncResultType::HAVE_MORE_OUTPUT;
  return true;
}

bool RunStage(duckdb::TableFunctionInput& input, ScanStage& stage,
              absl::FunctionRef<StageShare()> work,
              absl::FunctionRef<void()> finish) {
  auto& barrier = stage.barrier;
  if (!barrier.Released()) {
    absl::Cleanup abandon = [&barrier] { barrier.Abandon(); };
    const auto share = work();
    if (share == StageShare::Last) {
      finish();
      barrier.Release(input);
    }
    std::move(abandon).Cancel();
    if (share == StageShare::None) {
      return false;
    }
    ++stage.waiting;
    if (!stage.parks || !ScanBarrier::CanPark(input)) {
      barrier.Wait();
    } else if (--stage.waiting; barrier.Park(input)) {
      return false;
    }
  }
  return barrier.Passed();
}

bool RunStage(duckdb::TableFunctionInput& input, const ScanGlobalState& g,
              ScanStage& stage, uint32_t total,
              absl::FunctionRef<void(uint32_t)> run,
              absl::FunctionRef<void()> finish) {
  const auto work = [&] {
    for (;;) {
      const auto i = stage.next.fetch_add(1, std::memory_order_relaxed);
      if (i >= total) {
        return StageShare::Some;
      }
      g.client_context->InterruptCheck();
      run(i);
      if (stage.barrier.Arrive(total)) {
        return StageShare::Last;
      }
      if (LeavesStage(input, stage)) {
        return StageShare::None;
      }
    }
  };
  return RunStage(input, stage, work, finish);
}

bool RunPrepareStage(duckdb::TableFunctionInput& input, ScanGlobalState& g,
                     ScanLocalState& l) {
  if (!g.stats_stage) {
    return true;
  }
  const auto segments = static_cast<uint32_t>(g.total_segments);
  const auto prepare = [&](uint32_t seg) {
    EnsureSegmentQuery(g, &l, seg);
    SDB_IF_FAILURE("scan_prepare_fails_last_segment") {
      if (seg + 1 == segments) {
        THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
      }
    }
  };
  return RunStage(input, g, g.stats, segments, prepare, [&] {
    if (g.collector) {
      const auto start = g.profile ? duckdb::TimePoint::Now() : 0;
      g.collector->Finish();
      if (g.profile) {
        g.profile->AddStats(ElapsedTicks(start));
      }
      if (g.ScanExplain()) {
        g.filter->ExplainStats(g.collector->Get(), g.explain_stats);
      }
    }
  });
}

}  // namespace sdb::connector
