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

#include <iresearch/common/fault_points.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/search/filters/query_profile.hpp>
#include <iresearch/search/queries/docs_mask_query.hpp>
#include <iresearch/search/queries/posting_heads.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "connector/scan/scan_plan.hpp"
#include "connector/scan/scan_state.hpp"

namespace sdb::connector {

uint64_t RowsWanted(const ScanGlobalState& g) {
  const auto& search = g.Bind().search;
  return !search.wants_sorted || g.Ordered() ||
             absl::c_any_of(g.col_filters,
                            &ScanGlobalState::ColFilter::is_dynamic)
           ? search.rows_wanted
           : std::numeric_limits<uint64_t>::max();
}

namespace {

bool ChecksEveryRow(const ScanGlobalState& g, const ScanSegment& segment,
                    bool limited) {
  if (g.top_k || segment.skips || g.has_lookup_filter ||
      (g.Ordered() && !limited)) {
    return false;
  }
  auto checked = irs::field_limits::invalid();
  return absl::c_all_of(g.col_filters, [&](const auto& filter) {
    if (filter.is_dynamic) {
      return limited;
    }
    const auto other = std::exchange(checked, filter.field);
    return filter.type.IsJSONType() &&
           (!irs::field_limits::valid(other) || other == checked);
  });
}

}  // namespace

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
    const auto wanted = RowsWanted(g);
    const bool every = ChecksEveryRow(
      g, g.segments[seg_idx], wanted != std::numeric_limits<uint64_t>::max());
    const irs::PrepareContext ctx{
      .collector = collector,
      .thread = collector != nullptr ? l->thread_slot : 0,
      .workers = g.segments[seg_idx].workers,
      .needs_terms = g.needs_terms,
      .rows_to_check = every ? segment.Docs() : STANDARD_VECTOR_SIZE,
      .rows_wanted = wanted,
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

bool RunPrepareStage(duckdb::TableFunctionInput& input, ScanGlobalState& g,
                     ScanLocalState& l) {
  if (!g.stats_stage) {
    return true;
  }
  if (!g.stats_barrier.Released()) {
    absl::Cleanup abandon = [&g] { g.stats_barrier.Abandon(); };
    for (;;) {
      const auto seg = g.prepare_next.fetch_add(1, std::memory_order_relaxed);
      if (seg >= g.total_segments) {
        break;
      }
      EnsureSegmentQuery(g, &l, seg);
      SDB_IF_FAILURE("scan_prepare_fails_last_segment") {
        if (seg + 1 == g.total_segments) {
          THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
        }
      }
      if (g.stats_barrier.Arrive()) {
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
        g.stats_barrier.Release(input);
      }
    }
    std::move(abandon).Cancel();
    if (g.stats_barrier.Park(input)) {
      return false;
    }
    g.stats_barrier.Wait();
  }
  return !g.stats_barrier.Failed();
}

}  // namespace sdb::connector
