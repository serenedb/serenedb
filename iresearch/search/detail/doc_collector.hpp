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

#pragma once

#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <cstdlib>
#include <stdexcept>
#include <utility>
#include <vector>

#include "iresearch/index/norm.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/column_collector.hpp"
#include "iresearch/search/filters/boolean_filter.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/queries/docs_mask_query.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/search/top/make.hpp"
#include "iresearch/search/top/root.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/owned.hpp"
#include "iresearch/utils/query_memory.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

inline uint64_t ExecuteTopK(std::span<const SegmentView> reader,
                            const Filter& filter, const Scorer& scorer,
                            size_t k, bool score_prune,
                            std::span<ScoreDoc> hits) {
  SDB_ASSERT(k == hits.size());

  LocalBudget budget;
  StatsArena stats_arena{budget};
  PreparedCollector collector_tree{filter, scorer, stats_arena, 1};
  QueryMemory query_memory{budget};
  containers::Fixed<const QueryBuilder*> queries{query_memory, reader.size()};
  absl::Cleanup drop = [&] noexcept { DestroyEach(queries); };
  for (size_t i = 0; i != reader.size(); ++i) {
    queries[i] =
      PrepareMasked(filter, reader[i],
                    {.memory = query_memory, .collector = collector_tree.Get()})
        .release();
  }
  collector_tree.Finish();

  std::atomic<score_t> score_threshold{std::numeric_limits<score_t>::lowest()};
  LoserScoreCollector collector{score_threshold, hits,
                                TrackedAllocator<>{budget}};
  PlanMemory plan_memory{budget};
  ColumnArgsFetcher fetcher{TrackedAllocator<>{budget}};
  for (uint32_t seg_idx = 0; seg_idx != queries.size(); ++seg_idx) {
    fetcher.Clear();
    plan_memory.Rewind();
    const auto* query = queries[seg_idx];
    collector.SetSegment(seg_idx);
    if (!query) {
      continue;
    }
    auto plan = top::MakeRoot(*query, {
                                        .memory = plan_memory,
                                        .scorer = scorer,
                                        .fetcher = fetcher,
                                        .prune = score_prune,
                                        .bounds = true,
                                        .k = static_cast<uint32_t>(k),
                                      });
    if (!plan) {
      continue;
    }
    plan->Run(doc_limits::min(), doc_limits::eof(), collector);
  }

  collector.SortHits();
  return collector.TotalMatches();
}

}  // namespace irs
