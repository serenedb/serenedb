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

#include <algorithm>
#include <cstdlib>
#include <stdexcept>
#include <utility>
#include <vector>

#include "iresearch/index/norm.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/queries/docs_mask.hpp"
#include "iresearch/search/scorers/column_collector.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/search/top/make.hpp"
#include "iresearch/search/top/root.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs {

inline uint64_t ExecuteTopK(
  std::span<const SegmentView> reader, const Filter& filter,
  const Scorer& scorer, size_t k, bool score_prune, std::span<ScoreDoc> hits,
  score_t seed = std::numeric_limits<score_t>::lowest(), bool seeding = false) {
  SDB_ASSERT(k == hits.size());

  auto& allocator = duckdb::Allocator::DefaultAllocator();
  StatsArena stats_arena{allocator};
  PreparedCollector collector_tree{filter, scorer, stats_arena, 1};
  TrackedVector<QueryBuilder::ptr> queries;
  queries.reserve(reader.size());
  for (auto& segment : reader) {
    queries.emplace_back(
      PrepareMasked(filter, segment, {.collector = collector_tree.Get()}));
  }
  collector_tree.Finish();

  std::atomic<score_t> score_threshold{seed};
  LoserScoreCollector collector{score_threshold, hits};
  ColumnArgsFetcher fetcher;
  for (uint32_t seg_idx = 0; seg_idx != queries.size(); ++seg_idx) {
    fetcher.Clear();
    auto& query = queries[seg_idx];
    collector.SetSegment(seg_idx);
    if (!query) {
      continue;
    }
    auto plan = top::MakeRoot(*query, {
                                        .scorer = scorer,
                                        .fetcher = fetcher,
                                        .prune = score_prune,
                                        .bounds = true,
                                        .seeding = seeding,
                                        .k = static_cast<uint32_t>(k),
                                      });
    if (!plan) {
      continue;
    }
    plan->Run(doc_limits::kMin, doc_limits::kEOF, collector);
  }

  collector.SortHits();
  return collector.TotalMatches();
}

}  // namespace irs
