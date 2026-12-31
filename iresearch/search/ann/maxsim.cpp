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

#include "iresearch/search/ann/maxsim.hpp"

#include <absl/algorithm/container.h>
#include <roaring/bitset_util.h>

#include <algorithm>
#include <limits>
#include <optional>

#include "iresearch/search/ann/batch.hpp"
#include "iresearch/search/bitset/lazy.hpp"
#include "iresearch/utils/containers/empty_for.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/distance/array_kernels.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/sort/select.hpp"

namespace irs::ann {

void MaxSimCandidates::Search(uint32_t d, const SegmentView& segment,
                              const PrepareContext& ctx,
                              const VectorFilterOptions& opts, uint32_t effort,
                              std::span<const float> vectors,
                              std::span<const uint32_t> group_ends) {
  SDB_ASSERT(d != 0 && vectors.size() % d == 0);
  SDB_ASSERT(opts.maxsim_depth != 0);
  _bounds.clear();
  _group_first.assign(group_ends.size() + 1, 0);
  const auto* entries = segment.Base().Reader().Entries(opts.column_id);
  QueryBuilder::ptr inner;
  if (!entries || entries->Count() == 0 || vectors.empty() ||
      !PrepareInnerFilter(opts.inner, segment, ctx, inner)) {
    return;
  }
  std::optional<detail::LazyBitset> admitted;
  std::optional<detail::BitsetStorage> token_mask;
  if (inner) {
    admitted.emplace(detail::MakeDocSet(inner.get(), segment.Docs()));
    token_mask.emplace(entries->Count());
    auto* words = token_mask->Words();
    for (auto doc = admitted->Probe(doc_limits::kMin); !doc_limits::eof(doc);
         doc = admitted->Probe(doc + 1)) {
      roaring::internal::bitset_set_range(words, entries->First(doc),
                                          entries->End(doc));
    }
  }
  for (const auto doc : entries->InvalidRows()) {
    if (!admitted || admitted->Contains(doc)) {
      duckdb::ThrowMaxSimNullDocument();
    }
  }
  const TokenRows tokens{*entries, token_mask ? token_mask->Words() : nullptr};
  const QueryBatch batch{.vectors = vectors, .d = d, .tokens = &tokens};
  const auto count = batch.Size();
  SDB_ASSERT(!group_ends.empty() && group_ends.back() == count);
  const auto collectors = _tokens.Reset(count, opts.maxsim_depth,
                                        std::numeric_limits<score_t>::lowest());
  SearchBatch(segment, ctx, opts, batch, effort, collectors);
  size_t group = 0;
  uint32_t first = 0;
  for (const auto end : group_ends) {
    containers::EmptyFor(_excess, _excess.size());
    score_t base = 0;
    for (auto v = first; v < end; ++v) {
      auto& collector = collectors[v];
      auto hits = collector.Flush();
      if (hits.empty()) {
        continue;
      }
      if (hits.size() > collector.K()) {
        ordering::Select(hits.data(), hits.size(), collector.K(),
                         [](const ScoreDoc& a, const ScoreDoc& b) {
                           return a.score != b.score ? a.score > b.score
                                                     : a.doc < b.doc;
                         });
        hits = hits.first(collector.K());
      }
      score_t lowest = std::numeric_limits<score_t>::max();
      containers::EmptyFor(_best, hits.size());
      for (const auto& hit : hits) {
        lowest = std::min(lowest, hit.score);
        for (const auto doc : entries->RowsOf(hit.doc)) {
          if (admitted && !admitted->Contains(doc)) {
            continue;
          }
          auto [it, inserted] = _best.try_emplace(doc, hit.score);
          if (!inserted) {
            it->second = std::max(it->second, hit.score);
          }
        }
      }
      base += lowest;
      for (const auto& [doc, score] : _best) {
        _excess[doc] += score - lowest;
      }
    }
    const auto from = _bounds.size();
    for (const auto& [row, excess] : _excess) {
      _bounds.push_back({.doc = row, .upper = base + excess});
    }
    absl::c_sort(
      std::span{_bounds}.subspan(from),
      [](const MaxSimBound& l, const MaxSimBound& r) { return l.doc < r.doc; });
    _group_first[++group] = _bounds.size();
    first = end;
  }
}

}  // namespace irs::ann
