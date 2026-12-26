////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2020 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrei Lobov
////////////////////////////////////////////////////////////////////////////////

#include "ngram_similarity_filter.hpp"

#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/collectors.hpp"
#include "iresearch/search/filters/term_filter.hpp"
#include "iresearch/search/queries/ngram_similarity_query.hpp"
#include "iresearch/search/queries/term_query.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {

size_t MinMatchCount(size_t terms_count, float threshold) noexcept {
  threshold = std::clamp(threshold, 0.f, 1.f);
  return std::clamp(
    static_cast<size_t>(std::ceil(static_cast<float>(terms_count) * threshold)),
    size_t{1}, terms_count);
}

namespace {

QueryBuilder::ptr PrepareNGrams(const SegmentView& segment,
                                const PrepareContext& ctx,
                                const TermReader* field,
                                const std::vector<irs::bstring>& ngrams,
                                float threshold, score_t boost) {
  SDB_ASSERT(!ngrams.empty());
  const auto terms_count = ngrams.size();
  const auto min_match_count = MinMatchCount(terms_count, threshold);

  if (terms_count == 1) {
    return ByTerm::PrepareSegment(segment, ctx, field, ngrams.front());
  }

  auto* ngram_collector =
    ctx.collector ? &irs::utils::downCast<SlotsCollector>(*ctx.collector)
                  : nullptr;

  if (!field) {
    return QueryBuilder::Empty();
  }

  NGramState state;
  state.reader = field;
  if (!detail::ResolvePhrase(field, state.handles)) {
    return QueryBuilder::Empty();
  }

  if (ngram_collector) {
    ngram_collector->Field(ctx.thread).Collect(*field);
  }

  state.metas.reserve(terms_count);
  state.positions.reserve(terms_count);

  size_t term_idx = 0;
  auto term = field->iterator();
  for (const auto& ngram : ngrams) {
    if (term->seek(ngram)) {
      state.positions.emplace_back(term->positions());
      const auto& meta = state.metas.emplace_back(term->cookie());
      if (ngram_collector) {
        ngram_collector->Term(ctx.thread, term_idx).Collect(meta);
      }
    }
    ++term_idx;
    if (!ngram_collector &&
        state.metas.size() + (terms_count - term_idx) < min_match_count) {
      return QueryBuilder::Empty();
    }
  }

  if (state.metas.size() < min_match_count) {
    return QueryBuilder::Empty();
  }

  if (state.metas.size() == 1) {
    return MakeTermQuery(segment, field, state.metas.front(), ctx.boost * boost,
                         ctx.Record(), false, state.positions.front());
  }

  auto query = std::make_unique<NGramSimilarityQuery>(
    segment, min_match_count, terms_count, std::move(state), ctx.boost * boost);
  query->SetStats(ctx.Record());
  return query;
}

}  // namespace

QueryBuilder::ptr ByNGramSimilarity::PrepareSegment(
  const SegmentView& segment, const PrepareContext& ctx) const {
  return PrepareField(segment, ctx, [&](const TermReader* reader) {
    return PrepareNGrams(segment, ctx, reader, options().ngrams,
                         options().threshold, GetBoost());
  });
}

PrepareCollector::ptr ByNGramSimilarity::MakeCollectorImpl(
  const Scorer* scorer, StatsArena& stats, uint32_t threads) const {
  const auto& ngrams = options().ngrams;
  const auto terms_count = ngrams.size();
  SDB_ASSERT(irs::field_limits::valid(field().id));
  if (terms_count == 1) {
    return std::make_unique<ByTermsCollector>(scorer, 1, stats, threads);
  }
  return std::make_unique<SlotsCollector>(scorer, terms_count, stats, threads);
}

void ByNGramSimilarity::ExplainStats(const PrepareCollector* collector,
                                     explain::StatsIndex& out) const {
  if (collector == nullptr) {
    return;
  }
  const auto& ngrams = options().ngrams;
  collector->Describe(
    field(), [&](size_t i) { return bytes_view{ngrams[i]}; }, out);
}

}  // namespace irs
