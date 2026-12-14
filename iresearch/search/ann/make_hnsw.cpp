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

#include <algorithm>
#include <limits>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/search/ann/family.hpp"
#include "iresearch/search/detail/column_collector.hpp"
#include "iresearch/search/queries/hnsw_query.hpp"
#include "iresearch/search/scorers/all_docs_score.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/search/scorers/score_provider.hpp"
#include "iresearch/search/scorers/scorer.hpp"

namespace irs::ann {
namespace {

class HnswHits : public Root {
 public:
  HnswHits(const HnswQuery& query, std::vector<ScoreDoc>&& hits,
           std::vector<score_t>&& spreads, irs::detail::TableFilter* filter,
           score_t left_out, ColumnArgsFetcher& fetcher,
           const irs::detail::ScoreArgs& args)
    : _query{query},
      _hits{std::move(hits)},
      _spreads{std::move(spreads)},
      _filter{filter},
      _left_out{left_out},
      _fetcher{fetcher},
      _boost{args.boost} {
    _score = irs::detail::PrepareBlockScorer(
      args, query.Segment(), irs::detail::NoField(), _provider, _block);
  }

  void Run(Collector& collector) final {
    if (_left_out > collector.Floor()) {
      _hits = _query.SearchPassing(*_filter);
    }
    score_t scores[kScoreBlock];
    score_t spread[kScoreBlock];
    doc_id_t docs[kScoreBlock];
    for (size_t i = 0, total = _hits.size(); i < total;) {
      const auto n =
        static_cast<uint32_t>(std::min<size_t>(kScoreBlock, total - i));
      for (uint32_t j = 0; j < n; ++j) {
        _block[j] = _hits[i + j].score;
        docs[j] = _hits[i + j].doc;
        spread[j] = _spreads.empty() ? 0.f : _boost * _spreads[i + j];
      }
      FetchAndScore(_fetcher, _score, docs, scores, n);
      collector.Append(docs, scores, spread, n);
      i += n;
    }
  }

 private:
  const HnswQuery& _query;
  std::vector<ScoreDoc> _hits;
  std::vector<score_t> _spreads;
  irs::detail::TableFilter* _filter;
  score_t _left_out;
  irs::detail::ScaleProvider _provider;
  ScoreFunction _score;
  ColumnArgsFetcher& _fetcher;
  score_t _boost;
  score_t _block[kScoreBlock];
};

}  // namespace
}  // namespace irs::ann
namespace irs {

ann::Root::ptr HnswQuery::PlanAnn(const ann::Context& ctx) const {
  constexpr auto kNone = std::numeric_limits<score_t>::lowest();
  std::vector<score_t> spreads;
  auto hits = RunSearch(ctx.table, ctx.columns, &spreads);
  auto left_out = kNone;
  if (ctx.table && !ctx.table->Foldable()) {
    left_out = KeepPassing(*ctx.table, spreads, hits);
    spreads.clear();
  }
  if (hits.empty() && left_out == kNone) {
    return ann::MakeEmpty();
  }
  const auto record = Stats(ann::ScoredOf(ctx));
  const detail::ScoreArgs args{.scorer = record.scorer,
                               .stats = record.stats,
                               .fetcher = &ctx.fetcher,
                               .boost = Boost()};
  return memory::make_managed<ann::HnswHits>(*this, std::move(hits),
                                             std::move(spreads), ctx.table,
                                             left_out, ctx.fetcher, args);
}

}  // namespace irs
