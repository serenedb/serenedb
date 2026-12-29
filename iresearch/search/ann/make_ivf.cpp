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
#include <cmath>
#include <memory>

#include "iresearch/search/ann/family.hpp"
#include "iresearch/search/ann/route.hpp"
#include "iresearch/search/bitset/build.hpp"
#include "iresearch/search/match/vector_of.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/search/scorers/score_provider.hpp"
#include "iresearch/search/top/score_filter.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace irs::ann {
namespace {

constexpr double kColumnCheckCost = 250;
constexpr double kProbeCandidateCost = 20;

double ProbeCost(const QueryBuilder* query, double candidates,
                 doc_id_t docs_count) noexcept {
  if (!query) {
    return 0;
  }
  const auto fold = static_cast<double>(query->Postings() +
                                        irs::detail::SegmentWords(docs_count));
  return std::min(fold, candidates * static_cast<double>(query->Leaves())) +
         candidates * kProbeCandidateCost;
}

double ColumnChecks(double k, double share, double candidates) noexcept {
  const auto admitted = candidates * share;
  if (k == 0 || admitted <= k) {
    return candidates;
  }
  return std::min(candidates, k / share * (1.0 + std::log(admitted / k)));
}

Route IvfRouteOf(const VectorQueryBase& query, const SegmentView& segment,
                 const Context& ctx) {
  return RouteOf(
    query, ctx, [&](const QueryBuilder& inner, const QueryBuilder* index_part) {
      const auto candidates = static_cast<double>(query.State().estimation);
      const auto docs_count = static_cast<doc_id_t>(segment.Docs());
      const auto docs = static_cast<double>(docs_count);
      const auto index_share = ShareOf(index_part, docs);
      const auto column_share =
        index_share > 0 ? std::min(1.0, ShareOf(&inner, docs) / index_share)
                        : 0.0;
      const auto checks = ColumnChecks(static_cast<double>(ctx.k), column_share,
                                       candidates * index_share);
      if (ProbeCost(&inner, candidates, docs_count) <=
          ProbeCost(index_part, candidates, docs_count) +
            checks * kColumnCheckCost) {
        return false;
      }
      SDB_IF_FAILURE("irs::IvfReadsColumns") {
        THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
      }
      return true;
    });
}

template<typename Cluster>
class VectorChain : public Root {
 public:
  VectorChain(ColumnArgsFetcher& fetcher, const SegmentView& segment,
              const TermReader& field, const irs::detail::ScoreArgs& score,
              irs::detail::TableFilter* table, const VectorState& state,
              const irs::detail::ClusterFeed& feed)
    : _feed{feed},
      _cluster(std::make_from_tuple<Cluster>(feed(0))),
      _fetcher{fetcher},
      _table{table},
      _boost{score.boost},
      _width{state.rescore_width} {
    _score = irs::detail::PrepareBlockScorer(score, segment, field.meta(),
                                             _provider, _block);
    if (_width > 0.f) {
      _cluster.EnableErrors();
    }
    if (feed.KeepsScorers(_cluster.BlockSetting())) {
      _kept.resize(state.cookies.size());
    }
  }

  void Run(doc_id_t min, doc_id_t max, Collector& collector) final {
    Resolve(_width > 0.f,
            [&]<bool Width> { Scan<Width>(min, max, collector); });
  }

 private:
  static constexpr uint32_t kRun = Cluster::kRun;

  struct Batch {
    ABSL_CACHELINE_ALIGNED score_t scores[kRun];
    ABSL_CACHELINE_ALIGNED doc_id_t docs[kRun];
    ABSL_CACHELINE_ALIGNED score_t spread[kRun];
    ABSL_CACHELINE_ALIGNED doc_id_t all[kRun];
  };

  template<bool Errors>
  void Scan(doc_id_t min, doc_id_t max, Collector& collector) {
    Batch batch;
    const auto& metas = _feed.state->cookies;
    for (size_t i = 0; i != metas.size(); ++i) {
      if (max <= metas[i].first || min > metas[i].last) {
        continue;
      }
      if (_open != i) {
        _feed.Reopen(_cluster, _open, i, _kept);
        _open = i;
      }
      if (_table && _ran) {
        _table->Rewind();
      }
      _ran = true;
      for (;;) {
        const auto floor = collector.Floor();
        _cluster.SetThreshold(floor);
        if (!_cluster.NextRun(min, max)) {
          break;
        }
        const auto docs = _cluster.RunDocs();
        auto n = irs::detail::FilterSpread<Errors>(
          docs.data(), _cluster.RunScores().data(), _cluster.RunErrors().data(),
          _width, floor, static_cast<uint32_t>(docs.size()), batch.docs, _block,
          batch.spread);
        FetchAndScore(_fetcher, _score, batch.docs, batch.scores, n);
        n = Spread(batch, n);
        collector.Append(batch.docs, batch.scores, batch.spread, n);
      }
    }
  }

  uint32_t Spread(Batch& batch, uint32_t n) {
    if (!_table) {
      for (uint32_t i = 0; i < n; ++i) {
        batch.spread[i] *= _boost;
      }
      return n;
    }
    std::copy_n(batch.docs, n, batch.all);
    const auto live = _table->Narrow(batch.docs, batch.scores, n);
    for (uint32_t i = 0, j = 0; j < live; ++i) {
      if (batch.all[i] == batch.docs[j]) {
        batch.spread[j++] = _boost * batch.spread[i];
      }
    }
    return live;
  }

  ABSL_CACHELINE_ALIGNED score_t _block[kRun];
  // The scan takes the clusters one after another, so one reader serves all.
  irs::detail::ClusterFeed _feed;
  Cluster _cluster;
  std::vector<typename Cluster::Scorer> _kept;
  size_t _open = 0;
  irs::detail::ScaleProvider _provider;
  ScoreFunction _score;
  ColumnArgsFetcher& _fetcher;
  irs::detail::TableFilter* _table;
  score_t _boost;
  float _width;
  bool _ran = false;
};

}  // namespace
}  // namespace irs::ann
namespace irs {

ann::Root::ptr KnnVectorQuery::PlanAnn(const ann::Context& ctx) const {
  const auto [prefilter, routed] = ann::IvfRouteOf(*this, Segment(), ctx);
  if (prefilter) {
    return detail::MakeKnnVector<ann::Family>(*this, routed, prefilter);
  }
  const auto record = Stats(ann::ScoredOf(routed));
  const detail::ScoreArgs score{.scorer = record.scorer,
                                .stats = record.stats,
                                .fetcher = &routed.fetcher,
                                .boost = Boost()};
  const auto& field = *State().reader;
  return detail::ResolveClusters<detail::AcceptAll>(
    *this,
    [&]<typename Cluster>(size_t,
                          const detail::ClusterFeed& feed) -> ann::Root::ptr {
      return std::make_unique<ann::VectorChain<Cluster>>(
        routed.fetcher, Segment(), field, score, routed.table, State(), feed);
    });
}

ann::Root::ptr RangeVectorQuery::PlanAnn(const ann::Context& ctx) const {
  const auto [prefilter, routed] = ann::IvfRouteOf(*this, Segment(), ctx);
  return Resolve(Inclusive(), [&]<bool Inclusive>() {
    return detail::MakeVectorScored<ann::Family, detail::RadiusGate<Inclusive>>(
      *this, routed, Threshold(), prefilter);
  });
}

}  // namespace irs
