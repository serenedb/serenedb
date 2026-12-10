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
#include <iresearch/common/fault_points.hpp>

#include "iresearch/search/ann/family.hpp"
#include "iresearch/search/ann/route.hpp"
#include "iresearch/search/detail/bitset_build.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/detail/vector_of.hpp"
#include "iresearch/search/scorers/score_provider.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/simd.hpp"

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

template<typename Cluster, bool Floored>
class VectorChain : public Root {
 public:
  template<typename Args>
  VectorChain(ColumnArgsFetcher& fetcher, const SegmentView& segment,
              const TermReader& field, const irs::detail::ScoreArgs& score,
              irs::detail::TableFilter* table, size_t count,
              const VectorState& state, Args&& args)
    : _clusters{count, std::forward<Args>(args)},
      _fetcher{fetcher},
      _table{table},
      _boost{score.boost},
      _width{state.rescore_width},
      _beyond_edge{state.beyond_edge},
      _probe{state.probe},
      _beyond_inclusive{state.beyond == VectorFloor::AtOrBeyond} {
    _score = irs::detail::PrepareBlockScorer(score, segment, field.meta(),
                                             _provider, _block);
    if (_width > 0.f) {
      _clusters.EnableErrors();
    }
  }

  void Run(Collector& collector) final {
    Resolve(_width > 0.f, [&]<bool Width> { Scan<Width>(collector); });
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
  void Scan(Collector& collector) {
    Batch batch;
    for (size_t i = 0, n = _clusters.size(); i != n; ++i) {
      if constexpr (Floored) {
        if (i >= _probe &&
            (collector.Size() >= collector.K() ||
             collector.Floor() != std::numeric_limits<score_t>::lowest())) {
          return;
        }
      }
      auto& cluster = _clusters[i];
      if (_table && i != 0) {
        _table->Rewind();
      }
      for (;;) {
        const auto floor = collector.Floor();
        cluster.SetThreshold(floor);
        if (!cluster.NextRun()) {
          break;
        }
        auto n = Widen<Errors>(batch, floor, cluster.RunDocs(),
                               cluster.RunScores(), cluster.RunErrors());
        FetchAndScore(_fetcher, _score, batch.docs, batch.scores, n);
        n = Spread(batch, n);
        collector.Append(batch.docs, batch.scores, batch.spread, n);
      }
    }
  }

  template<bool Errors>
  uint32_t Widen(Batch& batch, score_t floor, std::span<const doc_id_t> docs,
                 std::span<const score_t> scores,
                 std::span<const score_t> errors) {
    const auto n = static_cast<uint32_t>(docs.size());
    uint32_t kept = 0;
    uint32_t i = 0;
    for (; i + 8 <= n; i += 8) {
      const auto score = simd::Load<simd::F32x8>(scores.data() + i);
      simd::F32x8 spread{};
      if constexpr (Errors) {
        spread = simd::Load<simd::F32x8>(errors.data() + i) * _width;
      }
      uint32_t mask = simd::MoveMask(~(score + spread < floor));
      if constexpr (Floored) {
        mask &= Beyond(score - spread);
      }
      if (mask == 0) {
        continue;
      }
      CompressStore(batch.docs + kept, simd::Load<simd::U32x8>(docs.data() + i),
                    mask);
      CompressStore(_block + kept, score, mask);
      kept += CompressStore(batch.spread + kept, spread, mask);
    }
    for (; i < n; ++i) {
      score_t spread = 0.f;
      if constexpr (Errors) {
        spread = _width * errors[i];
      }
      batch.docs[kept] = docs[i];
      _block[kept] = scores[i];
      batch.spread[kept] = spread;
      bool keep = !(scores[i] + spread < floor);
      if constexpr (Floored) {
        keep = keep && irs::detail::BeyondEdge(scores[i] - spread, _beyond_edge,
                                               _beyond_inclusive);
      }
      kept += static_cast<uint32_t>(keep);
    }
    if constexpr (Floored && Errors) {
      for (uint32_t j = 0; j < kept; ++j) {
        if (!irs::detail::BeyondEdge(_block[j] + batch.spread[j], _beyond_edge,
                                     _beyond_inclusive)) {
          batch.spread[j] = std::numeric_limits<score_t>::infinity();
        }
      }
    }
    return kept;
  }

  uint32_t Beyond(simd::F32x8 score) const noexcept {
    if (_beyond_inclusive) {
      return simd::MoveMask(~(score > _beyond_edge));
    }
    return simd::MoveMask(score < _beyond_edge);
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
  irs::detail::VectorClusters<Cluster> _clusters;
  irs::detail::ScaleProvider _provider;
  ScoreFunction _score;
  ColumnArgsFetcher& _fetcher;
  irs::detail::TableFilter* _table;
  score_t _boost;
  float _width;
  score_t _beyond_edge;
  uint32_t _probe;
  bool _beyond_inclusive;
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
    [&]<typename Cluster>(size_t count,
                          const detail::ClusterFeed& feed) -> ann::Root::ptr {
      return Resolve(
        State().beyond != VectorFloor::None,
        [&]<bool Floored>() -> ann::Root::ptr {
          return memory::make_managed<ann::VectorChain<Cluster, Floored>>(
            routed.fetcher, Segment(), field, score, routed.table, count,
            State(), feed);
        });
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
