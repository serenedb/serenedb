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
#include <memory>

#include "iresearch/search/ann/family.hpp"
#include "iresearch/search/ann/ivf_scan.hpp"
#include "iresearch/search/ann/route.hpp"
#include "iresearch/search/detail/bitset_build.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/detail/vector_of.hpp"
#include "iresearch/search/scorers/score_provider.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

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

class IvfScanRoot : public Root {
 public:
  IvfScanRoot(const KnnVectorQuery& query, const irs::detail::ScoreArgs& score,
              irs::detail::TableFilter* table)
    : _state{query.State()},
      _scan{MakeQuantizerReader(_state.codebook), score.boost,
            _state.rescore_width, nullptr} {
    _scan.Score(score, query.Segment(), _state.reader->meta(), table);
    const bool centroids =
      _state.cluster_centroids.size() == _state.cookies.size() * _state.d;
    const auto count = static_cast<uint32_t>(_state.cookies.size());
    _clusters.reserve(count);
    _probes.reserve(count);
    for (uint32_t c = 0; c < count; ++c) {
      _clusters.push_back({
        .record = {.meta = _state.cookies[c],
                   .pos = {.pay_start = _state.pay_starts[c],
                           .pos_offset = _state.pay_lanes[c]}},
        .first = c,
        .count = 1,
      });
      _probes.push_back(
        {.query = 0,
         .centroid = centroids
                       ? _state.cluster_centroids.data() + size_t{c} * _state.d
                       : nullptr});
    }
  }

  void Run(Collector& collector) final {
    ScanIvfClusters(irs::detail::DocOf(*_state.reader), *_state.payload,
                    _scan.Reader().BlockSetting(), _clusters, _probes,
                    {&_scan, 1}, {&collector, 1}, nullptr);
  }

 private:
  const VectorState& _state;
  IvfQueryScan _scan;
  std::vector<IvfCluster> _clusters;
  std::vector<IvfProbe> _probes;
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
  return std::make_unique<ann::IvfScanRoot>(*this, score, routed.table);
}

ann::Root::ptr RangeVectorQuery::PlanAnn(const ann::Context& ctx) const {
  const auto [prefilter, routed] = ann::IvfRouteOf(*this, Segment(), ctx);
  return Resolve(Inclusive(), [&]<bool Inclusive>() {
    return detail::MakeVectorScored<ann::Family, detail::RadiusGate<Inclusive>>(
      *this, routed, Threshold(), prefilter);
  });
}

}  // namespace irs
