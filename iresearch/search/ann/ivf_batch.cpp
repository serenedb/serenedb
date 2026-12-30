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

#include <algorithm>
#include <array>
#include <memory>
#include <span>
#include <tuple>
#include <vector>

#include "iresearch/formats/ivf/centroids.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/formats/ivf/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/ann/batch.hpp"
#include "iresearch/search/ann/exact_scan.hpp"
#include "iresearch/search/ann/ivf_scan.hpp"
#include "iresearch/search/filters/vector_util.hpp"
#include "iresearch/search/lead/posting_docs.hpp"
#include "iresearch/search/match/vector_slots.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/search/top/score_filter.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace irs::ann {

void IvfQueryScan::Score(const irs::detail::ScoreArgs& args,
                         const SegmentView& segment,
                         const FieldProperties& field,
                         irs::detail::TableFilter* table) {
  _fetcher = args.fetcher;
  _score = irs::detail::PrepareBlockScorer(args, segment, field, _provider,
                                           _kept.data());
  _table = table;
}

void IvfQueryScan::StartCluster(const float* centroid) {
  _reader->StartCluster(centroid);
  if (_table && _started) {
    _table->Rewind();
  }
  _started = true;
}

void IvfQueryScan::Collect(Collector& collector, std::span<const doc_id_t> docs,
                           const uint64_t* admitted, const score_t* scores,
                           const score_t* errors, score_t floor) {
  const auto n = static_cast<uint32_t>(docs.size());
  uint32_t kept = 0;
  if (!admitted) {
    kept = Resolve(errors != nullptr, [&]<bool Errors> IRS_FORCE_INLINE {
      return irs::detail::FilterSpread<Errors>(docs.data(), scores, errors,
                                               _width, floor, n, _docs.data(),
                                               _kept.data(), _spreads.data());
    });
  } else {
    for (uint32_t i = 0; i < n; ++i) {
      const auto spread = errors ? _width * errors[i] : 0.f;
      if (scores[i] + spread < floor || !Admitted(admitted, docs[i])) {
        continue;
      }
      _docs[kept] = docs[i];
      _kept[kept] = scores[i];
      _spreads[kept] = spread;
      ++kept;
    }
  }
  if (kept == 0) {
    return;
  }
  if (!_fetcher) {
    for (uint32_t j = 0; j < kept; ++j) {
      _kept[j] *= _boost;
      _spreads[j] *= _boost;
    }
    collector.Append(_docs.data(), _kept.data(), _spreads.data(), kept);
    return;
  }
  FetchAndScore(*_fetcher, _score, _docs.data(), _scores.data(), kept);
  kept = Narrow(kept);
  collector.Append(_docs.data(), _scores.data(), _spreads.data(), kept);
}

uint32_t IvfQueryScan::Narrow(uint32_t n) {
  if (!_table) {
    for (uint32_t i = 0; i < n; ++i) {
      _spreads[i] *= _boost;
    }
    return n;
  }
  std::copy_n(_docs.data(), n, _all.data());
  const auto live = _table->Narrow(_docs.data(), _scores.data(), n);
  for (uint32_t i = 0, j = 0; j < live; ++i) {
    if (_all[i] == _docs[j]) {
      _spreads[j++] = _boost * _spreads[i];
    }
  }
  return live;
}

void ScanIvfClusters(const duckdb::InputFile* doc_in,
                     const duckdb::InputFile& payload,
                     std::span<const IvfCluster> clusters,
                     std::span<const IvfProbe> probes,
                     std::span<IvfQueryScan> scans,
                     std::span<Collector> collectors,
                     const uint64_t* admitted) {
  constexpr size_t kRun = irs::detail::ClusterScorer::kRun;
  const auto setting = scans.front().Reader().BlockSetting();
  const bool track = scans.front().TracksErrors();
  irs::detail::VectorBlockReader pay{payload, setting};
  irs::detail::ClusterScorer scorer;
  if (track) {
    scorer.TrackErrors();
  }
  std::vector<QuantizerReader*> readers;
  std::vector<score_t> floors;
  const auto scores =
    std::make_unique_for_overwrite<score_t[]>(scans.size() * kRun);
  const auto errors =
    std::make_unique_for_overwrite<score_t[]>(scans.size() * kRun);
  Resolve(doc_in, [&]<typename InputType> {
    for (const auto& cluster : clusters) {
      const auto group = probes.subspan(cluster.first, cluster.count);
      const auto& [meta, pos] = cluster.record;
      readers.clear();
      for (const auto& probe : group) {
        scans[probe.query].StartCluster(probe.centroid);
        readers.push_back(&scans[probe.query].Reader());
      }
      floors.resize(group.size());
      scorer.Start(setting, pos.pos_offset, meta.docs_count, readers);
      pay.Reset(pos.pay_start);
      pay.ReadAheadUntil(scorer.Records());
      irs::detail::PostingLead<InputType> list;
      list.Prepare(meta, doc_in, IndexFeatures::None, false);
      uint32_t base = 0;
      for (auto doc = list.Next(); !doc_limits::eof(doc);
           doc = list.NextLeaf()) {
        const auto docs = list.Leaf();
        for (size_t i = 0; i < group.size(); ++i) {
          floors[i] = collectors[group[i].query].Floor();
        }
        scorer.Score(pay, base, static_cast<uint32_t>(docs.size()), floors,
                     scores.get(), errors.get());
        for (size_t i = 0; i < group.size(); ++i) {
          const auto q = group[i].query;
          scans[q].Collect(
            collectors[q], docs, admitted, scores.get() + i * kRun,
            track ? errors.get() + i * kRun : nullptr, floors[i]);
        }
        base += static_cast<uint32_t>(docs.size());
      }
    }
  });
}

namespace {

constexpr uint64_t kCompareCost = 128;
constexpr uint64_t kDecodeCost = 16;

bool CheaperByRow(const TokenRows& tokens, const VectorFilterOptions& opts,
                  const QueryBatch& batch, uint64_t scored,
                  uint32_t record_size) {
  const uint64_t queries = batch.Size();
  const auto found = static_cast<double>(tokens.held) *
                     static_cast<double>(scored) / tokens.entries.Count();
  const auto decoded = std::max(tokens.rows * irs::detail::kVectorDecodeFloats,
                                tokens.held * batch.d);
  const auto by_row =
    decoded * kDecodeCost +
    tokens.held * queries * (batch.d * sizeof(float) + kCompareCost);
  const auto by_cluster = scored * (record_size + kCompareCost);
  const auto wanted = static_cast<double>(queries) * opts.maxsim_depth;
  return found < 2 * wanted && by_row < by_cluster;
}

}  // namespace

bool IvfSearchBatch(const CentroidsTree& tree, const SegmentView& segment,
                    const PrepareContext& ctx, const VectorFilterOptions& opts,
                    const QueryBatch& batch, uint32_t effort,
                    std::span<Collector> collectors, const uint64_t* admitted) {
  const auto d = static_cast<uint32_t>(tree.Dim());
  if (tree.Empty() || batch.d != d || !field_limits::valid(opts.ann_id) ||
      batch.Size() == 0) {
    return true;
  }
  const auto* postings = segment.Field(opts.ann_id);
  if (!postings) {
    return true;
  }
  duckdb::InputFileReader idx_in{tree.File()};
  const auto* payload = postings->Handles().pay;
  const auto* doc_in = detail::DocOf(*postings);
  auto terms = postings->iterator();
  if (!payload || !terms) {
    return true;
  }

  auto queries = batch;
  std::vector<float> normalized;
  if (opts.metric == VectorMetric::Cosine) {
    normalized.resize(batch.vectors.size());
    for (uint32_t q = 0; q < batch.Size(); ++q) {
      NormalizeQuery(batch.Query(q),
                     std::span{normalized}.subspan(size_t{q} * d, d));
    }
    queries.vectors = normalized;
  }

  const auto nprobe =
    effort != 0 ? effort
                : IvfAutoNprobe(batch.tokens ? batch.tokens->entries.Count()
                                             : segment.Docs(),
                                opts.posting_size, opts.top_k,
                                tree.Levels() == 1 ? tree.Root().size : 0);
  const auto beam =
    IvfSearchBeam(nprobe, opts.min_search_fanout, opts.max_search_fanout);

  idx_in.Seek(tree.QuantStatsOffset());
  const auto stats = ReadQuantizerStats(idx_in, opts.quant, d, opts.metric);
  if (!stats) {
    return true;
  }
  std::vector<IvfQueryScan> scans;
  scans.reserve(batch.Size());
  for (uint32_t q = 0; q < batch.Size(); ++q) {
    scans.emplace_back(
      MakeQuantizerReader(stats->MakeCodebook(queries.Query(q))), ctx.boost,
      opts.rescore_width);
  }
  const bool centroids = QuantizerNeedsCentroid(opts.quant);

  BatchRoutes routes;
  tree.SearchBatch(queries.vectors, idx_in, nprobe, beam, routes);
  auto& probes = routes.probes;
  absl::c_sort(probes, [](const CentroidProbe& l, const CentroidProbe& r) {
    return std::tie(l.cluster, r.score) < std::tie(r.cluster, l.score);
  });
  struct Group {
    uint32_t first;
    uint32_t count;
    float best;
  };
  std::vector<Group> groups;
  for (uint32_t i = 0; i < probes.size(); ++i) {
    if (groups.empty() ||
        probes[groups.back().first].cluster != probes[i].cluster) {
      groups.push_back({.first = i, .count = 0, .best = probes[i].score});
    }
    ++groups.back().count;
  }
  absl::c_stable_sort(
    groups, [](const Group& l, const Group& r) { return l.best > r.best; });

  std::vector<IvfCluster> clusters;
  std::vector<IvfProbe> refs;
  clusters.reserve(groups.size());
  refs.reserve(probes.size());
  std::array<byte_type, kCentroidTermWidth> term_buf{};
  for (const auto& group : groups) {
    if (!SeekClusterTerm(*terms, probes[group.first].cluster, term_buf)) {
      continue;
    }
    const auto meta = terms->cookie();
    if (meta.docs_count == 0) {
      continue;
    }
    clusters.push_back({.record = {.meta = meta, .pos = terms->positions()},
                        .first = static_cast<uint32_t>(refs.size()),
                        .count = group.count});
    for (uint32_t i = group.first; i < group.first + group.count; ++i) {
      refs.push_back({.query = probes[i].query,
                      .centroid = centroids ? probes[i].centroid : nullptr});
    }
  }
  if (batch.tokens && batch.tokens->rows != 0) {
    uint64_t scored = 0;
    for (const auto& cluster : clusters) {
      scored += uint64_t{cluster.count} * cluster.record.meta.docs_count;
    }
    if (CheaperByRow(*batch.tokens, opts, batch, scored,
                     scans.front().Reader().BlockSetting().record_size)) {
      return false;
    }
  }
  ScanIvfClusters(doc_in, *payload, clusters, refs, scans, collectors,
                  admitted);
  return true;
}

}  // namespace irs::ann
