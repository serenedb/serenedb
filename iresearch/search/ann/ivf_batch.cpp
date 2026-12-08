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
#include <bit>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <tuple>
#include <vector>

#include "iresearch/formats/ivf/centroids.hpp"
#include "iresearch/formats/ivf/ivf_reader.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/ann/batch.hpp"
#include "iresearch/search/ann/ivf_scan.hpp"
#include "iresearch/search/detail/lazy_bitset.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/detail/vector_filter_util.hpp"
#include "iresearch/search/detail/vector_slots.hpp"
#include "iresearch/search/lead/posting_docs.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/simd.hpp"

namespace irs {
namespace ann {
namespace {

bool Admitted(const uint64_t* admitted, doc_id_t doc) noexcept {
  const auto offset = doc - detail::LazyBitset::kMin;
  return CheckBit(admitted[offset / detail::LazyBitset::kBits],
                  offset % detail::LazyBitset::kBits);
}

class ClusterReadahead {
 public:
  ClusterReadahead(const duckdb::InputFile& doc_in,
                   const duckdb::InputFile& payload,
                   const PayloadBlockSetting& setting,
                   std::span<const IvfCluster> clusters)
    : _doc_in{doc_in},
      _payload{payload},
      _extents{setting},
      _clusters{clusters},
      _bytes(clusters.size()) {}

  void Before(size_t i) {
    if (i < _next) {
      _ahead -= _bytes[i];
    }
    for (; _next < _clusters.size() &&
           (_next <= i || _ahead < duckdb::InputFile::MAX_HINTED);
         ++_next) {
      _bytes[_next] = _extents.Add(_clusters[_next].meta);
      if (_next > i) {
        _ahead += _bytes[_next];
      }
    }
    _extents.Hint(_doc_in, _payload);
  }

 private:
  const duckdb::InputFile& _doc_in;
  const duckdb::InputFile& _payload;
  irs::detail::ClusterExtents _extents;
  std::span<const IvfCluster> _clusters;
  std::vector<uint64_t> _bytes;
  size_t _next = 0;
  uint64_t _ahead = 0;
};

}  // namespace

IvfQueryScan::IvfQueryScan(std::unique_ptr<QuantizerReader> reader,
                           score_t boost, float width,
                           const AnnEntries* entries)
  : _reader{std::move(reader)},
    _scorer{*_reader},
    _entries{entries},
    _boost{boost},
    _width{width} {
  if (_width > 0.f) {
    _scorer.TrackErrors();
  }
}

void IvfQueryScan::Score(const irs::detail::ScoreArgs& args,
                         const SegmentView& segment,
                         const FieldProperties& field,
                         irs::detail::TableFilter* table) {
  _fetcher = args.fetcher;
  _score = irs::detail::PrepareBlockScorer(args, segment, field, _provider,
                                           _kept.data());
  _table = table;
}

void IvfQueryScan::StartCluster(const float* centroid,
                                const irs::detail::ClusterLayout& layout) {
  _reader->StartCluster(centroid);
  _scorer.Start(layout);
  if (_table && _started) {
    _table->Rewind();
  }
  _started = true;
}

void IvfQueryScan::Collect(irs::detail::VectorBlockReader& pay,
                           Collector& collector, std::span<const doc_id_t> docs,
                           const uint64_t* admitted, uint32_t base) {
  const auto floor = collector.Floor();
  _scorer.SetLimit(floor);
  _scorer.Score(pay, base, static_cast<uint32_t>(docs.size()), _raw.data(),
                _err.data());
  Keep(collector, docs, admitted, _raw.data(),
       _width > 0.f ? _err.data() : nullptr, floor);
}

void IvfQueryScan::CollectScored(std::span<const byte_type> window,
                                 Collector& collector,
                                 std::span<const doc_id_t> docs,
                                 const uint64_t* admitted,
                                 std::span<score_t> scores, uint32_t offset,
                                 score_t floor) {
  const score_t* errors = nullptr;
  if (_width > 0.f) {
    _window_err.resize(scores.size());
    _reader->BlockErrors(window, scores, _window_err.data());
    errors = _window_err.data() + offset;
  }
  Keep(collector, docs, admitted, scores.data() + offset, errors, floor);
}

void IvfQueryScan::Keep(Collector& collector, std::span<const doc_id_t> docs,
                        const uint64_t* admitted, const score_t* scores,
                        const score_t* errors, score_t floor) {
  if (_entries) {
    KeepRows(collector, docs, admitted, scores, errors, floor);
    return;
  }
  const auto n = static_cast<uint32_t>(docs.size());
  uint32_t kept = 0;
  uint32_t i = 0;
  if (!admitted) {
    for (; i + 8 <= n; i += 8) {
      const auto score = simd::Load<simd::F32x8>(scores + i);
      simd::F32x8 spread{};
      if (errors) {
        spread = simd::Load<simd::F32x8>(errors + i) * _width;
      }
      const uint32_t mask = simd::MoveMask(~(score + spread < floor));
      if (mask == 0) {
        continue;
      }
      CompressStore(_docs.data() + kept,
                    simd::Load<simd::U32x8>(docs.data() + i), mask);
      CompressStore(_kept.data() + kept, score, mask);
      kept += CompressStore(_spreads.data() + kept, spread, mask);
    }
  }
  for (; i < n; ++i) {
    const auto spread = errors ? _width * errors[i] : 0.f;
    if (scores[i] + spread < floor ||
        (admitted && !Admitted(admitted, docs[i]))) {
      continue;
    }
    _docs[kept] = docs[i];
    _kept[kept] = scores[i];
    _spreads[kept] = spread;
    ++kept;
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

void IvfQueryScan::KeepRows(Collector& collector,
                            std::span<const doc_id_t> docs,
                            const uint64_t* admitted, const score_t* scores,
                            const score_t* errors, score_t floor) {
  SDB_ASSERT(!_fetcher);
  uint32_t kept = 0;
  for (size_t i = 0; i < docs.size(); ++i) {
    const auto spread = errors ? _width * errors[i] : 0.f;
    if (scores[i] + spread < floor) {
      continue;
    }
    for (const auto row : _entries->RowsOf(docs[i] - doc_limits::min())) {
      const auto doc = static_cast<doc_id_t>(row) + doc_limits::min();
      if (admitted && !Admitted(admitted, doc)) {
        continue;
      }
      if (kept == kRun) {
        collector.Append(_docs.data(), _kept.data(), _spreads.data(), kept);
        kept = 0;
      }
      _docs[kept] = doc;
      _kept[kept] = scores[i] * _boost;
      _spreads[kept] = spread * _boost;
      ++kept;
    }
  }
  if (kept != 0) {
    collector.Append(_docs.data(), _kept.data(), _spreads.data(), kept);
  }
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

void ScanIvfClusters(
  const duckdb::InputFile& doc_in, const duckdb::InputFile& payload,
  const PayloadBlockSetting& setting, std::span<const IvfCluster> clusters,
  std::span<const IvfProbe> probes, std::span<IvfQueryScan> scans,
  std::span<Collector> collectors, const uint64_t* admitted) {
  irs::detail::VectorBlockReader pay{payload, setting};
  ClusterReadahead readahead{doc_in, payload, setting, clusters};
  const uint32_t gs = setting.group_size;
  std::vector<QuantizerReader*> readers;
  std::vector<score_t> floors;
  std::vector<score_t> scores;
  std::vector<uint8_t> marks;
  std::vector<uint8_t> fine;
  Resolve(&doc_in, [&]<typename InputType>() {
    for (size_t c = 0; c < clusters.size(); ++c) {
      readahead.Before(c);
      const auto& cluster = clusters[c];
      const auto group = probes.subspan(cluster.first, cluster.count);
      const irs::detail::ClusterLayout layout{setting, cluster.meta.pos_offset,
                                              cluster.meta.docs_count};
      readers.clear();
      for (const auto& probe : group) {
        scans[probe.query].StartCluster(probe.centroid, layout);
        readers.push_back(&scans[probe.query].Reader());
      }
      if (group.size() > 1) {
        readers.front()->StartBlocks(readers);
      }
      pay.Reset(cluster.meta.pay_start);
      pay.ReadAheadUntil(layout.records);
      irs::detail::PostingLead<InputType> list;
      list.Prepare(cluster.meta, &doc_in, IndexFeatures::None, false);
      uint32_t base = 0;
      for (auto doc = list.Next(); !doc_limits::eof(doc);
           doc = list.NextLeaf()) {
        const auto docs = list.Leaf();
        const auto len = static_cast<uint32_t>(docs.size());
        if (group.size() > 1) {
          floors.clear();
          for (const auto& probe : group) {
            floors.push_back(collectors[probe.query].Floor());
          }
          const uint32_t lane = layout.lane + base;
          const uint32_t first = lane / gs * gs;
          const uint32_t end =
            std::min(layout.records, (lane + len + gs - 1) / gs * gs);
          const uint32_t window = end - first;
          scores.resize(group.size() * size_t{window});
          marks.resize(group.size() * size_t{window});
          const auto block = pay.Read(first, window, window);
          if (readers.front()->ComputeBlocks(readers, block, floors,
                                             scores.data(), marks.data())) {
            fine.assign(marks.begin(), marks.begin() + window);
            for (size_t i = window; i < marks.size(); i += window) {
              for (size_t j = 0; j < window; ++j) {
                fine[j] |= marks[i + j];
              }
            }
            pay.HintFine(first, fine);
            for (size_t i = 0; i < group.size(); ++i) {
              readers[i]->ComputeFine(block, marks.data() + i * window,
                                      scores.data() + i * window);
            }
          }
          for (size_t i = 0; i < group.size(); ++i) {
            const auto q = group[i].query;
            scans[q].CollectScored(block, collectors[q], docs, admitted,
                                   {scores.data() + i * window, window},
                                   lane - first, floors[i]);
          }
        } else {
          for (const auto& probe : group) {
            scans[probe.query].Collect(pay, collectors[probe.query], docs,
                                       admitted, base);
          }
        }
        base += len;
      }
    }
  });
}

}  // namespace ann

void IvfSearchBatch(const CentroidsTree& tree, const SegmentView& segment,
                    const PrepareContext& ctx, const VectorFilterOptions& opts,
                    const ann::QueryBatch& batch, uint32_t effort,
                    std::span<ann::Collector> collectors) {
  const auto d = static_cast<uint32_t>(tree.Dim());
  if (tree.Empty() || batch.d != d || !field_limits::valid(opts.ann_id) ||
      batch.Size() == 0) {
    return;
  }
  const auto* postings = segment.Field(opts.ann_id);
  if (!postings) {
    return;
  }
  const auto& index = segment.Base().Index();
  duckdb::InputFileReader idx_in{index.File()};
  const auto* payload = postings->Handles().pay;
  const auto* doc_in = detail::DocOf(*postings);
  auto terms = postings->iterator();
  if (!payload || !doc_in || !terms) {
    return;
  }

  const std::span<const float> queries = batch.vectors;

  const auto* entries = ann::Entries(segment, opts.ann_id, opts.column_id);
  const auto nprobe =
    effort != 0 ? effort
                : IvfAutoNprobe(entries ? entries->Count() : segment.Docs(),
                                opts.posting_size, opts.top_k,
                                tree.Levels() == 1 ? tree.RootSize() : 0);
  const auto beam =
    IvfSearchBeam(nprobe, opts.min_search_fanout, opts.max_search_fanout);

  const auto stats = index.QuantStats(opts.ann_id, opts.quant, opts.metric);
  if (!stats) {
    return;
  }
  QueryBuilder::ptr inner;
  if (!PrepareInnerFilter(opts.inner, segment, ctx, inner)) {
    return;
  }
  std::optional<detail::LazyBitset> admitted_set;
  if (inner) {
    admitted_set.emplace(detail::MakeDocSet(inner.get(), segment.Docs()));
    admitted_set->Reach(admitted_set->End());
  }
  const uint64_t* admitted = admitted_set ? admitted_set->Words() : nullptr;
  std::vector<ann::IvfQueryScan> scans;
  scans.reserve(batch.Size());
  for (uint32_t q = 0; q < batch.Size(); ++q) {
    scans.emplace_back(MakeQuantizerReader(stats->MakeCodebook(
                         queries.subspan(size_t{q} * d, d))),
                       ctx.boost, opts.rescore_width, entries);
  }
  const auto setting = scans.front().Reader().BlockSetting();
  SDB_ASSERT(setting.group_size != 0);
  const bool centroids = QuantizerNeedsCentroid(opts.quant);

  BatchRoutes routes;
  tree.SearchBatch(queries, idx_in, nprobe, beam, routes);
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

  std::vector<ann::IvfCluster> clusters;
  std::vector<ann::IvfProbe> refs;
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
    clusters.push_back({.meta = meta,
                        .first = static_cast<uint32_t>(refs.size()),
                        .count = group.count});
    for (uint32_t i = group.first; i < group.first + group.count; ++i) {
      refs.push_back({.query = probes[i].query,
                      .centroid = centroids ? probes[i].centroid : nullptr});
    }
  }
  ann::ScanIvfClusters(*doc_in, *payload, setting, clusters, refs, scans,
                       collectors, admitted);
}

}  // namespace irs
