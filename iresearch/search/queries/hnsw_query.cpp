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

#include "iresearch/search/queries/hnsw_query.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <duckdb/common/fault_points.hpp>
#include <numeric>
#include <optional>
#include <span>
#include <utility>

#include "iresearch/formats/hnsw/hnsw_bases.hpp"
#include "iresearch/search/detail/bitset_build.hpp"
#include "iresearch/search/detail/lazy_bitset.hpp"
#include "iresearch/search/detail/vector_of.hpp"
#include "iresearch/search/detail/window.hpp"
#include "iresearch/search/docs/make.hpp"
#include "iresearch/search/queries/boolean_query.hpp"
#include "iresearch/search/queries/vector_similarity_query.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {
namespace {

template<VectorMetric M>
struct HnswQueryDist {
  const float* base;
  uint32_t d;
  const float* q;

  const float* Row(uint32_t id) const noexcept {
    return base + static_cast<size_t>(id) * d;
  }

  void Batch(std::span<const uint32_t> ids, score_t* out,
             score_t = 0.f) const noexcept {
    HnswComputeDistances<M>(q, base, d, ids, out);
  }

  score_t One(uint32_t id) const noexcept {
    score_t s{};
    Batch({&id, 1}, &s);
    return s;
  }

  void Prefetch(uint32_t id) const noexcept {
    __builtin_prefetch(Row(id), 0, 3);
  }
};

struct HnswCodeDist {
  const byte_type* codes;
  uint32_t record_size;
  QuantizerReader* qr;
  QuantizerLevelBound bound;

  const byte_type* Row(uint32_t id) const noexcept {
    return codes + static_cast<size_t>(id) * record_size;
  }

  score_t One(uint32_t id) {
    score_t out = .0f;
    Batch({&id, 1}, &out);
    return out;
  }

  void Batch(std::span<const uint32_t> ids, score_t* out,
             score_t threshold = kHnswNoThreshold) {
    if (bound.rows &&
        qr->ComputeGatheredBounded(
          codes, record_size, ids, bound,
          threshold == kHnswNoThreshold
            ? threshold
            : threshold - kHnswPanoramaMargin * (1.f + std::abs(threshold)),
          out)) {
      return;
    }
    qr->ComputeGathered(codes, record_size, ids, threshold, out);
  }

  void Prefetch(uint32_t id) const noexcept {
    __builtin_prefetch(Row(id), 0, 3);
  }
};

struct HnswColumnDist {
  detail::RawVectorReader* reader;
  std::vector<doc_id_t>* docs;

  void Batch(std::span<const uint32_t> ids, score_t* out,
             score_t = kHnswNoThreshold) {
    docs->clear();
    for (const auto id : ids) {
      docs->push_back(static_cast<doc_id_t>(id) + doc_limits::min());
    }
    reader->ComputeDistances(*docs, {out, ids.size()});
  }
};

struct HnswDistInput {
  std::span<const float> query;
  std::shared_ptr<const QuantizerCodebook> codebook;
  const PanoramaQuery* panorama = nullptr;
};

template<typename T>
using HnswDists = absl::InlinedVector<T, 1>;

template<typename Fn>
void WithHnswDists(const HnswData& data, std::span<const HnswDistInput> inputs,
                   VectorMetric metric, uint32_t d, uint32_t record_size,
                   Fn&& fn) {
  SDB_ASSERT(!inputs.empty());
  if (inputs.front().codebook) {
    HnswDists<std::unique_ptr<QuantizerReader>> readers;
    HnswDists<HnswCodeDist> dists;
    for (const auto& input : inputs) {
      auto& reader = readers.emplace_back(MakeQuantizerReader(input.codebook));
      reader->StartCluster(data.centroid.empty() ? nullptr
                                                 : data.centroid.data());
      auto& dist = dists.emplace_back(HnswCodeDist{
        .codes = data.codes.data(),
        .record_size = record_size,
        .qr = reader.get(),
      });
      if (input.panorama && !data.tails.empty()) {
        dist.bound = {.width = kHnswCodeLevel,
                      .query_step = kHnswPanoramaLevel,
                      .query = input.panorama->tails,
                      .rows = data.tails.data(),
                      .row_stride = HnswCodeTails(d)};
      }
    }
    fn(std::span{dists});
    return;
  }
  Resolve(EffectiveQuantMetric(metric), [&]<VectorMetric M>() {
    if constexpr (M == VectorMetric::L2Sqr || M == VectorMetric::InnerProduct) {
      if (inputs.front().panorama) {
        HnswDists<HnswPanoramaDist<M>> dists;
        for (const auto& input : inputs) {
          dists.push_back({.base = data.vectors.data(),
                           .d = d,
                           .q = input.panorama->rotated.data(),
                           .tails = input.panorama->tails.data(),
                           .norms = data.norms.data()});
        }
        fn(std::span{dists});
        return;
      }
    }
    HnswDists<HnswQueryDist<M>> dists;
    for (const auto& input : inputs) {
      dists.push_back(
        {.base = data.vectors.data(), .d = d, .q = input.query.data()});
    }
    fn(std::span{dists});
  });
}

template<typename Fn>
void WithHnswDist(const HnswData& data, std::span<const float> query,
                  const std::shared_ptr<const QuantizerCodebook>& codebook,
                  const PanoramaQuery* panorama, VectorMetric metric,
                  uint32_t d, uint32_t record_size, Fn&& fn) {
  const HnswDistInput input{
    .query = query, .codebook = codebook, .panorama = panorama};
  WithHnswDists(data, {&input, 1}, metric, d, record_size,
                [&](auto dists) { fn(dists.front()); });
}

void HnswWiden(QuantizerReader& reader, const HnswData& data,
               uint32_t record_size, float rescore_width, uint32_t top_k,
               HnswSearchScratch& scratch, std::vector<score_t>& spreads) {
  auto& nearest = scratch.nearest;
  const size_t n = nearest.size();
  if (n == 0) {
    return;
  }
  auto& ids = scratch.batch;
  auto& scores = scratch.scores;
  ids.resize(n);
  scores.resize(3 * n);
  for (size_t i = 0; i < n; ++i) {
    ids[i] = nearest[i].node;
    scores[i] = nearest[i].score;
  }
  const std::span<score_t> estimates{scores.data(), n};
  score_t* errors = scores.data() + n;
  reader.ScoreErrors(data.codes.data(), record_size, ids, estimates, errors);
  const auto z = rescore_width;
  auto floor = std::numeric_limits<score_t>::lowest();
  if (top_k != 0 && n > top_k) {
    const std::span<score_t> lower{scores.data() + 2 * n, n};
    for (size_t i = 0; i < n; ++i) {
      lower[i] = estimates[i] - z * errors[i];
    }
    const auto kth = lower.begin() + (top_k - 1);
    absl::c_nth_element(lower, kth, std::greater{});
    floor = *kth;
  }
  size_t kept = 0;
  spreads.clear();
  for (size_t i = 0; i < n; ++i) {
    const auto spread = z * errors[i];
    if (estimates[i] + spread < floor) {
      continue;
    }
    nearest[kept++] = {.score = estimates[i], .node = ids[i]};
    spreads.push_back(spread);
  }
  nearest.resize(kept);
}

doc_id_t RowOf(const AnnEntries* entries, uint32_t node) noexcept {
  return static_cast<doc_id_t>(entries ? entries->Row(node) : node) +
         doc_limits::min();
}

bool Admitted(const uint64_t* admitted, doc_id_t doc) noexcept {
  const auto offset = doc - detail::LazyBitset::kMin;
  return !admitted || CheckBit(admitted[offset / detail::LazyBitset::kBits],
                               offset % detail::LazyBitset::kBits);
}

std::vector<ScoreDoc> CollectHits(std::span<const HnswCandidate> found,
                                  const SubReader& segment,
                                  const AnnEntries* entries = nullptr,
                                  const uint64_t* admitted = nullptr) {
  const auto* mask = segment.docs_mask();
  const auto end =
    doc_limits::min() + static_cast<doc_id_t>(segment.docs_count());
  std::vector<ScoreDoc> hits;
  hits.reserve(found.size());
  for (const auto& c : found) {
    const auto row = RowOf(entries, c.node);
    SDB_ENSURE(row >= doc_limits::min() && row < end,
               "an hnsw hit is outside its segment");
    if ((mask && mask->Contains(row)) || !Admitted(admitted, row)) {
      continue;
    }
    hits.push_back({.score = c.score,
                    .doc = static_cast<doc_id_t>(c.node) + doc_limits::min()});
  }
  absl::c_sort(
    hits, [](const ScoreDoc& l, const ScoreDoc& r) { return l.doc < r.doc; });
  return hits;
}

std::vector<ScoreDoc> CollectHits(std::span<const HnswCandidate> found,
                                  const SubReader& segment,
                                  std::span<const score_t> spreads,
                                  std::vector<score_t>& spread_out,
                                  const AnnEntries* entries = nullptr,
                                  const uint64_t* admitted = nullptr) {
  SDB_ASSERT(spreads.size() == found.size());
  std::vector<uint32_t> order(found.size());
  std::iota(order.begin(), order.end(), 0);
  absl::c_sort(order, [&](uint32_t l, uint32_t r) {
    return found[l].node < found[r].node;
  });
  const auto* mask = segment.docs_mask();
  const auto end =
    doc_limits::min() + static_cast<doc_id_t>(segment.docs_count());
  std::vector<ScoreDoc> hits;
  hits.reserve(found.size());
  spread_out.clear();
  spread_out.reserve(found.size());
  for (const auto i : order) {
    const auto row = RowOf(entries, found[i].node);
    SDB_ENSURE(row >= doc_limits::min() && row < end,
               "an hnsw hit is outside its segment");
    if ((mask && mask->Contains(row)) || !Admitted(admitted, row)) {
      continue;
    }
    hits.push_back(
      {.score = found[i].score,
       .doc = static_cast<doc_id_t>(found[i].node) + doc_limits::min()});
    spread_out.push_back(spreads[i]);
  }
  return hits;
}

struct WalkFilterScratch {
  HnswVisited known;
  HnswVisited pass;
  std::vector<doc_id_t> ask;
  std::vector<uint32_t> keep;
  uint64_t asked = 0;
  uint64_t admitted = 0;
};

inline constexpr double kHnswStallSlack = 5;

class WalkFilter {
 public:
  WalkFilter(detail::TableFilter& table, doc_id_t docs_count, size_t visits,
             double stall_share, WalkFilterScratch& s)
    : _table{&table},
      _s{s},
      _stall_share{stall_share},
      _docs_count{docs_count},
      _points{table.PointReads() != detail::PointRead::None} {
    _s.known.Reset(docs_count, visits, HnswWalks::One);
    _s.pass.Reset(docs_count, visits, HnswWalks::One);
  }

  bool Stalled() const noexcept {
    return static_cast<double>(_s.admitted * kHnswAdaptiveScarcity) +
             kHnswStallSlack <=
           static_cast<double>(_s.asked) * _stall_share;
  }

  WalkFilter(const WalkFilter&) = delete;
  WalkFilter& operator=(const WalkFilter&) = delete;

  void Prepare(std::span<const uint32_t> batch) const {
    if (_points) {
      return;
    }
    auto& ask = _s.ask;
    ask.clear();
    for (const auto node : batch) {
      if (node < _docs_count && !_s.known.Test(node)) {
        ask.push_back(node + doc_limits::min());
      }
    }
    if (ask.empty()) {
      return;
    }
    absl::c_sort(ask);
    ask.erase(std::unique(ask.begin(), ask.end()), ask.end());
    for (const auto doc : ask) {
      _s.known.Set(doc - doc_limits::min());
    }
    _table->Rewind();
    const auto kept =
      _table->Narrow(ask.data(), nullptr, static_cast<uint32_t>(ask.size()));
    for (uint32_t i = 0; i < kept; ++i) {
      _s.pass.Set(ask[i] - doc_limits::min());
    }
    _s.asked += ask.size();
    _s.admitted += kept;
  }

  bool operator()(uint32_t node) const {
    if (node >= _docs_count) {
      return false;
    }
    if (!_s.known.TestAndSet(node)) {
      ++_s.asked;
      if (_table->Admits(node + doc_limits::min())) {
        _s.pass.Set(node);
        ++_s.admitted;
      }
    }
    return _s.pass.Test(node);
  }

 private:
  detail::TableFilter* _table;
  WalkFilterScratch& _s;
  double _stall_share;
  doc_id_t _docs_count;
  bool _points;
};

class InnerAndTableFilter {
 public:
  InnerAndTableFilter(detail::LazyBitset& inner, const WalkFilter& table,
                      WalkFilterScratch& s) noexcept
    : _inner{&inner}, _table{&table}, _s{s} {}

  void Prepare(std::span<const uint32_t> batch) const {
    auto& keep = _s.keep;
    keep.clear();
    for (const auto node : batch) {
      if (_inner->Contains(node + doc_limits::min())) {
        keep.push_back(node);
      }
    }
    _table->Prepare(keep);
  }

  bool operator()(uint32_t node) const {
    return _inner->Contains(node + doc_limits::min()) && (*_table)(node);
  }

  bool Stalled() const noexcept { return _table->Stalled(); }

 private:
  detail::LazyBitset* _inner;
  const WalkFilter* _table;
  WalkFilterScratch& _s;
};

static_assert(
  requires(const WalkFilter& f) { f.Prepare(std::span<const uint32_t>{}); },
  "WalkFilter::Prepare must match the hop hook HnswExpandLevel looks for");
static_assert(
  requires(const InnerAndTableFilter& f) {
    f.Prepare(std::span<const uint32_t>{});
  }, "InnerAndTableFilter::Prepare must match it too");

inline constexpr double kWalkShare = 0.25;

double HnswWalkNodes(uint64_t matches, uint32_t ef, uint32_t m0,
                     uint64_t nodes) noexcept {
  if (matches == 0) {
    return static_cast<double>(nodes);
  }
  return kWalkShare * static_cast<double>(ef) * m0 * nodes /
         static_cast<double>(matches);
}

inline constexpr double kProbeFoldRatio = 4096;

inline constexpr double kPointReadFoldRatio = 32;

inline constexpr double kVectorPointReadFoldRatio = 456;

inline constexpr uint64_t kHnswColumnScanShare = 16;

inline constexpr double kWalkCandidateOverhead = 192;

inline constexpr uint64_t kPostingsPerFoldedWord = 4;

uint64_t AllDocsClauses(const QueryBuilder& query) noexcept {
  if (query.Kind() != QueryKind::Boolean) {
    return 0;
  }
  const auto& boolean = irs::utils::downCast<BooleanQuery>(query);
  uint64_t clauses = 0;
  for (const auto occur : {Occur::Must, Occur::Should, Occur::MustNot}) {
    clauses += boolean.Bucket(occur).all_docs.size();
    for (const auto& child : boolean.Queries(occur)) {
      clauses += AllDocsClauses(*child);
    }
  }
  return clauses;
}

uint64_t FoldPostings(const QueryBuilder& query, doc_id_t docs_count) noexcept {
  return query.Postings() + AllDocsClauses(query) * kPostingsPerFoldedWord *
                              detail::SegmentWords(docs_count);
}

double ScanCandidateCost(uint32_t record_size) noexcept {
  const auto r = static_cast<double>(record_size);
  return r / (r + kWalkCandidateOverhead);
}

uint32_t HnswCandidateBytes(uint32_t record_size, uint32_t d,
                            const QuantizerStats* stats) noexcept {
  if (record_size == 0) {
    return d * static_cast<uint32_t>(sizeof(float));
  }
  return stats && stats->Kind() == VectorQuantization::PQ
           ? record_size * static_cast<uint32_t>(1 + sizeof(float))
           : record_size;
}

inline constexpr uint64_t kTwoHopAdmittedNeighbours = 2;

bool HnswBridgeRejected(uint32_t record_size, uint32_t m0) noexcept {
  return static_cast<double>(record_size) >
         static_cast<double>(m0) * sizeof(uint32_t) + kWalkCandidateOverhead;
}

double HnswTwoHopShare(uint64_t matches, uint64_t nodes, uint32_t m0,
                       uint32_t record_size) noexcept {
  const auto p = std::min<double>(
    1, static_cast<double>(matches) / static_cast<double>(nodes));
  const auto crossed =
    static_cast<double>(m0) * sizeof(uint32_t) + kWalkCandidateOverhead;
  const auto scored = static_cast<double>(record_size) + kWalkCandidateOverhead;
  return p + (1 - p) * crossed / scored;
}

bool HnswPreferScan(uint64_t matches, uint32_t ef, uint32_t m0, uint64_t nodes,
                    uint32_t record_size, bool two_hop) noexcept {
  if (matches == 0 || nodes == 0) {
    return true;
  }
  double walk = HnswWalkNodes(matches, ef, m0, nodes);
  if (two_hop && matches * m0 >= kTwoHopAdmittedNeighbours * nodes) {
    walk *= HnswTwoHopShare(matches, nodes, m0, record_size);
  }
  const double scan =
    static_cast<double>(matches) * ScanCandidateCost(record_size);
  return scan <= walk;
}

struct HnswFilterPlan {
  bool walks = false;
  HnswWalk walk = HnswWalk::Through;
  bool two_hop = false;
  bool ask_per_hop = false;
  double read_cost = 0;
};

HnswFilterPlan PlanHnswFilter(HnswFilterMode forced,
                              HnswColumnFilter column_filter,
                              const HnswGraph& graph, uint32_t record,
                              uint32_t ef, uint64_t matches,
                              const detail::TableFilter* table) {
  HnswFilterPlan plan;
  plan.two_hop =
    forced == HnswFilterMode::Auto && HnswBridgeRejected(record, graph.M0());
  auto mode = forced;
  if (mode == HnswFilterMode::Auto) {
    mode = HnswPreferScan(matches, ef, graph.M0(), graph.Size(), record,
                          plan.two_hop)
             ? HnswFilterMode::Scan
             : HnswFilterMode::Walk;
  }
  const auto point_read =
    !table || plan.two_hop ? detail::PointRead::None : table->PointReads();
  const auto probe_ratio =
    point_read == detail::PointRead::Row      ? kPointReadFoldRatio
    : point_read == detail::PointRead::Vector ? kVectorPointReadFoldRatio
                                              : kProbeFoldRatio;
  plan.read_cost =
    HnswWalkNodes(matches, ef, graph.M0(), graph.Size()) * probe_ratio;
  plan.ask_per_hop = table && mode == HnswFilterMode::Walk &&
                     (column_filter == HnswColumnFilter::Read ||
                      (column_filter == HnswColumnFilter::Auto &&
                       plan.read_cost <= static_cast<double>(graph.Size())));
  switch (mode) {
    case HnswFilterMode::Walk:
      plan.walk = plan.two_hop && !plan.ask_per_hop ? HnswWalk::TwoHop
                  : forced == HnswFilterMode::Auto && !plan.ask_per_hop
                    ? HnswWalk::Adaptive
                    : HnswWalk::Through;
      plan.walks = true;
      break;
    case HnswFilterMode::Prune:
      plan.walk = HnswWalk::Prune;
      plan.walks = true;
      break;
    case HnswFilterMode::TwoHop:
      plan.walk = HnswWalk::TwoHop;
      plan.walks = true;
      break;
    case HnswFilterMode::Bridge:
      plan.walk = HnswWalk::Bridge;
      plan.walks = true;
      break;
    case HnswFilterMode::Scan:
    case HnswFilterMode::Auto:
      break;
  }
  return plan;
}

auto AdmitIn(detail::LazyBitset& set) {
  return [&set](uint32_t node) {
    return set.Contains(static_cast<doc_id_t>(node) + doc_limits::min());
  };
}

template<typename Dist>
void HnswAdmit(Dist& dist, uint32_t ef, HnswSearchScratch& s) {
  auto& nearest = s.nearest;
  s.scores.resize(s.batch.size());
  dist.Batch(s.batch, s.scores.data(),
             nearest.size() >= ef ? nearest.front().score : kHnswNoThreshold);
  for (size_t i = 0; i < s.batch.size(); ++i) {
    const HnswCandidate cand{s.scores[i], s.batch[i]};
    if (nearest.size() >= ef && cand.score <= nearest.front().score) {
      continue;
    }
    HnswKeepNearest(nearest, cand, ef);
  }
  s.batch.clear();
}

std::vector<uint32_t> AdmittedSeeds(detail::LazyBitset& set,
                                    const HnswGraph& graph, uint32_t want) {
  std::vector<uint32_t> seeds;
  const auto size = static_cast<uint64_t>(graph.Size());
  for (uint32_t k = 0; k < want; ++k) {
    const auto from =
      doc_limits::min() + static_cast<doc_id_t>(size * k / want);
    for (auto doc = set.Probe(from); !doc_limits::eof(doc);
         doc = set.Probe(doc + 1)) {
      const auto node = static_cast<uint32_t>(doc - doc_limits::min());
      if (node >= size) {
        break;
      }
      if (graph.LevelOf(node) != 0) {
        if (seeds.empty() || seeds.back() != node) {
          seeds.push_back(node);
        }
        break;
      }
    }
  }
  return seeds;
}

auto SetDocs(detail::LazyBitset& set) {
  return [&set](auto&& visit) {
    for (auto doc = set.Probe(doc_limits::min()); !doc_limits::eof(doc);
         doc = set.Probe(doc + 1)) {
      visit(doc);
    }
  };
}

auto IndexDocs(const QueryBuilder& inner, detail::TableFilter* table,
               doc_id_t docs_count) {
  return [&inner, table, docs_count](auto&& visit) {
    const auto root = docs::MakeRoot(inner, {});
    SlackBuf<doc_id_t, detail::kWindowDocs, doc_limits::kDocsSlack> docs;
    const auto end = doc_limits::min() + docs_count;
    for (auto min = doc_limits::min(); min < end; min += detail::kWindowDocs) {
      auto n =
        root->Run(min, std::min(min + detail::kWindowDocs, end), docs.data());
      if (table) {
        n = table->Narrow(docs.data(), nullptr, n);
      }
      for (uint32_t i = 0; i < n; ++i) {
        visit(docs[i]);
      }
    }
  };
}

template<typename Dist, typename Docs>
void HnswScanTopK(Docs&& docs, const HnswGraph& graph, Dist& dist, uint32_t ef,
                  HnswSearchScratch& s) {
  constexpr size_t kBatch = 256;
  s.nearest.clear();
  s.batch.clear();
  size_t limit = std::min<size_t>(kBatch, ef);
  docs([&](doc_id_t doc) {
    const auto node = static_cast<uint32_t>(doc - doc_limits::min());
    SDB_ASSERT(node < graph.Size());
    if (graph.LevelOf(node) != 0) {
      s.batch.push_back(node);
      if (s.batch.size() == limit) {
        HnswAdmit(dist, ef, s);
        limit = std::min(kBatch, 2 * limit);
      }
    }
  });
  if (!s.batch.empty()) {
    HnswAdmit(dist, ef, s);
  }
}

}  // namespace

HnswQuery::HnswQuery(const SubReader& segment,
                     std::shared_ptr<const HnswData> data,
                     const VectorFilterOptions& opts,
                     std::span<const float> query, uint32_t record_size,
                     HnswSearchLimits limits, score_t boost,
                     QueryBuilder::ptr&& inner, QueryBuilder::ptr&& index_part,
                     AnnQueryCache* cache)
  : QueryBuilderImpl{segment, static_cast<uint32_t>(segment.docs_count()),
                     QueryKind::Ann},
    _data{std::move(data)},
    _cache{cache},
    _inner{std::move(inner)},
    _index_part{std::move(index_part)},
    _index_part_postings{opts.index_part && _index_part
                           ? FoldPostings(*_index_part, static_cast<doc_id_t>(
                                                          segment.docs_count()))
                           : segment.docs_count() - segment.live_docs_count()},
    _exact{segment.Column(opts.column_id)},
    _query{query.size(),
           [&](float& slot, size_t i) noexcept { slot = query[i]; }},
    _metric{opts.metric},
    _d{static_cast<uint32_t>(query.size())},
    _record_size{record_size},
    _ef{limits.ef},
    _top_k{opts.top_k},
    _rescore_width{opts.rescore_width},
    _threshold{limits.threshold},
    _max_results{limits.max_results},
    _boost{boost},
    _filter_mode{opts.hnsw_filter_mode},
    _column_filter{opts.hnsw_column_filter},
    _has_column_part{opts.has_column_part},
    _inclusive{limits.inclusive} {}

template<typename Dist>
void HnswQuery::RunRadius(Dist& dist, detail::TableFilter* table,
                          HnswSearchScratch& scratch) const {
  Resolve(_inclusive, [&]<bool Inclusive>() {
    if (!_inner && !table) {
      HnswSearchRadius<Inclusive>(_data->graph, dist, _threshold, _max_results,
                                  scratch);
      return;
    }
    auto set = detail::MakeDocSet(
      _inner.get(), static_cast<doc_id_t>(_segment.docs_count()), table);
    HnswSearchRadius<Inclusive>(_data->graph, dist, _threshold, _max_results,
                                scratch, AdmitIn(set));
  });
}

template<typename Dist>
void HnswQuery::RunFiltered(Dist& dist, detail::TableFilter* table,
                            detail::TableFilter* columns,
                            detail::LazyBitset* admitted,
                            HnswSearchScratch& scratch) const {
  SDB_ASSERT(_ef != 0 && (_inner || table));
  SDB_ASSERT(!columns || _inner);
  SDB_ASSERT(!admitted || (!table && !columns));
  const auto& graph = _data->graph;
  const auto docs_count = static_cast<doc_id_t>(_segment.docs_count());
  const auto record = HnswCandidateBytes(_record_size, _d, _data->stats.get());
  const QueryBuilder* inner = _inner.get();
  auto* const index_table = table;
  std::optional<detail::LazyBitset> probe;
  uint64_t matches = 0;
  const auto reads = [&](uint64_t estimate) {
    const auto plan = PlanHnswFilter(_filter_mode, _column_filter, graph,
                                     record, _ef, estimate, columns);
    return plan.ask_per_hop &&
           (_column_filter == HnswColumnFilter::Read ||
            plan.read_cost + static_cast<double>(_index_part_postings) <
              static_cast<double>(FoldPostings(*_inner, docs_count)));
  };
  const auto expected = [rest = table ? table->Share() : 1.0](uint64_t count) {
    return static_cast<uint64_t>(
      std::llround(static_cast<double>(count) * rest));
  };
  uint64_t most = docs_count;
  bool by_columns = false;
  if (columns && reads(_inner->EstimateMax())) {
    matches = expected(_inner->EstimateMatches());
    by_columns = reads(matches);
    if (by_columns) {
      SDB_IF_FAILURE("irs::HnswReadsColumns") {
        THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
      }
      most = _inner->EstimateMax();
      inner = _index_part.get();
      table = columns;
    }
  }
  if (!by_columns) {
    if (!inner) {
      matches = expected(docs_count);
    } else if (!table && inner->Kind() == QueryKind::Boolean &&
               inner->EstimateMin() != inner->EstimateMax()) {
      if (!admitted) {
        probe.emplace(detail::MakeDocSet(inner, docs_count, nullptr));
      }
      matches = most = admitted ? admitted->Count() : probe->Count();
    } else {
      matches = expected(inner->EstimateMatches());
      most = inner->EstimateMax();
    }
  }
  const auto plan = PlanHnswFilter(_filter_mode, _column_filter, graph, record,
                                   _ef, matches, table);
  if (plan.ask_per_hop) {
    probe.reset();
  }
  std::optional<detail::LazyBitset> own;
  if (!admitted) {
    own.emplace(probe ? std::move(*probe)
                      : detail::MakeDocSet(inner, docs_count,
                                           plan.ask_per_hop ? nullptr : table));
  }
  auto& set = admitted ? *admitted : *own;
  const auto admit = AdmitIn(set);
  uint64_t budget = matches;
  scratch.admit_share =
    std::min(1.0, static_cast<double>(matches) /
                    static_cast<double>(std::max<uint64_t>(1, graph.Size())));
  const auto walked = [&](bool complete) {
    return complete &&
           (scratch.nearest.size() >= _ef || scratch.nearest.size() >= most);
  };
  const auto run = [&](const auto& acc) {
    bool done = false;
    if (plan.walks) {
      Resolve(plan.walk, [&]<HnswWalk Walk>() {
        done =
          walked(HnswSearchTopK<Walk>(graph, dist, _ef, scratch, acc, budget));
      });
    }
    return done;
  };
  if (plan.ask_per_hop) {
    WalkFilterScratch walk_scratch;
    const WalkFilter walk_filter{
      *table, docs_count, HnswWalkVisits(_ef, graph.M0()),
      by_columns && _column_filter == HnswColumnFilter::Auto
        ? scratch.admit_share
        : 0.0,
      walk_scratch};
    const bool done =
      inner ? run(InnerAndTableFilter{set, walk_filter, walk_scratch})
            : run(walk_filter);
    if (done) {
      return;
    }
    if (walk_filter.Stalled()) {
      SDB_IF_FAILURE("irs::HnswColumnsStalled") {
        THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
      }
      RunFiltered(dist, index_table, nullptr, nullptr, scratch);
      return;
    }
    table->Rewind();
    set = detail::MakeDocSet(inner, docs_count, table);
  } else if (run(admit)) {
    return;
  } else if (((plan.two_hop && plan.walk == HnswWalk::TwoHop) ||
              plan.walk == HnswWalk::Adaptive) &&
             scratch.scored < budget) {
    budget -= scratch.scored;
    const auto seeds = AdmittedSeeds(set, graph, 2 * _ef);
    if (walked(HnswSearchTopKFrom<HnswWalk::TwoHop>(graph, dist, _ef, scratch,
                                                    seeds, admit, budget))) {
      return;
    }
  }
  SDB_IF_FAILURE("irs::HnswFilteredScan") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  if (inner && set.Filled() == doc_limits::min()) {
    HnswScanTopK(IndexDocs(*inner, table, docs_count), graph, dist, _ef,
                 scratch);
  } else {
    HnswScanTopK(SetDocs(set), graph, dist, _ef, scratch);
  }
}

void HnswQuery::PrepareDistance() const {
  _distance_prepared.Call([&] {
    std::span<const float> query = _query;
    if (_data->rotation) {
      _panorama =
        RotateQuery(_cache, _data->rotation, _data->byte_rotation, _query);
      query = _panorama->rotated;
    }
    if (_data->stats) {
      _codebook = _ef == 0 ? _data->stats->MakeRangeCodebook(query)
                           : QueryCodebook(_cache, *_data->stats, query);
      SDB_ASSERT(_codebook);
    }
  });
}

bool HnswQuery::ScansByColumn() const {
  if (_ef == 0 || !_exact || !_data->rotation || !_inner ||
      _inner->Kind() == QueryKind::Boolean || !_segment.GetColReader()) {
    return false;
  }
  const auto matches = _inner->EstimateMax();
  const uint64_t share =
    _data->byte_rotation ? 2 * kHnswColumnScanShare : kHnswColumnScanShare;
  if (matches * share > _d) {
    return false;
  }
  if (_filter_mode != HnswFilterMode::Auto) {
    return _filter_mode == HnswFilterMode::Scan;
  }
  return !PlanHnswFilter(
            _filter_mode, _column_filter, _data->graph,
            HnswCandidateBytes(_record_size, _d, _data->stats.get()), _ef,
            matches, nullptr)
            .walks;
}

void HnswQuery::ScanColumn(HnswSearchScratch& s) const {
  SDB_ASSERT(_inner);
  const auto docs_count = static_cast<doc_id_t>(_segment.docs_count());
  detail::RawVectorReader reader{*_exact, *_segment.GetColReader(), _d};
  reader.SetQuery(_query, _metric);
  std::vector<doc_id_t> docs;
  HnswColumnDist dist{.reader = &reader, .docs = &docs};
  HnswScanTopK(IndexDocs(*_inner, nullptr, docs_count), _data->graph, dist, _ef,
               s);
}

std::vector<ScoreDoc> HnswQuery::RunSearch(detail::TableFilter* table,
                                           detail::TableFilter* columns,
                                           std::vector<score_t>* spreads,
                                           detail::LazyBitset* admitted) const {
  HnswSearchScratch scratch;
  std::vector<score_t> widened;
  bool wide = false;
  if (table && !table->Foldable()) {
    table = nullptr;
  }
  if (!_has_column_part || (columns && !columns->Foldable())) {
    columns = nullptr;
  }
  if (!table && ScansByColumn()) {
    ScanColumn(scratch);
    return CollectHits(scratch.nearest, _segment);
  }
  PrepareDistance();
  WithHnswDist(*_data, _query, _codebook, _panorama.get(), _metric, _d,
               _record_size, [&](auto& dist) {
                 if (_ef == 0) {
                   RunRadius(dist, table, scratch);
                 } else if (_inner || table) {
                   RunFiltered(dist, table, columns, admitted, scratch);
                 } else {
                   HnswSearchTopK(_data->graph, dist, _ef, scratch);
                 }
                 if constexpr (requires { dist.qr; }) {
                   if (spreads && _ef != 0 && _rescore_width > 0.f) {
                     HnswWiden(*dist.qr, *_data, _record_size, _rescore_width,
                               _top_k, scratch, widened);
                     wide = true;
                   }
                 }
               });
  auto hits = wide ? CollectHits(scratch.nearest, _segment, widened, *spreads)
                   : CollectHits(scratch.nearest, _segment);
  if (_ef == 0 && _data->stats && _exact && !hits.empty()) {
    RerankExactDistances(_segment, *_exact, _d, _query, _metric, hits);
    std::erase_if(hits, [&](const ScoreDoc& hit) {
      return _inclusive ? hit.score < _threshold : hit.score <= _threshold;
    });
  }
  return hits;
}

void HnswSearchBatch(const SubReader& segment, const HnswData& data,
                     const VectorFilterOptions& opts, uint32_t record_size,
                     uint32_t ef, const ann::QueryBatch& batch, score_t boost,
                     std::span<ann::Collector> collectors,
                     const AnnEntries* entries, const uint64_t* admitted) {
  constexpr size_t kLockstep = 8;
  const auto& graph = data.graph;
  const auto d = batch.d;
  const auto count = batch.Size();
  if (graph.Empty() || count == 0) {
    return;
  }
  const auto queries = batch.vectors;
  std::vector<std::shared_ptr<const PanoramaQuery>> panoramas(count);
  std::vector<HnswDistInput> inputs(count);
  for (uint32_t q = 0; q < count; ++q) {
    const std::span<const float> query{queries.data() + size_t{q} * d, d};
    if (data.rotation) {
      panoramas[q] =
        RotateQuery(nullptr, data.rotation, data.byte_rotation, query);
    }
    inputs[q] = {
      .query = query,
      .codebook =
        data.stats ? QueryCodebook(nullptr, *data.stats,
                                   panoramas[q] ? panoramas[q]->rotated : query)
                   : nullptr,
      .panorama = panoramas[q].get(),
    };
  }
  WithHnswDists(data, inputs, opts.metric, d, record_size, [&](auto dists) {
    std::vector<HnswCandidate> starts(count);
    {
      HnswSearchScratch scratch;
      for (uint32_t q = 0; q < count; ++q) {
        HnswResetSearch(scratch);
        starts[q] = HnswDescendToBase(graph, dists[q], ef, scratch);
      }
    }
    std::vector<uint32_t> order(count);
    absl::c_iota(order, 0);
    absl::c_stable_sort(order, [&](uint32_t l, uint32_t r) {
      return starts[l].node < starts[r].node;
    });
    std::array<HnswSearchScratch, kLockstep> scratch;
    std::vector<size_t> active;
    std::vector<score_t> widened;
    std::vector<score_t> spreads;
    std::vector<score_t> scores;
    std::vector<doc_id_t> docs;
    for (size_t first = 0; first < count; first += kLockstep) {
      const auto group = std::span<const uint32_t>{order}.subspan(
        first, std::min(kLockstep, count - first));
      active.clear();
      for (size_t i = 0; i < group.size(); ++i) {
        auto& s = scratch[i];
        const auto entry = starts[group[i]];
        HnswResetSearch(s);
        s.visited.Reset(graph.Size(), HnswWalkVisits(ef, graph.M0()),
                        HnswWalks::One);
        s.visited.TestAndSet(entry.node);
        s.frontier.assign(1, entry);
        s.nearest.assign(1, entry);
        active.push_back(i);
      }
      while (!active.empty()) {
        std::erase_if(active, [&](size_t i) {
          return HnswExpandOne(graph, dists[group[i]], 0, ef, scratch[i],
                               HnswAcceptAll{}) != HnswStep::Continue;
        });
      }
      for (size_t i = 0; i < group.size(); ++i) {
        const auto q = group[i];
        auto& s = scratch[i];
        bool wide = false;
        if constexpr (requires { dists[q].qr; }) {
          if (opts.rescore_width > 0.f) {
            HnswWiden(*dists[q].qr, data, record_size, opts.rescore_width,
                      opts.top_k, s, widened);
            wide = true;
          }
        }
        const auto hits =
          wide ? CollectHits(s.nearest, segment, widened, spreads, entries,
                             admitted)
               : CollectHits(s.nearest, segment, entries, admitted);
        if (!wide) {
          spreads.assign(hits.size(), 0.f);
        }
        docs.resize(hits.size());
        scores.resize(hits.size());
        for (size_t h = 0; h < hits.size(); ++h) {
          docs[h] = hits[h].doc;
          scores[h] = hits[h].score * boost;
          spreads[h] *= boost;
        }
        if (!hits.empty()) {
          collectors[q].Append(docs.data(), scores.data(), spreads.data(),
                               hits.size());
        }
      }
    }
  });
}

}  // namespace irs
