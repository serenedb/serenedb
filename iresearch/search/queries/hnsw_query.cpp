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

#include <algorithm>
#include <bit>
#include <cmath>
#include <iresearch/common/fault_points.hpp>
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

template<typename Fn>
void WithHnswDist(const HnswData& data, std::span<const float> query,
                  const std::shared_ptr<const QuantizerCodebook>& codebook,
                  const PanoramaQuery* panorama, VectorMetric metric,
                  uint32_t d, uint32_t record_size, Fn&& fn) {
  if (codebook) {
    auto reader = MakeQuantizerReader(codebook);
    reader->StartCluster(data.centroid.empty() ? nullptr
                                               : data.centroid.data());
    HnswCodeDist dist{.codes = data.codes.data(),
                      .record_size = record_size,
                      .qr = reader.get()};
    if (panorama && !data.tails.empty()) {
      dist.bound = {.width = kHnswCodeLevel,
                    .query_step = kHnswPanoramaLevel,
                    .query = panorama->tails,
                    .rows = data.tails.data(),
                    .row_stride = HnswCodeTails(d)};
    }
    fn(dist);
    return;
  }
  Resolve<RawMetricAxis>(metric, [&]<VectorMetric M>() {
    if constexpr (M == VectorMetric::L2Sqr || M == VectorMetric::InnerProduct) {
      if (panorama) {
        HnswPanoramaDist<M> dist{.base = data.vectors.data(),
                                 .d = d,
                                 .q = panorama->rotated.data(),
                                 .tails = panorama->tails.data(),
                                 .norms = data.norms.data()};
        fn(dist);
        return;
      }
    }
    HnswQueryDist<M> dist{
      .base = data.vectors.data(), .d = d, .q = query.data()};
    fn(dist);
  });
}

std::vector<ScoreDoc> CollectHits(std::span<const HnswCandidate> found,
                                  const SegmentView& segment) {
  const auto* mask = segment.Deleted();
  const auto end = doc_limits::min() + static_cast<doc_id_t>(segment.Docs());
  std::vector<ScoreDoc> hits;
  hits.reserve(found.size());
  for (const auto& c : found) {
    const auto doc = static_cast<doc_id_t>(c.node) + doc_limits::min();
    SDB_ENSURE(doc >= doc_limits::min() && doc < end,
               "an hnsw hit is outside its segment");
    if (mask && mask->Contains(doc)) {
      continue;
    }
    hits.push_back({.score = c.score, .doc = doc});
  }
  absl::c_sort(
    hits, [](const ScoreDoc& l, const ScoreDoc& r) { return l.doc < r.doc; });
  return hits;
}

std::vector<ScoreDoc> CollectHits(std::span<const HnswCandidate> found,
                                  const SegmentView& segment,
                                  std::span<const score_t> spreads,
                                  std::vector<score_t>& spread_out) {
  SDB_ASSERT(spreads.size() == found.size());
  std::vector<uint32_t> order(found.size());
  std::iota(order.begin(), order.end(), 0);
  absl::c_sort(order, [&](uint32_t l, uint32_t r) {
    return found[l].node < found[r].node;
  });
  const auto* mask = segment.Deleted();
  const auto end = doc_limits::min() + static_cast<doc_id_t>(segment.Docs());
  std::vector<ScoreDoc> hits;
  hits.reserve(found.size());
  spread_out.clear();
  spread_out.reserve(found.size());
  for (const auto i : order) {
    const auto doc = static_cast<doc_id_t>(found[i].node) + doc_limits::min();
    SDB_ENSURE(doc >= doc_limits::min() && doc < end,
               "an hnsw hit is outside its segment");
    if (mask && mask->Contains(doc)) {
      continue;
    }
    hits.push_back({.score = found[i].score, .doc = doc});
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

template<typename Dist, typename Accept>
void HnswAdmit(Dist& dist, uint32_t ef, HnswSearchScratch& s,
               const Accept& accept) {
  auto& nearest = s.nearest;
  s.scores.resize(s.batch.size());
  dist.Batch(s.batch, s.scores.data(),
             nearest.size() >= ef ? nearest.front().score : kHnswNoThreshold);
  for (size_t i = 0; i < s.batch.size(); ++i) {
    const HnswCandidate cand{s.scores[i], s.batch[i]};
    if (nearest.size() >= ef && cand.score <= nearest.front().score) {
      continue;
    }
    if (accept(cand.node)) {
      HnswKeepNearest(nearest, cand, ef);
    }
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

template<typename Dist, typename Docs, typename Accept = HnswAcceptAll>
void HnswScanTopK(Docs&& docs, const HnswGraph& graph, Dist& dist, uint32_t ef,
                  HnswSearchScratch& s, const Accept& accept = {}) {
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
        HnswAdmit(dist, ef, s, accept);
        limit = std::min(kBatch, 2 * limit);
      }
    }
  });
  if (!s.batch.empty()) {
    HnswAdmit(dist, ef, s, accept);
  }
}

struct NearerHit {
  bool operator()(const ScoreDoc& l, const ScoreDoc& r) const noexcept {
    return l.score > r.score;
  }
};

void CheckHits(detail::TableFilter& filter, std::span<const ScoreDoc> hits,
               std::vector<ScoreDoc>& passed) {
  doc_id_t docs[kScoreBlock];
  score_t scores[kScoreBlock];
  filter.Rewind();
  for (size_t first = 0; first < hits.size(); first += kScoreBlock) {
    const auto block =
      hits.subspan(first, std::min<size_t>(kScoreBlock, hits.size() - first));
    for (size_t i = 0; i < block.size(); ++i) {
      docs[i] = block[i].doc;
      scores[i] = block[i].score;
    }
    const auto n =
      filter.Narrow(docs, scores, static_cast<uint32_t>(block.size()));
    for (uint32_t i = 0; i < n; ++i) {
      passed.push_back({.score = scores[i], .doc = docs[i]});
    }
  }
}

size_t CheckNearestFirst(detail::TableFilter& filter, size_t k,
                         std::span<ScoreDoc> hits,
                         std::vector<ScoreDoc>& passed) {
  SDB_ASSERT(k != 0);
  for (size_t checked = 0;;) {
    const auto rest = hits.subspan(checked);
    size_t n = 0;
    if (passed.size() < k) {
      n = std::min(rest.size(), std::max(k - passed.size(), checked));
    } else {
      const auto kth = passed.begin() + (k - 1);
      absl::c_nth_element(passed, kth, NearerHit{});
      n = static_cast<size_t>(absl::c_count_if(
        rest,
        [bar = kth->score](const ScoreDoc& hit) { return hit.score > bar; }));
    }
    if (n == 0) {
      return checked;
    }
    absl::c_nth_element(rest, rest.begin() + (n - 1), NearerHit{});
    const auto next = rest.first(n);
    absl::c_sort(
      next, [](const ScoreDoc& l, const ScoreDoc& r) { return l.doc < r.doc; });
    CheckHits(filter, next, passed);
    checked += n;
  }
}

template<typename Dist>
class HnswPassingDist {
 public:
  HnswPassingDist(Dist& dist, detail::LazyBitset& set,
                  detail::TableFilter& filter, float width, size_t nodes,
                  size_t visits)
    : _dist{&dist}, _set{&set}, _filter{&filter}, _width{width} {
    _passed.Reset(nodes, visits, HnswWalks::One);
  }

  bool Passed(uint32_t node) const noexcept { return _passed.Test(node); }

  void Prefetch(uint32_t id) const noexcept { _dist->Prefetch(id); }

  score_t One(uint32_t id) {
    score_t out;
    Batch({&id, 1}, &out);
    return out;
  }

  void Batch(std::span<const uint32_t> ids, score_t* out,
             score_t threshold = kHnswNoThreshold) {
    if constexpr (requires { _dist->qr; }) {
      if (_width > 0.f) {
        _dist->Batch(ids, out);
        _errors.resize(ids.size());
        _dist->qr->ScoreErrors(_dist->codes, _dist->record_size, ids,
                               {out, ids.size()}, _errors.data());
        Check<true>(ids, out, threshold);
        return;
      }
    }
    _dist->Batch(ids, out, threshold);
    Check<false>(ids, out, threshold);
  }

 private:
  static constexpr size_t kBlock = 256;

  template<bool Estimates>
  void Check(std::span<const uint32_t> ids, score_t* out, score_t threshold) {
    doc_id_t docs[kBlock];
    score_t scores[kBlock];
    for (size_t first = 0; first < ids.size(); first += kBlock) {
      const auto block =
        ids.subspan(first, std::min(kBlock, ids.size() - first));
      uint32_t n = 0;
      for (size_t i = 0; i < block.size(); ++i) {
        auto reach = out[first + i];
        if constexpr (Estimates) {
          reach += _width * _errors[first + i];
        }
        const auto doc = static_cast<doc_id_t>(block[i]) + doc_limits::min();
        if (reach > threshold && _set->Contains(doc)) {
          docs[n] = doc;
          scores[n++] = out[first + i];
        }
      }
      n = _filter->NarrowScores(docs, scores, n);
      for (size_t i = 0, j = 0; j < n; ++i) {
        if (block[i] != docs[j] - doc_limits::min()) {
          continue;
        }
        _passed.Set(block[i]);
        if constexpr (Estimates) {
          out[first + i] = scores[j];
        }
        ++j;
      }
    }
  }

  Dist* _dist;
  detail::LazyBitset* _set;
  detail::TableFilter* _filter;
  HnswVisited _passed;
  std::vector<score_t> _errors;
  float _width;
};

}  // namespace

HnswQuery::HnswQuery(const SegmentView& segment, const HnswData& data,
                     const VectorFilterOptions& opts, uint32_t record_size,
                     HnswSearchLimits limits, score_t boost,
                     QueryBuilder::ptr&& inner, QueryBuilder::ptr&& index_part,
                     AnnQueryCache* cache)
  : QueryBuilderImpl{segment, static_cast<uint32_t>(segment.Docs()),
                     QueryKind::Ann},
    _data{&data},
    _cache{cache},
    _inner{std::move(inner)},
    _index_part{std::move(index_part)},
    _index_part_postings{
      opts.index_part && _index_part
        ? FoldPostings(*_index_part, static_cast<doc_id_t>(segment.Docs()))
        : segment.Docs() - segment.LiveDocs()},
    _exact{segment.Column(opts.column_id)},
    _query{opts.query.size(),
           [&](float& slot, size_t i) noexcept { slot = opts.query[i]; }},
    _metric{opts.metric},
    _d{static_cast<uint32_t>(opts.query.size())},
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
    _inclusive{limits.inclusive} {
  if (_metric == VectorMetric::Cosine) {
    duckdb::L2NormalizeOp::Operation(_query.data(), _query.data(), _d);
  }
}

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
      _inner.get(), static_cast<doc_id_t>(_segment.Docs()), table);
    HnswSearchRadius<Inclusive>(_data->graph, dist, _threshold, _max_results,
                                scratch, AdmitIn(set));
  });
}

template<typename Dist>
void HnswQuery::RunFiltered(Dist& dist, detail::TableFilter* table,
                            detail::TableFilter* columns,
                            HnswSearchScratch& scratch) const {
  SDB_ASSERT(_ef != 0 && (_inner || table));
  SDB_ASSERT(!columns || _inner);
  const auto& graph = _data->graph;
  const auto docs_count = static_cast<doc_id_t>(_segment.Docs());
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
      probe.emplace(detail::MakeDocSet(inner, docs_count, nullptr));
      matches = most = probe->Count();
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
  auto set = probe ? std::move(*probe)
                   : detail::MakeDocSet(inner, docs_count,
                                        plan.ask_per_hop ? nullptr : table);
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
      RunFiltered(dist, index_table, nullptr, scratch);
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

template<typename Dist>
void HnswQuery::WalkPassing(Dist& dist, detail::TableFilter& filter,
                            HnswSearchScratch& scratch) const {
  const auto& graph = _data->graph;
  const auto record = HnswCandidateBytes(_record_size, _d, _data->stats.get());
  const auto ef = std::max(_ef, _top_k);
  filter.Rewind();
  auto set = detail::MakeDocSet(
    _inner.get(), static_cast<doc_id_t>(_segment.Docs()), &filter);
  const auto matches = set.Count();
  HnswPassingDist passing{dist,         set,
                          filter,       _rescore_width,
                          graph.Size(), HnswWalkVisits(ef, graph.M0())};
  const auto accept = [&](uint32_t node) { return passing.Passed(node); };
  const auto budget = static_cast<uint64_t>(static_cast<double>(matches) *
                                            ScanCandidateCost(record));
  const bool walks = PlanHnswFilter(_filter_mode, _column_filter, graph, record,
                                    ef, matches, nullptr)
                       .walks;
  if (walks && HnswSearchTopK(graph, passing, ef, scratch, accept, budget) &&
      scratch.nearest.size() >= ef) {
    return;
  }
  SDB_IF_FAILURE("irs::HnswFilteredScan") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  HnswScanTopK(SetDocs(set), graph, passing, ef, scratch, accept);
}

const HnswQuery::PreparedDistance& HnswQuery::Distance() const {
  return _distance.Get([&] {
    PreparedDistance prepared;
    std::span<const float> query = _query;
    if (_data->rotation) {
      prepared.panorama =
        RotateQuery(_cache, _data->rotation, _data->byte_rotation, _query);
      query = prepared.panorama->rotated;
    }
    if (_data->stats) {
      prepared.codebook = _ef == 0
                            ? _data->stats->MakeRangeCodebook(query)
                            : QueryCodebook(_cache, *_data->stats, query);
      SDB_ASSERT(prepared.codebook);
    }
    return prepared;
  });
}

bool HnswQuery::ScansByColumn() const {
  if (_ef == 0 || !_exact || !_data->rotation || !_inner ||
      _inner->Kind() == QueryKind::Boolean) {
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
  const auto docs_count = static_cast<doc_id_t>(_segment.Docs());
  detail::RawVectorReader reader{*_exact, _segment.Base().Reader(), _d};
  reader.SetQuery(_query, _metric);
  std::vector<doc_id_t> docs;
  HnswColumnDist dist{.reader = &reader, .docs = &docs};
  HnswScanTopK(IndexDocs(*_inner, nullptr, docs_count), _data->graph, dist, _ef,
               s);
}

void HnswQuery::Widen(QuantizerReader& reader, HnswSearchScratch& scratch,
                      std::vector<score_t>& spreads, uint32_t top_k) const {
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
  reader.ScoreErrors(_data->codes.data(), _record_size, ids, estimates, errors);
  const auto z = _rescore_width;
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

std::vector<ScoreDoc> HnswQuery::RunSearch(
  detail::TableFilter* table, detail::TableFilter* columns,
  std::vector<score_t>* spreads) const {
  HnswSearchScratch scratch;
  std::vector<score_t> widened;
  bool wide = false;
  auto top_k = _top_k;
  if (table && !table->Foldable()) {
    table = nullptr;
    top_k = 0;
  }
  if (!_has_column_part || (columns && !columns->Foldable())) {
    columns = nullptr;
  }
  if (!table && ScansByColumn()) {
    ScanColumn(scratch);
    return CollectHits(scratch.nearest, _segment);
  }
  const auto& distance = Distance();
  WithHnswDist(*_data, _query, distance.codebook, distance.panorama.get(),
               _metric, _d, _record_size, [&](auto& dist) {
                 if (_ef == 0) {
                   RunRadius(dist, table, scratch);
                 } else if (_inner || table) {
                   RunFiltered(dist, table, columns, scratch);
                 } else {
                   HnswSearchTopK(_data->graph, dist, _ef, scratch);
                 }
                 if constexpr (requires { dist.qr; }) {
                   if (spreads && _ef != 0 && _rescore_width > 0.f) {
                     Widen(*dist.qr, scratch, widened, top_k);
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

score_t HnswQuery::BestLeftOut(std::span<const ScoreDoc> hits) const {
  if (_ef != 0 && hits.size() >= _ef) {
    return std::ranges::min(hits, {}, &ScoreDoc::score).score;
  }
  const auto levels = _data->graph.Levels();
  const bool whole =
    _ef == 0 || _inner ||
    hits.size() + absl::c_count(levels, uint8_t{0}) >= levels.size();
  return whole ? std::numeric_limits<score_t>::lowest()
               : std::numeric_limits<score_t>::infinity();
}

score_t HnswQuery::KeepPassing(detail::TableFilter& filter,
                               std::span<const score_t> spreads,
                               std::vector<ScoreDoc>& hits) const {
  std::vector<ScoreDoc> passed;
  passed.reserve(hits.size());
  auto checked = hits.size();
  if (spreads.empty()) {
    CheckHits(filter, hits, passed);
  } else {
    for (size_t i = 0; i < hits.size(); ++i) {
      hits[i].score += spreads[i];
    }
    checked = CheckNearestFirst(filter, _top_k, hits, passed);
  }
  const auto rejected = checked - passed.size();
  const bool enough =
    passed.size() >= _top_k && (spreads.empty() || 2 * rejected <= hits.size());
  auto left_out = std::numeric_limits<score_t>::lowest();
  if (rejected != 0 && !enough) {
    const auto best = BestLeftOut(hits);
    const auto nearer = absl::c_count_if(
      passed, [best](const ScoreDoc& hit) { return hit.score >= best; });
    if (static_cast<size_t>(nearer) < _top_k && filter.MayPassBelow(best)) {
      left_out = best;
    }
  }
  hits = std::move(passed);
  return left_out;
}

std::vector<ScoreDoc> HnswQuery::SearchPassing(
  detail::TableFilter& filter) const {
  SDB_IF_FAILURE("irs::HnswSearchesPassing") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  HnswSearchScratch scratch;
  const auto& distance = Distance();
  WithHnswDist(*_data, _query, distance.codebook, distance.panorama.get(),
               _metric, _d, _record_size,
               [&](auto& dist) { WalkPassing(dist, filter, scratch); });
  return CollectHits(scratch.nearest, _segment);
}

}  // namespace irs
