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
#include <cmath>
#include <iterator>
#include <limits>
#include <memory>
#include <ranges>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/ann/batch.hpp"
#include "iresearch/search/ann/family.hpp"
#include "iresearch/search/filters/vector_similarity.hpp"
#include "iresearch/search/queries/vector_similarity.hpp"
#include "iresearch/utils/distance/array_kernels.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sort/select.hpp"
#include "server/execution/index_scan/plan.hpp"
#include "server/execution/index_scan/state.hpp"

namespace sdb::connector {

irs::detail::RawVectorReader* VectorScanLocalState::Rescorer(
  const ScanGlobalState& g, uint32_t seg) {
  SDB_ASSERT(g.vector_scorer);
  const auto& vs = *g.vector_scorer;
  if (rescorers.empty()) {
    rescorers.resize(g.reader.size());
  }
  auto& reader = rescorers[seg];
  if (!reader) {
    const auto& sub = g.reader[seg];
    const auto* column = sub.Column(vs.field_id);
    if (!column) {
      return nullptr;
    }
    if (!vs.maxsim) {
      reader = std::make_unique<irs::detail::RawVectorReader>(
        *column, sub.Base().Reader(), vs.dims);
      if (!vs.query_vector.empty()) {
        reader->SetQuery(vs.query_vector, vs.metric);
      }
      return reader.get();
    }
    const auto* entries = sub.Base().Reader().Entries(vs.field_id);
    if (!entries) {
      return nullptr;
    }
    reader = std::make_unique<irs::detail::RawVectorReader>(
      entries->Vectors(), sub.Base().Reader(), vs.dims);
    reader->SetMaxSim(vs.query_vector, *entries);
  }
  return reader.get();
}

namespace {

void LookUpHits(duckdb::ClientContext& ctx, ScanGlobalState& g,
                RankedLocalState& l, std::span<irs::ScoreDoc> hits,
                duckdb::DataChunk& batch,
                std::vector<irs::ScoreDoc>& row_hits) {
  SortByAddress(hits);
  const auto units = FetchUnitsOf(g, hits);
  PrefetchColumns(g, l, hits, units);
  for (size_t u = 0; u < units.size(); ++u) {
    const auto& unit = units[u];
    const auto part = hits.subspan(unit.first, unit.count);
    auto fetched = FetchHits(ctx, g, l, l.fetch_tmp, unit.seg, part,
                             u == 0 || units[u - 1].seg != unit.seg);
    MaterializeHits(ctx, g, l, *fetched.chunk, *fetched.pk, part, batch,
                    row_hits);
  }
}

std::span<irs::ScoreDoc> ScoredHits(std::span<irs::ScoreDoc> hits) {
  return {hits.begin(), absl::c_partition(hits, [](const irs::ScoreDoc& hit) {
            return !std::isnan(hit.score);
          })};
}

size_t PartitionByScore(const ScanGlobalState& g, AnnLocalState& l,
                        std::span<irs::ScoreDoc> hits) {
  const auto condition = absl::c_find_if(
    g.col_filters, [](const auto& filter) { return filter.is_score; });
  if (!g.vector_scorer->maxsim || condition == g.col_filters.end() ||
      hits.empty()) {
    return hits.size();
  }
  l.rescore_docs.resize(hits.size());
  l.rescore_scores.resize(hits.size());
  for (size_t i = 0; i < hits.size(); ++i) {
    l.rescore_docs[i] = static_cast<irs::doc_id_t>(i);
    l.rescore_scores[i] = hits[i].score;
  }
  const auto kept = irs::ColFilterChain::FilterDocsScores(
    l.filter_states.State(*g.client_context, *condition->filter),
    l.rescore_docs.data(), l.rescore_scores.data(), hits.size());
  for (size_t i = 0; i < kept; ++i) {
    std::swap(hits[i], hits[l.rescore_docs[i]]);
  }
  return kept;
}

std::span<irs::ScoreDoc> KeepByBound(ScanGlobalState& g, AnnLocalState& l,
                                     std::span<irs::ScoreDoc> hits) {
  const auto kept = PartitionByScore(g, l, hits);
  if (kept != hits.size()) {
    absl::MutexLock lock{&g.ann.best_mutex};
    g.ann.rejected.append_range(hits.subspan(kept));
  }
  return hits.first(kept);
}

void RescoreUnit(const ScanGlobalState& g, AnnLocalState& l,
                 std::span<irs::ScoreDoc> hits) {
  auto* reader = l.Rescorer(g, hits.front().segment_idx);
  if (!reader) {
    return;
  }
  l.rescore_docs.resize(hits.size());
  l.rescore_scores.resize(hits.size());
  for (size_t i = 0; i < hits.size(); ++i) {
    l.rescore_docs[i] = hits[i].doc;
  }
  reader->ComputeDistances(l.rescore_docs, l.rescore_scores);
  for (size_t i = 0; i < hits.size(); ++i) {
    hits[i].score = l.rescore_scores[i];
  }
}

irs::score_t RescoreBar(const ScanGlobalState::AnnState& a) noexcept {
  return std::max(a.rescore_bar.load(std::memory_order_acquire),
                  a.floor->Load());
}

void PushBest(ScanGlobalState& g, std::span<const irs::ScoreDoc> hits) {
  auto& a = g.ann;
  absl::MutexLock lock{&a.best_mutex};
  if (!a.best) {
    a.best.emplace(g.topk.limit);
  }
  for (const auto& hit : hits) {
    if (hit.score > g.score_static_floor) {
      a.best->Push(hit);
    }
  }
  if (a.best->Full() &&
      a.best->Worst().score > a.rescore_bar.load(std::memory_order_relaxed)) {
    a.rescore_bar.store(a.best->Worst().score, std::memory_order_release);
  }
}

void RescoreWhileReachable(ScanGlobalState& g, AnnLocalState& l,
                           std::span<irs::ScoreDoc> pool) {
  auto& a = g.ann;
  const auto reachable =
    absl::c_partition(pool, [bar = RescoreBar(a)](const irs::ScoreDoc& hit) {
      return hit.score >= bar;
    });
  pool = pool.first(static_cast<size_t>(reachable - pool.begin()));
  const auto lower = [](const irs::ScoreDoc& l, const irs::ScoreDoc& r) {
    return l.score < r.score;
  };
  absl::c_make_heap(pool, lower);
  constexpr size_t kAhead = 8;
  constexpr size_t kNear = 2;
  constexpr size_t kPushBatch = 8;
  struct Row {
    irs::detail::RawVectorReader* reader = nullptr;
    const irs::byte_type* data = nullptr;
  };
  std::array<Row, kAhead + 1> rows;
  std::array<irs::ScoreDoc, kPushBatch> pending;
  size_t pending_size = 0;
  const auto push = [&] {
    const auto hits = std::span{pending}.first(pending_size);
    PushBest(g, hits.first(PartitionByScore(g, l, hits)));
    pending_size = 0;
  };
  size_t heap_size = pool.size();
  for (size_t i = 0;; ++i) {
    const auto bar = RescoreBar(a);
    while (heap_size != 0 && pool.size() - heap_size <= i + kAhead &&
           pool.front().score >= bar) {
      auto heap = pool.first(heap_size--);
      absl::c_pop_heap(heap, lower);
      const auto& next = pool[heap_size];
      auto* reader = l.Rescorer(g, next.segment_idx);
      rows[(pool.size() - 1 - heap_size) % rows.size()] = {
        .reader = reader,
        .data = reader ? reader->PrefetchRow<2>(next.doc) : nullptr,
      };
    }
    const auto popped = pool.size() - heap_size;
    if (i == popped) {
      break;
    }
    if (i + kNear < popped) {
      if (const auto& near = rows[(i + kNear) % rows.size()]; near.data) {
        near.reader->PromoteRow(near.data);
      }
    }
    auto& hit = pool[pool.size() - 1 - i];
    if (hit.score < bar) {
      break;
    }
    if (const auto& row = rows[i % rows.size()]; row.reader) {
      hit.score = row.reader->ComputeDistance(hit.doc, row.data);
    }
    if (hit.score >= a.rescore_bar.load(std::memory_order_relaxed)) {
      pending[pending_size++] = hit;
      if (pending_size == kPushBatch) {
        push();
      }
    }
  }
  if (pending_size != 0) {
    push();
  }
}

void FlushSegment(ScanGlobalState& g, AnnLocalState& l) {
  auto pool = l.collector->Flush();
  if (g.vector_scorer->maxsim) {
    pool = CheckNullVectors(g, l, l.pool_seg, pool);
  }
  if (!pool.empty()) {
    for (auto& hit : pool) {
      hit.segment_idx = l.pool_seg;
    }
    const bool rescore =
      g.ann.rescore &&
      irs::ann::HasIndex(g.reader[l.pool_seg], g.vector_scorer->ann_id);
    if (g.has_lookup_filter) {
      const auto ranked = absl::c_partition(
        pool, [floor = l.segment_floor->Load()](const irs::ScoreDoc& hit) {
          return hit.score >= floor;
        });
      pool = pool.first(static_cast<size_t>(ranked - pool.begin()));
      pool = KeepByBound(g, l, pool);
      if (rescore && !pool.empty()) {
        SortByAddress(pool);
        RescoreUnit(g, l, pool);
        pool = pool.first(PartitionByScore(g, l, pool));
      }
      for (const auto& hit : pool) {
        if (hit.score > g.score_static_floor) {
          l.rescored.push_back(hit);
        }
      }
      l.segment_floor->Reset(g.score_static_floor);
    } else if (rescore) {
      absl::c_copy_if(pool, std::back_inserter(l.pending),
                      [bar = RescoreBar(g.ann)](const irs::ScoreDoc& hit) {
                        return hit.score >= bar;
                      });
    } else {
      PushBest(g, pool);
    }
  }
  l.collector->Clear();
}

void CollectMaxSim(ScanGlobalState& g, AnnLocalState& l) {
  const auto& seg = g.reader[l.unit.seg];
  const auto& opts =
    irs::utils::downCast<irs::ByVectorSimilarity>(*g.filter).options();
  const auto d = g.vector_scorer->dims;
  const uint32_t ends[] = {static_cast<uint32_t>(opts.query.size() / d)};
  l.maxsim.Search(d, seg, {}, opts, opts.nprobe, opts.query, ends);
  CheckNullVectors(g, l, l.unit.seg, {std::from_range, l.maxsim.NullVectors()});
  auto* table = BeginVerify(l.col_verify, seg, g, l);
  const bool conditional = absl::c_any_of(
    g.col_filters, [](const auto& filter) { return filter.is_score; });
  const bool approximate =
    g.vector_scorer->quant != irs::VectorQuantization::None;
  const auto append = [&](bool decided) {
    l.rescore_docs.clear();
    l.rescore_scores.clear();
    for (const auto& bound : l.maxsim.Group(0)) {
      if (decided == (!conditional || (bound.found_by_all && !approximate))) {
        l.rescore_docs.push_back(bound.doc);
        l.rescore_scores.push_back(bound.upper);
      }
    }
    auto n = static_cast<uint32_t>(l.rescore_docs.size());
    if (table && n != 0) {
      table->Rewind();
      n = decided
            ? table->Narrow(l.rescore_docs.data(), l.rescore_scores.data(), n)
            : l.col_verify.NarrowByColumns(l.rescore_docs.data(),
                                           l.rescore_scores.data(), n);
    }
    l.collector->AppendBounds(l.rescore_docs.data(), l.rescore_scores.data(),
                              n);
  };
  append(true);
  if (conditional) {
    append(false);
  }
}

void CollectUnit(ScanGlobalState& g, AnnLocalState& l) {
  const auto& unit = l.unit;
  const auto& vs = *g.vector_scorer;
  const bool maxsim =
    vs.maxsim && !vs.exact && irs::ann::HasIndex(g.reader[unit.seg], vs.ann_id);
  if (l.pool_seg != unit.seg) {
    if (l.pool_seg != std::numeric_limits<uint32_t>::max()) {
      FlushSegment(g, l);
    }
    l.pool_seg = unit.seg;
    if (maxsim) {
      CollectMaxSim(g, l);
      return;
    }
    const auto& seg = g.reader[unit.seg];
    l.score_fetcher.Clear();
    const auto& seg_query = EnsureSegmentQuery(g, &l, unit.seg);
    auto* table = BeginVerify(l.col_verify, seg, g, l);
    SDB_ENSURE(g.scorer_obj,
               "a scan that ranks by score has a scorer to rank with");
    auto plan =
      irs::ann::MakeRoot(seg_query, {.scorer = *g.scorer_obj,
                                     .fetcher = l.score_fetcher,
                                     .table = table,
                                     .columns = BeginColumnVerify(seg, g, l),
                                     .k = l.collector->K()});
    EnsurePlanned(plan != nullptr);
    l.root = std::move(plan);
  }
  if (maxsim) {
    return;
  }
  l.root->Run(*l.collector);
}

void PublishHits(ScanGlobalState& g, AnnLocalState& l) {
  if (l.pool_seg != std::numeric_limits<uint32_t>::max()) {
    FlushSegment(g, l);
  }
  if (!g.has_lookup_filter) {
    RescoreWhileReachable(g, l, KeepByBound(g, l, l.pending));
  } else if (!l.rescored.empty()) {
    absl::MutexLock lock{&g.ann.best_mutex};
    g.ann.rescored.append_range(l.rescored);
  }
}

void Merge(ScanGlobalState& g, AnnLocalState& l) {
  auto& t = g.topk;
  auto& a = g.ann;
  if (!g.has_lookup_filter) {
    std::vector<irs::ScoreDoc> rejected;
    {
      absl::MutexLock lock{&a.best_mutex};
      if (a.best && a.best->Full()) {
        rejected = std::move(a.rejected);
      }
    }
    RescoreWhileReachable(g, l, rejected);
    {
      absl::MutexLock lock{&a.best_mutex};
      const auto best =
        a.best ? a.best->Values() : std::span<const irs::ScoreDoc>{};
      t.answer.assign(best.begin(), best.end());
    }
    PlanFetch(g, l);
    return;
  }
  {
    absl::MutexLock lock{&a.best_mutex};
    t.hits = std::move(a.rescored);
  }
  absl::c_sort(t.hits, BetterScore{});
  t.ranked = t.hits;
  t.answer.assign(
    t.hits.begin(),
    t.hits.begin() + std::min<size_t>(t.hits.size(), t.verify_first));
  PlanFetch(g, l);
}

std::vector<irs::ScoreDoc> RankExactly(ScanGlobalState& g, RankedLocalState& l,
                                       uint64_t per_segment) {
  auto vs = *g.vector_scorer;
  vs.exact = true;
  const auto filter =
    MakeVectorFilter(vs, g.ClaimedWhere(), vs.EffectiveRadius());
  std::vector<irs::ScoreDoc> ranked;
  for (const auto seg : g.segment_order) {
    l.Classify(g, seg);
    if (l.seg_cls.segment_dead) {
      continue;
    }
    const auto& segment = g.reader[seg];
    const auto slots = std::min<uint64_t>(segment.Docs(), per_segment);
    if (slots == 0) {
      continue;
    }
    const auto query = filter->PrepareSegment(segment, {});
    if (g.profile && !irs::QueryBuilder::IsEmpty(*query)) {
      query->SetProfile(g.profile->Query(), 0);
    }
    irs::ann::SharedFloor floor{static_cast<uint32_t>(slots)};
    irs::ann::Collector collector{floor, static_cast<uint32_t>(slots)};
    l.score_fetcher.Clear();
    auto root = irs::ann::MakeRoot(
      *query, {.scorer = *g.scorer_obj,
               .fetcher = l.score_fetcher,
               .table = BeginVerify(l.col_verify, segment, g, l),
               .k = static_cast<uint32_t>(slots)});
    EnsurePlanned(static_cast<bool>(root));
    root->Run(collector);
    auto hits = ScoredHits(collector.Flush());
    if (hits.size() > slots) {
      irs::ordering::Select(hits.data(), hits.size(), slots, BetterScore{});
      hits = hits.first(slots);
    }
    for (auto& hit : hits) {
      if (hit.score > g.score_static_floor) {
        hit.segment_idx = seg;
        ranked.push_back(hit);
      }
    }
  }
  absl::c_sort(ranked, BetterScore{});
  return ranked;
}

void FillShortAnswer(ScanGlobalState& g, RankedLocalState& l) {
  auto& t = g.topk;
  const auto* vs = g.vector_scorer;
  if (t.answer.size() >= t.limit || g.has_lookup_filter ||
      (vs->kind != irs::AnnKind::Ivf && !vs->maxsim) || vs->exact ||
      vs->radius != std::numeric_limits<float>::max()) {
    return;
  }
  t.answer = RankExactly(g, l, t.limit);
  t.answer.resize(std::min<size_t>(t.answer.size(), t.limit));
  PlanFetch(g, l);
}

}  // namespace

void CheckNullVectors(ScanGlobalState& g, FetchLocalState& l, uint32_t seg,
                      std::vector<irs::doc_id_t> rows) {
  if (rows.empty()) {
    return;
  }
  auto& ctx = *g.client_context;
  const auto& segment = g.reader[seg];
  irs::ColFilterStateCache states;
  irs::ColFilterClassification columns;
  irs::ColFilterClassification duals;
  ClassifySegmentColFilters(segment, g, g.col_filters, states, columns);
  ClassifySegmentColFilters(segment, g, g.dual_filters, states, duals);
  if (columns.segment_dead || duals.segment_dead) {
    return;
  }
  columns.active.append_range(duals.active);
  ColFilterVerify verify;
  verify.Begin(segment, columns.active, ctx, states);
  rows.resize(verify.NarrowByColumns(rows.data(), nullptr, rows.size()));
  if (g.has_lookup_filter && !rows.empty()) {
    EnsureIndexSource(ctx, g, l);
    RankedLocalState lookup;
    lookup.BindOffsets(g);
    lookup.index_source = l.index_source;
    lookup.answer_chunk = std::make_unique<duckdb::DataChunk>();
    lookup.answer_chunk->Initialize(ctx, g.projected_types);
    duckdb::DataChunk batch;
    batch.Initialize(ctx, g.projected_types);
    std::vector<irs::ScoreDoc> hits;
    hits.reserve(rows.size());
    for (const auto row : rows) {
      hits.push_back({.doc = row, .segment_idx = seg});
    }
    std::vector<irs::ScoreDoc> kept;
    LookUpHits(ctx, g, lookup, hits, batch, kept);
    if (kept.empty()) {
      return;
    }
  }
  if (!rows.empty()) {
    duckdb::ThrowMaxSimNullDocument();
  }
}

std::span<irs::ScoreDoc> CheckNullVectors(ScanGlobalState& g,
                                          FetchLocalState& l, uint32_t seg,
                                          std::span<irs::ScoreDoc> hits) {
  const auto scored = ScoredHits(hits);
  std::vector<irs::doc_id_t> rows;
  rows.reserve(hits.size() - scored.size());
  for (const auto& hit : hits.subspan(scored.size())) {
    rows.push_back(hit.doc);
  }
  absl::c_sort(rows);
  CheckNullVectors(g, l, seg, std::move(rows));
  return scored;
}

void VerifyMore(duckdb::ClientContext& ctx, ScanGlobalState& g,
                RankedLocalState& l, std::vector<irs::ScoreDoc>& row_hits) {
  const auto& t = g.topk;
  const size_t want = t.limit;
  auto ranked = t.ranked;
  size_t verified = t.answer.size();
  size_t step = std::max<size_t>(verified, want);
  bool widened =
    g.vector_scorer->exact || ranked.size() >= g.view.version->LiveDocs();
  std::vector<irs::ScoreDoc> exact;
  std::vector<irs::ScoreDoc> hits;
  duckdb::DataChunk batch;
  batch.Initialize(ctx, g.projected_types);
  while (row_hits.size() < want) {
    if (verified == ranked.size()) {
      if (widened) {
        return;
      }
      widened = true;
      exact = RankExactly(g, l, std::numeric_limits<uint64_t>::max());
      ranked = exact;
      verified = 0;
      step = std::max<size_t>(step, want);
      row_hits.clear();
      l.answer_chunk->Reset();
      continue;
    }
    step *= 4;
    const auto take = std::min(ranked.size() - verified, step);
    hits.assign(ranked.begin() + verified, ranked.begin() + verified + take);
    verified += take;
    LookUpHits(ctx, g, l, hits, batch, row_hits);
  }
  if (!exact.empty()) {
    return;
  }
  auto rejected = [&] {
    absl::MutexLock lock{&g.ann.best_mutex};
    return std::move(g.ann.rejected);
  }();
  auto bar = std::numeric_limits<irs::score_t>::max();
  for (const auto& hit : row_hits) {
    bar = std::min(bar, hit.score);
  }
  std::erase_if(rejected,
                [bar](const irs::ScoreDoc& hit) { return hit.score < bar; });
  auto& ann = irs::utils::downCast<AnnLocalState>(l);
  SortByAddress(rejected);
  for (std::span rest{rejected}; !rest.empty();) {
    const auto next = absl::c_find_if(
      rest, [seg = rest.front().segment_idx](const irs::ScoreDoc& hit) {
        return hit.segment_idx != seg;
      });
    const auto unit = rest.first(static_cast<size_t>(next - rest.begin()));
    RescoreUnit(g, ann, unit);
    rest = rest.subspan(unit.size());
  }
  rejected.resize(PartitionByScore(g, ann, rejected));
  std::erase_if(rejected, [&](const irs::ScoreDoc& hit) {
    return !(hit.score > g.score_static_floor);
  });
  LookUpHits(ctx, g, l, rejected, batch, row_hits);
}

void InitAnnGlobal(ScanGlobalState& g, duckdb::ClientContext& /*context*/) {
  auto& t = g.topk;
  auto& a = g.ann;
  t.limit = *g.top_k;
  t.offset = g.top_offset;
  const auto* vs = g.vector_scorer;
  SDB_ASSERT(vs);
  const auto k = static_cast<double>(*g.top_k);
  double pool = k;
  if (!vs->exact) {
    a.rescore =
      vs->maxsim || vs->rescore_width > 0.f ||
      (g.has_lookup_filter && vs->quant != irs::VectorQuantization::None);
    if (g.has_lookup_filter) {
      constexpr double kLookupFilterOverfetch = 4.0;
      pool = std::max(pool, vs->kind == irs::AnnKind::Hnsw
                              ? static_cast<double>(vs->ef_search)
                              : k * kLookupFilterOverfetch);
    }
  }
  auto ranked = ClampCandidates(pool, k, g.view.version->LiveDocs());
  if (vs->exact && g.has_lookup_filter) {
    g.workers = 1;
    ranked = static_cast<uint32_t>(
      std::clamp<uint64_t>(g.view.version->LiveDocs(), ranked,
                           std::numeric_limits<uint32_t>::max()));
    t.verify_first = static_cast<uint32_t>(std::min<uint64_t>(
      std::max<uint64_t>(uint64_t{4} * t.limit, STANDARD_VECTOR_SIZE),
      std::numeric_limits<uint32_t>::max()));
  }
  a.floor.emplace(ranked, g.score_static_floor);
}

void InitAnnLocal(ScanGlobalState& g, AnnLocalState& l) {
  SDB_ASSERT(l.worker < g.workers);
  const auto k = g.ann.floor->K();
  if (g.has_lookup_filter) {
    l.segment_floor.emplace(k, g.score_static_floor);
    l.collector.emplace(*l.segment_floor, k);
  } else {
    l.collector.emplace(*g.ann.floor, k);
  }
  l.BindOffsets(g);
}

void RunAnnScan(duckdb::ClientContext& ctx, duckdb::TableFunctionInput& input,
                ScanGlobalState& g, AnnLocalState& l,
                duckdb::DataChunk& output) {
  if (!RunPrepareStage(input, g, l)) {
    return;
  }
  CollectRanked(g, l, [&] { CollectUnit(g, l); }, [&] { PublishHits(g, l); });
  RunAnswerStages(ctx, g, l, output, [&] {
    Merge(g, l);
    FillShortAnswer(g, l);
  });
}

}  // namespace sdb::connector
