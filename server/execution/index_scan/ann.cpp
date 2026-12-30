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
#include <iterator>
#include <span>

#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/ann/batch.hpp"
#include "iresearch/search/ann/family.hpp"
#include "iresearch/search/bitset/lazy.hpp"
#include "iresearch/search/filters/vector_similarity.hpp"
#include "iresearch/search/queries/vector_similarity.hpp"
#include "iresearch/utils/distance/array_kernels.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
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

std::vector<irs::doc_id_t> FindNullVectors(ScanGlobalState& g,
                                           const ScanLocalState& l,
                                           uint32_t seg) {
  std::vector<irs::doc_id_t> rows;
  const auto& segment = g.reader[seg];
  const auto* entries =
    segment.Base().Reader().Entries(g.vector_scorer->field_id);
  irs::QueryBuilder::ptr where;
  if (!entries || entries->InvalidRows().empty() ||
      !irs::PrepareInnerFilter(g.ClaimedWhere(), segment,
                               {.client = g.client_context}, where)) {
    return rows;
  }
  auto claimed = irs::detail::MakeDocSet(where.get(), segment.Docs());
  absl::c_copy_if(entries->InvalidRows(), std::back_inserter(rows),
                  [&](irs::doc_id_t row) { return claimed.Contains(row); });
  std::vector<irs::ColFilterSpec> columns;
  absl::c_copy_if(l.seg_cls.active, std::back_inserter(columns),
                  [](const auto& spec) { return !spec.is_score; });
  irs::ColFilterStateCache states;
  ColFilterVerify verify;
  verify.Begin(segment, columns, *g.client_context, states);
  if (!verify.Empty()) {
    rows.resize(verify.Narrow(rows.data(), nullptr, rows.size()));
  }
  if (!g.has_lookup_filter || rows.empty()) {
    return rows;
  }
  auto& ctx = *g.client_context;
  RankedLocalState lookup;
  lookup.BindOffsets(g);
  lookup.answer_chunk = std::make_unique<duckdb::DataChunk>();
  lookup.answer_chunk->Initialize(ctx, g.projected_types);
  EnsureIndexSource(ctx, g, lookup);
  duckdb::DataChunk batch;
  batch.Initialize(ctx, g.projected_types);
  std::vector<irs::ScoreDoc> hits;
  hits.reserve(rows.size());
  for (const auto row : rows) {
    hits.push_back({.doc = row, .segment_idx = seg});
  }
  std::vector<irs::ScoreDoc> found;
  LookUpHits(ctx, g, lookup, hits, batch, found);
  rows.clear();
  for (const auto& hit : found) {
    rows.push_back(hit.doc);
  }
  absl::c_sort(rows);
  return rows;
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
        PushBest(g, pending);
        pending_size = 0;
      }
    }
  }
  if (pending_size != 0) {
    PushBest(g, std::span{pending}.first(pending_size));
  }
}

void FlushSegment(ScanGlobalState& g, AnnLocalState& l) {
  auto pool = l.collector->Flush();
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
      if (rescore && !pool.empty()) {
        SortByAddress(pool);
        RescoreUnit(g, l, pool);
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
  const auto bounds = l.maxsim.Group(0);
  l.rescore_docs.resize(bounds.size());
  l.rescore_scores.resize(bounds.size());
  for (size_t i = 0; i < bounds.size(); ++i) {
    l.rescore_docs[i] = bounds[i].doc;
    l.rescore_scores[i] = bounds[i].upper;
  }
  auto n = static_cast<uint32_t>(bounds.size());
  if (auto* table = BeginVerify(l.col_verify, seg, g, l); table && n != 0) {
    table->Rewind();
    n = table->Narrow(l.rescore_docs.data(), l.rescore_scores.data(), n);
  }
  l.collector->AppendBounds(l.rescore_docs.data(), l.rescore_scores.data(), n);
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
    if (g.null_vectors) {
      CheckNullVectors(g, l, unit.seg, irs::doc_limits::kMin,
                       irs::doc_limits::kEOF);
    }
    if (maxsim) {
      CollectMaxSim(g, l);
      return;
    }
    const auto& seg = g.reader[unit.seg];
    l.score_fetcher.Clear();
    const auto& seg_query = EnsureSegmentQuery(g, &l, unit.seg);
    auto* table = BeginVerify(l.col_verify, seg, g, l);
    SDB_ENSURE(g.scorer_obj != nullptr,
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
    RescoreWhileReachable(g, l, l.pending);
  } else if (!l.rescored.empty()) {
    absl::MutexLock lock{&g.ann.best_mutex};
    absl::c_copy(l.rescored, std::back_inserter(g.ann.rescored));
  }
}

void Merge(ScanGlobalState& g, AnnLocalState& l) {
  auto& t = g.topk;
  auto& a = g.ann;
  if (!g.has_lookup_filter) {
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
    auto hits = collector.Flush();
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

void CheckNullVectors(ScanGlobalState& g, const ScanLocalState& l, uint32_t seg,
                      irs::doc_id_t min, irs::doc_id_t max) {
  auto& nulls = g.null_vectors[seg];
  nulls.find.Call([&] { nulls.rows = FindNullVectors(g, l, seg); });
  const auto row = absl::c_lower_bound(nulls.rows, min);
  if (row != nulls.rows.end() && *row < max) {
    duckdb::ThrowMaxSimNullDocument();
  }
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
