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
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/parallel/task_executor.hpp>
#include <iresearch/index/index_reader.hpp>
#include <iresearch/search/top/make.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/tracked.hpp>
#include <numeric>

#include "connector/index_source_factory.h"
#include "connector/scan/scan_plan.h"
#include "connector/scan/scan_state.h"

namespace sdb::connector {
namespace {

void CollectUnit(ScanGlobalState& g, TopKLocalState& l) {
  const auto& unit = l.unit;
  if (!l.collector) {
    l.collector.emplace(g.topk.global_kth_score, l.hit_slice,
                        l.plan_memory.Allocator());
  }
  auto& collector = *l.collector;
  collector.SetSegment(unit.seg);
  const auto range = g.RangeOf(unit);
  if (l.root_seg != unit.seg || range.begin < l.root_end) {
    const auto& seg = (*g.reader)[unit.seg];
    l.root.reset();
    l.score_fetcher.Clear();
    l.plan_memory.Rewind();
    const auto& seg_query = EnsureSegmentQuery(g, &l, unit.seg);
    auto* table = BeginVerify(l.col_verify, seg, g, l);
    SDB_ENSURE(g.scorer_obj != nullptr,
               "a scan that ranks by score has a scorer to rank with");
    auto plan = irs::top::MakeRoot(
      seg_query,
      {.memory = l.plan_memory,
       .scorer = *g.scorer_obj,
       .fetcher = l.score_fetcher,
       .table = table,
       .prune = true,
       .bounds = g.prune_scorer != nullptr && g.stats_scorer == g.prune_scorer,
       .k = static_cast<uint32_t>(l.hit_slice.size()),
       .span = g.UnitSpan(unit)});
    EnsurePlanned(plan != nullptr);
    l.root = std::move(plan);
    l.root_seg = unit.seg;
  }
  l.root->Run(range.begin, range.end, collector);
  l.root_end = range.end;
  if (g.remote) {
    l.root.reset();
    l.root_seg = std::numeric_limits<uint32_t>::max();
  }
}

void PublishHits(ScanGlobalState& g, TopKLocalState& l) {
  auto& t = g.topk;
  auto hits = l.collector ? l.hit_slice.first(l.collector->AcceptedCount())
                          : l.hit_slice.first(0);
  if (hits.size() > t.limit) {
    std::nth_element(hits.begin(), hits.begin() + t.limit, hits.end(),
                     BetterScore{});
    hits = hits.first(t.limit);
  }
  t.accepted[l.worker].store(static_cast<uint32_t>(hits.size()),
                             std::memory_order_release);
}

void Merge(ScanGlobalState& g, TopKLocalState& l) {
  auto& t = g.topk;
  size_t total = 0;
  for (uint32_t w = 0; w < g.workers; ++w) {
    const auto n = t.accepted[w].load(std::memory_order_acquire);
    auto* const slice = t.hits.data() + size_t{w} * t.pool;
    SDB_ASSERT(total <= size_t{w} * t.pool);
    std::copy_n(slice, n, t.hits.data() + total);
    total += n;
  }
  std::span<irs::ScoreDoc> all{t.hits.data(), total};
  const auto want = static_cast<size_t>(t.limit);
  if (all.size() > want) {
    std::nth_element(all.begin(), all.begin() + want, all.end(), BetterScore{});
    all = all.first(want);
  }
  t.answer.assign(all.begin(), all.end());
  PlanFetch(g, l);
}

void CopyFetched(const ScanGlobalState& g, const duckdb::DataChunk& from,
                 duckdb::DataChunk& into, duckdb::idx_t count,
                 duckdb::idx_t offset) {
  SDB_ASSERT(g.fetched_copy.size() == from.ColumnCount());
  for (duckdb::idx_t c = 0; c < from.ColumnCount(); ++c) {
    switch (g.fetched_copy[c]) {
      case FetchedCopy::Skip:
        break;
      case FetchedCopy::Null:
        into.data[c].SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
        duckdb::ConstantVector::SetNull(into.data[c], true);
        break;
      case FetchedCopy::Copy:
        duckdb::VectorOperations::Copy(from.data[c], into.data[c], count, 0,
                                       offset);
        break;
    }
  }
  into.SetChildCardinality(offset + count);
}

void AppendBatch(duckdb::ClientContext& ctx, ScanGlobalState& g,
                 FetchLocalState& l, duckdb::DataChunk& tmp,
                 duckdb::DataChunk& into, std::unique_ptr<duckdb::Vector>& pk,
                 duckdb::idx_t capacity, duckdb::idx_t& appended) {
  const auto count = EmitReadyBatch(ctx, g, l, tmp);
  if (count == 0) {
    tmp.Reset();
    return;
  }
  SDB_ASSERT(appended + count <= capacity);
  CopyFetched(g, tmp, into, count, appended);
  if (g.needs_lookup) {
    SDB_ASSERT(l.pk_column != nullptr);
    if (!pk) {
      pk = std::make_unique<duckdb::Vector>(l.pk_column->GetType(), capacity);
    }
    duckdb::VectorOperations::Copy(*l.pk_column, *pk, count, 0, appended);
  }
  appended += count;
  tmp.Reset();
}

}  // namespace

FetchedHits FetchHits(duckdb::ClientContext& ctx, ScanGlobalState& g,
                      FetchLocalState& l, duckdb::DataChunk& tmp, uint32_t seg,
                      std::span<const irs::ScoreDoc> hits, bool rebind) {
  const auto& t = g.topk;
  SDB_IF_FAILURE("TopKFetchBudget") {
    static std::atomic_uint64_t gFetchedRows{0};
    const auto fetched =
      gFetchedRows.fetch_add(hits.size(), std::memory_order_relaxed) +
      hits.size();
    if (fetched > t.limit) {
      THROW_SQL_ERROR(ERR_MSG("top-k read columns for ", fetched,
                              " rows against a limit of ", t.limit));
    }
  }
  auto chunk = duckdb::make_uniq<duckdb::DataChunk>();
  chunk->Initialize(ctx, g.projected_types, hits.size());
  if (tmp.ColumnCount() == 0) {
    tmp.Initialize(ctx, g.projected_types);
  }
  std::unique_ptr<duckdb::Vector> pk;
  duckdb::idx_t appended = 0;
  AppendHits(ctx, g, l, tmp, seg, hits, rebind, *chunk, pk, appended);
  SDB_ASSERT(appended == hits.size());
  return {.chunk = std::move(chunk), .pk = std::move(pk)};
}

void AppendHits(duckdb::ClientContext& ctx, ScanGlobalState& g,
                FetchLocalState& l, duckdb::DataChunk& tmp, uint32_t seg,
                std::span<const irs::ScoreDoc> hits, bool rebind,
                duckdb::DataChunk& chunk, std::unique_ptr<duckdb::Vector>& pk,
                duckdb::idx_t& appended) {
  l.EnsureHitBatcher(g);
  auto& batcher = *l.hit_batcher;
  if (rebind || !batcher.Bound(seg)) {
    batcher.BeginSegment(seg, (*g.reader)[seg].GetColReader(),
                         g.client_context);
  }
  const bool scored = g.ScanScore();
  size_t at = 0;
  bool done = false;
  while (!done) {
    while (!batcher.Ready()) {
      if (at == hits.size()) {
        if (batcher.Empty()) {
          done = true;
          break;
        }
        batcher.Finalize();
        if (!batcher.Ready()) {
          done = true;
        }
        break;
      }
      const auto row = hits[at].doc - irs::doc_limits::min();
      const auto span = batcher.OpenWindow(row);
      if (span == 0) {
        break;
      }
      auto* out_docs = batcher.WindowHead();
      auto* out_scores = scored ? batcher.ScoreHead() : nullptr;
      duckdb::idx_t n = 0;
      while (at != hits.size() &&
             (hits[at].doc - irs::doc_limits::min()) < row + span) {
        out_docs[n] = hits[at].doc;
        if (out_scores != nullptr) {
          out_scores[n] = hits[at].score;
        }
        ++n;
        ++at;
      }
      batcher.CommitWindow(n);
    }
    if (batcher.Ready()) {
      AppendBatch(ctx, g, l, tmp, chunk, pk, chunk.GetCapacity(), appended);
    }
  }
}

namespace {

void FetchUnits(duckdb::ClientContext& ctx, ScanGlobalState& g,
                FetchLocalState& l, duckdb::DataChunk& tmp) {
  auto& t = g.topk;
  for (auto i = t.next_fetch_unit.fetch_add(1, std::memory_order_relaxed);
       i < t.fetch_units.size();
       i = t.next_fetch_unit.fetch_add(1, std::memory_order_relaxed)) {
    const auto& fu = t.fetch_units[i];
    auto fetched = FetchHits(ctx, g, l, tmp, fu.seg,
                             {t.answer.data() + fu.first, fu.count}, false);
    t.fetched[i] = std::move(fetched.chunk);
    t.fetched_pk[i] = std::move(fetched.pk);
  }
}

class FetchTask final : public duckdb::BaseExecutorTask {
 public:
  FetchTask(duckdb::TaskExecutor& executor, duckdb::ClientContext& ctx,
            ScanGlobalState& g, std::span<const FieldEntry> offsets)
    : BaseExecutorTask{executor},
      _ctx{ctx},
      _g{g},
      _budget{g.Account()},
      _fetch{irs::TrackedAllocator<>{_budget}} {
    _fetch.offsets_entries.reserve(offsets.size());
    for (const auto& entry : offsets) {
      _fetch.offsets_entries.push_back({
        .output_idx = entry.output_idx,
        .id = entry.id,
        .limit = entry.limit,
        .state = {.memory = std::make_unique<irs::PlanMemory>(
                    irs::TrackedAllocator<>{_budget})},
      });
    }
  }

  void ExecuteTask() final {
    SDB_IF_FAILURE("topk_fetch_task_fails") {
      THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
    }
    FetchUnits(_ctx, _g, _fetch, _tmp);
  }

 private:
  duckdb::ClientContext& _ctx;
  ScanGlobalState& _g;
  irs::LocalBudget _budget;
  FetchLocalState _fetch;
  duckdb::DataChunk _tmp;
};

void FetchAnswer(duckdb::ClientContext& ctx, ScanGlobalState& g,
                 RankedLocalState& l) {
  const auto fetchers = std::min<size_t>(g.topk.fetch_units.size(), g.workers);
  if (fetchers < 2) {
    FetchUnits(ctx, g, l, l.fetch_tmp);
    return;
  }
  duckdb::TaskExecutor executor{ctx};
  for (size_t i = 1; i < fetchers; ++i) {
    executor.ScheduleTask(
      duckdb::make_uniq<FetchTask>(executor, ctx, g, l.offsets_entries));
  }
  FetchUnits(ctx, g, l, l.fetch_tmp);
  executor.WorkOnTasks();
}

}  // namespace

void EnsureIndexSource(duckdb::ClientContext& ctx, const ScanGlobalState& g,
                       FetchLocalState& l) {
  if (!l.index_source) {
    l.index_source = ProfileLookup(
      g.profile.get(),
      MakeIndexSource(ctx, g.Bind(), g.view.manifest,
                      g.lookup_projected_columns, g.projected_types,
                      g.Bind().columns.ids,
                      const_cast<duckdb::TableFilterSet*>(g.pushed_filters)));
  }
}

void MaterializeHits(duckdb::ClientContext& ctx, const ScanGlobalState& g,
                     RankedLocalState& l, const duckdb::DataChunk& fetched,
                     duckdb::Vector& pk, std::span<const irs::ScoreDoc> hits,
                     duckdb::DataChunk& batch,
                     irs::TrackedVector<irs::ScoreDoc>& row_hits) {
  batch.Reset();
  CopyFetched(g, fetched, batch, hits.size(), 0);
  const auto rows = l.index_source->Materialize(ctx, pk, hits.size(), batch);
  const auto survivors = l.index_source->Survivors();
  for (duckdb::idx_t i = 0; i < rows; ++i) {
    row_hits.push_back(hits[survivors[i]]);
  }
  batch.SetChildCardinality(rows);
  l.answer_chunk->Append(batch, duckdb::VectorAppendMode::ALLOW_RESIZE);
}

namespace {

void BuildAnswer(duckdb::ClientContext& ctx, ScanGlobalState& g,
                 RankedLocalState& l) {
  auto& t = g.topk;
  const auto total = t.answer.size();
  l.answer_chunk = duckdb::make_uniq<duckdb::DataChunk>();
  l.answer_chunk->Initialize(ctx, g.projected_types,
                             std::max<size_t>(1, total));
  irs::TrackedVector<irs::ScoreDoc> row_hits{l.plan_memory.Allocator()};
  if (!g.needs_lookup) {
    for (uint32_t u = 0; u < t.fetch_units.size(); ++u) {
      l.answer_chunk->Append(*t.fetched[u],
                             duckdb::VectorAppendMode::ALLOW_RESIZE);
    }
    row_hits = t.answer;
  } else {
    EnsureIndexSource(ctx, g, l);
    row_hits.reserve(total);
    duckdb::DataChunk batch;
    batch.Initialize(ctx, g.projected_types);
    for (uint32_t u = 0; u < t.fetch_units.size(); ++u) {
      const auto& fu = t.fetch_units[u];
      MaterializeHits(ctx, g, l, *t.fetched[u], *t.fetched_pk[u],
                      {t.answer.data() + fu.first, fu.count}, batch, row_hits);
    }
    if (g.has_lookup_filter && g.vector_scorer) {
      VerifyMore(ctx, g, l, row_hits);
    }
  }
  l.answer_order.resize(row_hits.size());
  std::iota(l.answer_order.begin(), l.answer_order.end(), 0);
  const auto better = [&](uint32_t a, uint32_t b) {
    return BetterScore{}(row_hits[a], row_hits[b]);
  };
  const auto want = static_cast<size_t>(t.limit);
  if (l.answer_order.size() > want) {
    std::nth_element(l.answer_order.begin(), l.answer_order.begin() + want,
                     l.answer_order.end(), better);
    l.answer_order.resize(want);
  }
  absl::c_sort(l.answer_order, better);
  if (t.offset != 0) {
    l.answer_order.erase(l.answer_order.begin(),
                         l.answer_order.begin() +
                           std::min<size_t>(t.offset, l.answer_order.size()));
  }
  l.emit_sel_data = duckdb::make_buffer<duckdb::SelectionData>(
    std::max<duckdb::idx_t>(1, l.answer_order.size()));
  l.emit_sel.Initialize(l.emit_sel_data);
}

void EmitNext(RankedLocalState& l, duckdb::DataChunk& output) {
  const auto remaining = l.answer_order.size() - l.emitted;
  const auto n = std::min<duckdb::idx_t>(remaining, STANDARD_VECTOR_SIZE);
  if (n == 0) {
    output.SetChildCardinality(0);
    return;
  }
  for (duckdb::idx_t i = 0; i < n; ++i) {
    l.emit_sel.set_index(i, l.answer_order[l.emitted + i]);
  }
  output.Slice(*l.answer_chunk, l.emit_sel, n);
  l.emitted += n;
}

}  // namespace

void SortByAddress(std::span<irs::ScoreDoc> hits) {
  absl::c_sort(hits, [](const irs::ScoreDoc& l, const irs::ScoreDoc& r) {
    return std::pair{l.segment_idx, l.doc} < std::pair{r.segment_idx, r.doc};
  });
}

std::vector<ScanGlobalState::TopKState::FetchUnit> FetchUnitsOf(
  const ScanGlobalState& g, std::span<const irs::ScoreDoc> hits) {
  std::vector<ScanGlobalState::TopKState::FetchUnit> units;
  for (uint32_t i = 0; i < hits.size();) {
    const auto seg = hits[i].segment_idx;
    const SegmentRowGroups groups{(*g.reader)[seg], g.rg_size};
    const auto end =
      groups.End(groups.Of(hits[i].doc - irs::doc_limits::min()));
    uint32_t j = i + 1;
    while (j < hits.size() && j - i < STANDARD_VECTOR_SIZE &&
           hits[j].segment_idx == seg &&
           hits[j].doc - irs::doc_limits::min() < end) {
      ++j;
    }
    units.push_back({.seg = seg, .first = i, .count = j - i});
    i = j;
  }
  return units;
}

void PrefetchColumns(
  const ScanGlobalState& g, FetchLocalState& l,
  std::span<const irs::ScoreDoc> hits,
  std::span<const ScanGlobalState::TopKState::FetchUnit> units) {
  if (!g.remote) {
    return;
  }
  l.EnsureHitBatcher(g);
  const auto& batcher = *l.hit_batcher;
  std::vector<duckdb::FileRange> extents;
  for (size_t u = 0; u < units.size();) {
    const auto seg = units[u].seg;
    const auto* col_reader = (*g.reader)[seg].GetColReader();
    extents.clear();
    for (; u < units.size() && units[u].seg == seg; ++u) {
      const auto& unit = units[u];
      if (col_reader) {
        batcher.CollectBlocks(
          *col_reader, hits[unit.first].doc - irs::doc_limits::min(),
          hits[unit.first + unit.count - 1].doc - irs::doc_limits::min(),
          extents);
      }
    }
    if (!extents.empty()) {
      col_reader->File()->Prefetch(extents);
    }
  }
}

void PlanFetch(ScanGlobalState& g, FetchLocalState& l) {
  auto& t = g.topk;
  SortByAddress(t.answer);
  t.fetch_units = FetchUnitsOf(g, t.answer);
  t.fetched.resize(t.fetch_units.size());
  t.fetched_pk.resize(t.fetch_units.size());
  PrefetchColumns(g, l, t.answer, t.fetch_units);
}

void CollectRanked(ScanGlobalState& g, RankedLocalState& l,
                   absl::FunctionRef<void()> collect,
                   absl::FunctionRef<void()> publish) {
  if (l.published) {
    return;
  }
  while (NextLiveUnit(g, l)) {
    if (!l.claimed) {
      l.claimed = true;
      g.topk.claimers.fetch_add(1, std::memory_order_acq_rel);
    }
    collect();
    FinishUnit(g, l);
  }
  publish();
  l.published = true;
  if (l.claimed) {
    g.topk.published.fetch_add(1, std::memory_order_acq_rel);
  }
}

void RunAnswerStages(duckdb::ClientContext& ctx, ScanGlobalState& g,
                     RankedLocalState& l, duckdb::DataChunk& output,
                     absl::FunctionRef<void()> merge) {
  auto& t = g.topk;
  if (!l.emitter) {
    const bool collected =
      g.done_segments.load(std::memory_order_acquire) == g.live_segments &&
      t.published.load(std::memory_order_acquire) ==
        t.claimers.load(std::memory_order_acquire);
    if (!collected || t.merge_taken.exchange(true, std::memory_order_acq_rel)) {
      output.SetChildCardinality(0);
      return;
    }
    merge();
    FetchAnswer(ctx, g, l);
    BuildAnswer(ctx, g, l);
    l.emitter = true;
  }
  EmitNext(l, output);
}

void InitTopKGlobal(ScanGlobalState& g, duckdb::ClientContext& /*context*/) {
  auto& t = g.topk;
  t.limit = *g.top_k;
  t.offset = g.top_offset;
  const auto k = static_cast<double>(*g.top_k);
  t.pool = ClampCandidates(k, k, g.reader->live_docs_count());
  t.hits.resize(size_t{g.workers} * t.pool);
  t.accepted = std::make_unique<std::atomic_uint32_t[]>(g.workers);
  for (uint32_t w = 0; w < g.workers; ++w) {
    t.accepted[w].store(0, std::memory_order_relaxed);
  }
}

void InitTopKLocal(ScanGlobalState& g, TopKLocalState& l) {
  SDB_ASSERT(l.worker < g.workers);
  l.hit_slice = std::span<irs::ScoreDoc>{g.topk.hits}.subspan(
    size_t{l.worker} * g.topk.pool, g.topk.pool);
  l.BindOffsets(g);
}

void RunTopKScan(duckdb::ClientContext& ctx, duckdb::TableFunctionInput& input,
                 ScanGlobalState& g, TopKLocalState& l,
                 duckdb::DataChunk& output) {
  if (!RunPrepareStage(input, g, l)) {
    return;
  }
  CollectRanked(g, l, [&] { CollectUnit(g, l); }, [&] { PublishHits(g, l); });
  RunAnswerStages(ctx, g, l, output, [&] { Merge(g, l); });
}

}  // namespace sdb::connector
