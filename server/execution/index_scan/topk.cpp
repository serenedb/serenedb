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
#include <numeric>

#include "iresearch/index/segment/view.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/search/top/make.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"
#include "iresearch/utils/sort/select.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/index_scan/plan.hpp"
#include "server/execution/index_scan/source/factory.hpp"
#include "server/execution/index_scan/state.hpp"

namespace sdb::connector {
namespace {

void CollectUnit(ScanGlobalState& g, TopKLocalState& l) {
  const auto& unit = l.unit;
  if (!l.collector) {
    l.collector.emplace(g.topk.global_kth_score, l.hit_slice);
  }
  auto& collector = *l.collector;
  collector.SetSegment(unit.seg);
  const auto range = g.RangeOf(unit);
  if (l.root_seg != unit.seg || range.begin < l.root_end) {
    const auto& seg = g.reader[unit.seg];
    l.score_fetcher.Clear();
    const auto& seg_query = EnsureSegmentQuery(g, &l, unit.seg);
    auto* table = BeginVerify(l.col_verify, seg, g, l);
    SDB_ENSURE(g.scorer_obj,
               "a scan that ranks by score has a scorer to rank with");
    auto plan = irs::top::MakeRoot(
      seg_query, {.scorer = *g.scorer_obj,
                  .fetcher = l.score_fetcher,
                  .table = table,
                  .prune = true,
                  .bounds = g.prune_scorer && g.stats_scorer == g.prune_scorer,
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
  const size_t hits = l.collector ? l.collector->AcceptedCount() : 0;
  SDB_ASSERT(hits <= g.topk.limit);
  g.topk.accepted[l.worker].store(static_cast<uint32_t>(hits),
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
    irs::ordering::Select(all.data(), all.size(), want, BetterScore{});
    all = all.first(want);
  }
  t.answer.assign(all.begin(), all.end());
  PlanFetch(g);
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

}  // namespace

FetchedHits FetchHits(duckdb::ClientContext& ctx, ScanGlobalState& g,
                      FetchLocalState& l, uint32_t seg,
                      std::span<const irs::ScoreDoc> hits) {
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
  auto chunk = std::make_unique<duckdb::DataChunk>();
  chunk->Initialize(ctx, g.projected_types, hits.size());
  std::unique_ptr<duckdb::Vector> pk;
  AppendHits(ctx, g, l, seg, hits, g.cs_projections, *chunk, pk, 0);
  return {.chunk = std::move(chunk), .pk = std::move(pk)};
}

void AppendHits(duckdb::ClientContext& ctx, ScanGlobalState& g,
                FetchLocalState& l, uint32_t seg,
                std::span<const irs::ScoreDoc> hits,
                std::span<const irs::ColumnstoreProjection> projections,
                duckdb::DataChunk& chunk, std::unique_ptr<duckdb::Vector>& pk,
                duckdb::idx_t at) {
  const auto& segment = g.reader[seg];
  const auto& columns = segment.Base().Reader();
  irs::ReadContext read{columns};
  l.docs.resize(hits.size());
  absl::c_transform(hits, l.docs.begin(),
                    [](const irs::ScoreDoc& hit) { return hit.doc; });
  const auto read_column = [&](const irs::ColumnstoreProjection& projection,
                               duckdb::Vector& out) {
    if (const auto* column = segment.Column(projection.column_id)) {
      irs::ReadRows(columns, *column, projection, read, &ctx, l.docs, out, at);
      return;
    }
    for (duckdb::idx_t i = 0; i < hits.size(); ++i) {
      duckdb::FlatVector::SetNull(out, at + i, true);
    }
  };
  if (!projections.empty()) {
    SDB_IF_FAILURE("SearchIncludeFetchFault") {
      THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
    }
  }
  for (const auto& projection : projections) {
    read_column(projection, chunk.data[projection.output_slot]);
  }
  if (g.needs_lookup) {
    SDB_IF_FAILURE("SearchPkFetchFault") {
      THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
    }
    if (!pk) {
      pk = std::make_unique<duckdb::Vector>(
        segment.Column(term_dict::kPKFieldId)->Type(), chunk.GetCapacity());
    }
    read_column({.column_id = term_dict::kPKFieldId}, *pk);
  }
  for (duckdb::idx_t c = 0; c < chunk.ColumnCount(); ++c) {
    if (g.fetched_copy[c] == FetchedCopy::Null &&
        chunk.data[c].GetBufferRef()) {
      chunk.data[c].SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
      duckdb::ConstantVector::SetNull(chunk.data[c], true);
    }
  }
  std::optional<duckdb::Vector> scores;
  if (g.ScanScore()) {
    scores.emplace(duckdb::LogicalType::FLOAT, hits.size());
    absl::c_transform(hits,
                      duckdb::FlatVector::GetDataMutable<irs::score_t>(*scores),
                      [](const irs::ScoreDoc& hit) { return hit.score; });
  }
  WriteComputedColumns(l, g, seg, l.docs, scores ? &*scores : nullptr, chunk,
                       at);
  chunk.SetChildCardinality(at + hits.size());
}

namespace {

void FetchUnits(duckdb::ClientContext& ctx, ScanGlobalState& g,
                FetchLocalState& l) {
  auto& t = g.topk;
  for (auto i = t.next_fetch_unit.fetch_add(1, std::memory_order_relaxed);
       i < t.fetch_units.size();
       i = t.next_fetch_unit.fetch_add(1, std::memory_order_relaxed)) {
    const auto& fu = t.fetch_units[i];
    auto fetched =
      FetchHits(ctx, g, l, fu.seg, {t.answer.data() + fu.first, fu.count});
    t.fetched[i] = std::move(fetched.chunk);
    t.fetched_pk[i] = std::move(fetched.pk);
  }
}

class FetchTask final : public duckdb::BaseExecutorTask {
 public:
  FetchTask(duckdb::TaskExecutor& executor, duckdb::ClientContext& ctx,
            ScanGlobalState& g, std::span<const FieldEntry> offsets)
    : BaseExecutorTask{executor}, _ctx{ctx}, _g{g} {
    _fetch.offsets_entries.reserve(offsets.size());
    for (const auto& entry : offsets) {
      _fetch.offsets_entries.push_back(
        {.output_idx = entry.output_idx, .id = entry.id, .limit = entry.limit});
    }
  }

  void ExecuteTask() final {
    SDB_IF_FAILURE("topk_fetch_task_fails") {
      THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
    }
    FetchUnits(_ctx, _g, _fetch);
  }

 private:
  duckdb::ClientContext& _ctx;
  ScanGlobalState& _g;
  FetchLocalState _fetch;
};

void FetchAnswer(duckdb::ClientContext& ctx, ScanGlobalState& g,
                 RankedLocalState& l) {
  const auto fetchers = std::min<size_t>(g.topk.fetch_units.size(), g.workers);
  if (fetchers < 2) {
    FetchUnits(ctx, g, l);
    return;
  }
  duckdb::TaskExecutor executor{ctx};
  for (size_t i = 1; i < fetchers; ++i) {
    executor.ScheduleTask(
      std::make_unique<FetchTask>(executor, ctx, g, l.offsets_entries));
  }
  FetchUnits(ctx, g, l);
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
                      const_cast<duckdb::TableFilterSet*>(g.pushed_filters)));
  }
}

void MaterializeHits(duckdb::ClientContext& ctx, const ScanGlobalState& g,
                     RankedLocalState& l, const duckdb::DataChunk& fetched,
                     duckdb::Vector& pk, std::span<const irs::ScoreDoc> hits,
                     duckdb::DataChunk& batch,
                     std::vector<irs::ScoreDoc>& row_hits) {
  batch.Reset();
  CopyFetched(g, fetched, batch, hits.size(), 0);
  const auto rows = l.index_source->Materialize(ctx, pk, hits.size(), batch);
  const auto survivors = l.index_source->Survivors();
  irs::containers::ReserveMore(row_hits, rows);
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
  l.answer_chunk = std::make_unique<duckdb::DataChunk>();
  l.answer_chunk->Initialize(ctx, g.projected_types,
                             std::max<size_t>(1, total));
  std::vector<irs::ScoreDoc> row_hits;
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
  absl::c_iota(l.answer_order, 0);
  const auto better = [&](uint32_t a, uint32_t b) {
    return BetterScore{}(row_hits[a], row_hits[b]);
  };
  const auto want = static_cast<size_t>(t.limit);
  if (l.answer_order.size() > want) {
    irs::ordering::Select(l.answer_order.data(), l.answer_order.size(), want,
                          better);
    l.answer_order.resize(want);
  }
  irs::ordering::UnstableSort(std::span{l.answer_order}, better);
  if (t.offset != 0) {
    l.answer_order.erase(l.answer_order.begin(),
                         l.answer_order.begin() +
                           std::min<size_t>(t.offset, l.answer_order.size()));
  }
  l.emit_sel_data = std::make_shared<duckdb::SelectionData>(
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
  irs::ordering::RadixSortInPlace(
    hits, irs::ordering::OneWord{[](const irs::ScoreDoc& hit) {
      return uint64_t{hit.segment_idx} << 32 | static_cast<uint32_t>(hit.doc);
    }});
}

std::vector<ScanGlobalState::TopKState::FetchUnit> FetchUnitsOf(
  const ScanGlobalState& g, std::span<const irs::ScoreDoc> hits) {
  std::vector<ScanGlobalState::TopKState::FetchUnit> units;
  for (uint32_t i = 0; i < hits.size();) {
    const auto seg = hits[i].segment_idx;
    const SegmentRowGroups groups{g.reader[seg], g.rg_size};
    const auto end = groups.End(groups.Of(static_cast<uint32_t>(hits[i].doc)));
    uint32_t j = i + 1;
    while (j < hits.size() && j - i < STANDARD_VECTOR_SIZE &&
           hits[j].segment_idx == seg &&
           static_cast<uint32_t>(hits[j].doc) < end) {
      ++j;
    }
    units.push_back({.seg = seg, .first = i, .count = j - i});
    i = j;
  }
  return units;
}

void PrefetchColumns(const ScanGlobalState& g,
                     std::span<const irs::ScoreDoc> hits) {
  std::vector<duckdb::FileRange> extents;
  while (!hits.empty()) {
    const auto seg = hits.front().segment_idx;
    const auto near = hits.first(
      absl::c_find_if(hits,
                      [&](const auto& hit) { return hit.segment_idx != seg; }) -
      hits.begin());
    const auto& columns = g.reader[seg].Base().Reader();
    extents.clear();
    const auto collect = [&](const irs::ColumnReader& column) {
      uint64_t end = 0;
      for (const auto& hit : near) {
        const uint64_t row = static_cast<uint32_t>(hit.doc);
        if (row >= end) {
          end = column.CollectBlocks(row, row, extents);
        }
      }
    };
    if (g.needs_lookup) {
      collect(*columns.Column(term_dict::kPKFieldId));
    }
    for (const auto& projection : g.cs_projections) {
      if (const auto* column = columns.Column(projection.column_id)) {
        const auto* leaf =
          projection.IsExtract()
            ? irs::DirectExtractLeaf(*column, projection.extract_path,
                                     projection.extract_scan_type)
            : nullptr;
        collect(leaf ? *leaf : *column);
      }
    }
    if (const auto* file = columns.File(); file && !extents.empty()) {
      file->Prefetch(extents);
    }
    hits = hits.subspan(near.size());
  }
}

void PlanFetch(ScanGlobalState& g) {
  auto& t = g.topk;
  SortByAddress(t.answer);
  t.fetch_units = FetchUnitsOf(g, t.answer);
  t.fetched.resize(t.fetch_units.size());
  t.fetched_pk.resize(t.fetch_units.size());
  PrefetchColumns(g, t.answer);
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
      g.units.Done() && t.published.load(std::memory_order_acquire) ==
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
  t.pool = ClampCandidates(k, k, g.view.version->LiveDocs());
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
