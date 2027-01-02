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

#include "server/execution/index_scan/ann_join.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <functional>
#include <limits>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/formats/ivf/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/search/ann/batch.hpp"
#include "iresearch/search/ann/family.hpp"
#include "iresearch/search/filters/vector_exact.hpp"
#include "iresearch/search/filters/vector_similarity.hpp"
#include "iresearch/search/scorers/vector_similarity.hpp"
#include "iresearch/utils/containers/empty_for.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sort/top_k.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/index_scan/function.hpp"
#include "server/execution/index_scan/plan.hpp"
#include "server/execution/index_scan/state.hpp"
#include "server/execution/index_scan/vector_query.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"

namespace sdb::connector {
namespace {

struct AnnJoinGlobalState final : duckdb::GlobalTableFunctionState {
  ScanGlobalState scan;
  const irs::ByVectorSimilarityOptions* options = nullptr;
  uint32_t k = 0;
  uint32_t batch_rows = 0;
  bool rescore = false;
  bool left_join = false;
  irs::TrackedVector<uint32_t> indexed_segments;
  irs::TrackedVector<uint32_t> exact_segments;
  std::vector<std::unique_ptr<duckdb::Expression>> outputs;

  duckdb::idx_t MaxThreads() const final { return scan.workers; }
};

constexpr uint32_t kNullRow = std::numeric_limits<uint32_t>::max();

struct Emit {
  uint32_t row;
  uint32_t fetched;
  irs::score_t score;
};

struct Candidate {
  uint32_t segment;
  irs::doc_id_t doc;
  size_t slot;
  uint32_t query;
};

constexpr uint32_t kRescoreRound = 8;

struct AnnJoinLocalState final : VectorScanLocalState {
  duckdb::idx_t next_row = 0;
  irs::TrackedVector<float> vectors;
  irs::TrackedVector<uint32_t> ends;
  irs::TrackedVector<uint32_t> rows;
  irs::ann::BatchCollectors top;
  irs::TrackedVector<irs::TrackedVector<irs::ScoreDoc>> pools;
  irs::TrackedVector<Candidate> candidates;
  irs::TrackedVector<irs::doc_id_t> hinted;
  irs::TrackedVector<size_t> cursors;
  irs::TrackedVector<irs::ordering::TopValues<irs::score_t>> best;
  irs::TrackedVector<irs::ScoreDoc> unique;
  irs::TrackedVector<irs::ScoreDoc> row_hits;
  irs::TrackedFlatHashMap<uint64_t, uint32_t> answer_row;
  irs::TrackedVector<Emit> answer;
  irs::TrackedVector<bool> answered;
  duckdb::DataChunk batch;
  duckdb::DataChunk rows_chunk;
  duckdb::Vector scores{duckdb::LogicalType::FLOAT};
  duckdb::ExpressionExecutor executor;

  explicit AnnJoinLocalState(duckdb::ClientContext& context)
    : vectors{duckdb::Allocator::Get(context)},
      ends{vectors.get_allocator()},
      rows{vectors.get_allocator()},
      candidates{vectors.get_allocator()},
      answered{vectors.get_allocator()},
      executor{context} {}
};

std::unique_ptr<duckdb::GlobalTableFunctionState> AnnJoinInitGlobal(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  const auto& join = irs::utils::downCast<AnnJoinBindData>(*input.bind_data);
  const auto& bind = *join.scan;
  auto state = std::make_unique<AnnJoinGlobalState>();
  irs::TrackedVector<duckdb::idx_t> kept(join.columns.size(),
                                         duckdb::DConstants::INVALID_INDEX);
  kept.back() = 0;
  std::vector<duckdb::ColumnIndex> columns{join.columns.back()};
  const auto count = input.projection_ids.empty() ? input.column_ids.size()
                                                  : input.projection_ids.size();
  state->outputs.reserve(count);
  for (duckdb::idx_t c = 0; c < count; ++c) {
    const auto id =
      input
        .column_ids[input.projection_ids.empty() ? c : input.projection_ids[c]];
    if (id >= join.outputs.size()) {
      state->outputs.emplace_back();
      continue;
    }
    auto output = join.outputs[id]->Copy();
    duckdb::ExpressionIterator::VisitExpressionMutable<
      duckdb::BoundReferenceExpression>(output, [&](auto& ref, auto&) {
      auto& index = ref.IndexMutable();
      if (kept[index] == duckdb::DConstants::INVALID_INDEX) {
        kept[index] = columns.size();
        columns.push_back(join.columns[index]);
      }
      index = kept[index];
    });
    state->outputs.push_back(std::move(output));
  }
  auto& g = state->scan;
  duckdb::TableFunctionInitInput scan_input{
    &bind, std::move(columns), {}, nullptr};
  InitScanState(g, &context, bind, scan_input);
  g.scan = &bind;
  AcquireScanSnapshot(g, context, bind);
  g.workers = duckdb::TaskScheduler::QueryThreads(context);
  g.rg_size = bind.relation.RowGroupSize();
  ClassifyColumnstoreProjections(g, bind);
  EnsureLookupable(g, bind);
  BuildFetchedCopy(g);

  SDB_ASSERT(bind.score.vector && bind.score.top_k);
  const auto live = g.view.version->LiveDocs();
  g.top_k = std::min<uint64_t>(*bind.score.top_k, std::max<uint64_t>(live, 1));
  auto& vs = PrepareVectorScorer(g, context, *bind.score.vector);
  vs.exact |= join.exact_nearest;
  state->k = vs.top_k;
  state->rescore = !vs.exact && (vs.maxsim || vs.rescore_width > 0.f);
  if (!vs.exact) {
    g.owned_filter =
      MakeVectorFilter(vs, g.ClaimedWhere(), vs.EffectiveRadius());
    state->options =
      &irs::utils::downCast<irs::ByVectorSimilarity>(*g.owned_filter).options();
  }
  for (uint32_t seg = 0; seg < g.reader.size(); ++seg) {
    const auto& segment = g.reader[seg];
    if (segment.LiveDocs() == 0) {
      continue;
    }
    if (!vs.exact && irs::ann::HasIndex(segment, vs.ann_id)) {
      state->indexed_segments.push_back(seg);
    } else {
      state->exact_segments.push_back(seg);
    }
  }
  state->batch_rows = irs::ann::BatchRows(vs.dims);
  state->left_join = join.left_join;
  return state;
}

std::unique_ptr<duckdb::LocalTableFunctionState> AnnJoinInitLocal(
  duckdb::ExecutionContext& context, duckdb::TableFunctionInitInput&,
  duckdb::GlobalTableFunctionState* global_state) {
  const auto& g = irs::utils::downCast<AnnJoinGlobalState>(*global_state);
  auto state = std::make_unique<AnnJoinLocalState>(context.client);
  if (g.scan.needs_lookup) {
    state->batch.Initialize(context.client, g.scan.projected_types);
  }
  state->rows_chunk.InitializeEmpty(g.scan.projected_types);
  for (const auto& output : g.outputs) {
    if (output) {
      state->executor.AddExpression(*output);
    }
  }
  return state;
}

void PrepareQueries(const AnnJoinGlobalState& g, AnnJoinLocalState& l,
                    const duckdb::DataChunk& input) {
  const auto& vs = *g.scan.vector_scorer;
  const VectorQueryInput queries{input.data[0]};
  l.vectors.clear();
  l.ends.clear();
  l.rows.clear();
  uint32_t count = 0;
  for (; l.next_row < input.size(); ++l.next_row) {
    const auto row = queries.Row(l.next_row);
    if (!row || row->length == 0) {
      continue;
    }
    if (count != 0 && count + row->length > g.batch_rows) {
      break;
    }
    queries.Append(*row, l.vectors);
    count += row->length;
    if (vs.maxsim) {
      l.ends.push_back(count);
    }
    l.rows.push_back(static_cast<uint32_t>(l.next_row));
  }
}

void Drain(AnnJoinLocalState& l, uint32_t query, uint32_t segment) {
  auto& collector = l.top.collectors[query];
  for (auto hit : collector.Flush()) {
    hit.segment_idx = segment;
    l.pools[query].push_back(hit);
  }
  collector.Clear();
}

void SearchMaxSim(const AnnJoinGlobalState& g, AnnJoinLocalState& l,
                  const irs::SegmentView& segment, uint32_t seg) {
  l.maxsim.Search(g.scan.vector_scorer->dims, segment, {}, *g.options,
                  g.options->nprobe, l.vectors, l.ends);
  for (uint32_t q = 0; q < l.ends.size(); ++q) {
    for (const auto& bound : l.maxsim.Group(q)) {
      l.pools[q].push_back(
        {.score = bound.upper, .doc = bound.doc, .segment_idx = seg});
    }
  }
}

std::span<const float> QueryOf(const AnnJoinGlobalState& g,
                               const AnnJoinLocalState& l, uint32_t query) {
  const size_t d = g.scan.vector_scorer->dims;
  if (l.ends.empty()) {
    return {l.vectors.data() + query * d, d};
  }
  const size_t first = query == 0 ? 0 : l.ends[query - 1];
  return {l.vectors.data() + first * d, (l.ends[query] - first) * d};
}

void SearchExactly(const AnnJoinGlobalState& g, AnnJoinLocalState& l,
                   uint32_t seg, uint32_t query) {
  const auto& vs = *g.scan.vector_scorer;
  const auto prepared = irs::PrepareExactVectors(
    g.scan.reader[seg], {}, vs.field_id, QueryOf(g, l, query), vs.ann_id,
    vs.metric, g.scan.ClaimedWhere(), nullptr, false, vs.EffectiveRadius(),
    false, irs::kNoBoost, vs.maxsim);
  const irs::VectorSimilarityScorer scorer;
  auto& collector = l.top.collectors[query];
  l.score_fetcher.Clear();
  auto root = irs::ann::MakeRoot(
    *prepared,
    {.scorer = scorer, .fetcher = l.score_fetcher, .k = collector.K()});
  EnsurePlanned(static_cast<bool>(root));
  root->Run(collector);
  Drain(l, query, seg);
}

void SearchIndexed(const AnnJoinGlobalState& g, AnnJoinLocalState& l,
                   std::span<irs::ann::Collector> collectors) {
  const auto& vs = *g.scan.vector_scorer;
  const irs::ann::QueryBatch batch{.vectors = l.vectors, .d = vs.dims};
  for (const auto seg : g.indexed_segments) {
    const auto& segment = g.scan.reader[seg];
    if (vs.maxsim) {
      SearchMaxSim(g, l, segment, seg);
    } else {
      irs::ann::SearchBatch(segment, {}, *g.options, batch, g.options->nprobe,
                            collectors);
      for (uint32_t q = 0; q < collectors.size(); ++q) {
        Drain(l, q, seg);
      }
    }
  }
}

irs::score_t RescoreBar(const AnnJoinLocalState& l, uint32_t q) {
  const auto& best = l.best[q];
  const auto exact =
    best.Full() ? best.Worst() : std::numeric_limits<irs::score_t>::lowest();
  return std::max(exact, l.top.collectors[q].Floor());
}

bool ByAddress(const Candidate& a, const Candidate& b) noexcept {
  return std::tie(a.segment, a.doc) < std::tie(b.segment, b.doc);
}

void HintRows(const AnnJoinGlobalState& g, AnnJoinLocalState& l) {
  const auto& rows = l.candidates;
  for (size_t i = 0; i < rows.size();) {
    const auto segment = rows[i].segment;
    l.hinted.clear();
    for (; i < rows.size() && rows[i].segment == segment; ++i) {
      if (l.hinted.empty() || l.hinted.back() != rows[i].doc) {
        l.hinted.push_back(rows[i].doc);
      }
    }
    if (auto* reader = l.Rescorer(g.scan, segment)) {
      reader->Hint(l.hinted);
    }
  }
}

void Rescore(const AnnJoinGlobalState& g, AnnJoinLocalState& l) {
  const auto count = static_cast<uint32_t>(l.pools.size());
  l.cursors.assign(count, 0);
  l.best.resize(count, irs::ordering::TopValues<irs::score_t>{g.k});
  for (uint32_t q = 0; q < count; ++q) {
    l.best[q].Restart(g.k);
    absl::c_sort(l.pools[q], BetterScore{});
  }
  const auto& vs = *g.scan.vector_scorer;
  const auto dist = irs::ResolveScoringDistance(vs.metric);
  const size_t d = vs.dims;
  for (size_t take = g.k;; take = kRescoreRound) {
    l.candidates.clear();
    for (uint32_t q = 0; q < count; ++q) {
      const auto& pool = l.pools[q];
      const auto bar = RescoreBar(l, q);
      auto& slot = l.cursors[q];
      const auto end = std::min(pool.size(), slot + take);
      for (; slot < end && pool[slot].score >= bar; ++slot) {
        l.candidates.push_back({.segment = pool[slot].segment_idx,
                                .doc = pool[slot].doc,
                                .slot = slot,
                                .query = q});
      }
    }
    if (l.candidates.empty()) {
      break;
    }
    absl::c_sort(l.candidates, ByAddress);
    HintRows(g, l);
    for (size_t i = 0; i < l.candidates.size();) {
      const auto& first = l.candidates[i];
      auto* reader = l.Rescorer(g.scan, first.segment);
      const auto* row = reader && !vs.maxsim ? reader->Row(first.doc) : nullptr;
      for (; i < l.candidates.size() &&
             l.candidates[i].segment == first.segment &&
             l.candidates[i].doc == first.doc;
           ++i) {
        const auto& c = l.candidates[i];
        auto& score = l.pools[c.query][c.slot].score;
        if (!reader || (!row && !vs.maxsim)) {
          score = std::numeric_limits<irs::score_t>::lowest();
          continue;
        }
        const auto query = QueryOf(g, l, c.query);
        score = vs.maxsim
                  ? reader->MaxSim(c.doc, query)
                  : dist(reinterpret_cast<const irs::byte_type*>(query.data()),
                         reinterpret_cast<const irs::byte_type*>(row), d);
        l.best[c.query].Push(score);
      }
    }
  }
  for (uint32_t q = 0; q < count; ++q) {
    auto& pool = l.pools[q];
    pool.resize(l.cursors[q]);
  }
}

void KeepTop(irs::TrackedVector<irs::ScoreDoc>& pool, uint32_t k,
             irs::score_t floor) {
  std::erase_if(pool,
                [&](const irs::ScoreDoc& hit) { return !(hit.score > floor); });
  if (pool.size() > k) {
    irs::ordering::Select(pool.data(), pool.size(), k, BetterScore{});
    pool.resize(k);
  }
  absl::c_sort(pool, BetterScore{});
}

uint64_t AddressOf(const irs::ScoreDoc& hit) noexcept {
  return (uint64_t{hit.segment_idx} << 32) | hit.doc;
}

void FetchAnswer(duckdb::ClientContext& ctx, AnnJoinGlobalState& g,
                 AnnJoinLocalState& l) {
  l.unique.clear();
  for (const auto& pool : l.pools) {
    l.unique.append_range(pool);
  }
  SortByAddress(l.unique);
  irs::containers::Unique(l.unique,
                          [](const irs::ScoreDoc& a, const irs::ScoreDoc& b) {
                            return AddressOf(a) == AddressOf(b);
                          });
  if (!l.answer_chunk || l.answer_chunk->GetCapacity() < l.unique.size()) {
    l.answer_chunk = std::make_unique<duckdb::DataChunk>();
    l.answer_chunk->Initialize(ctx, g.scan.projected_types,
                               std::max<size_t>(1, l.unique.size()));
  } else {
    l.answer_chunk->Reset();
  }
  l.row_hits.clear();
  l.row_hits.reserve(l.unique.size());
  if (g.scan.needs_lookup) {
    EnsureIndexSource(ctx, g.scan, l);
  }
  const auto units = FetchUnitsOf(g.scan, l.unique);
  PrefetchColumns(g.scan, l, l.unique, units);
  for (size_t u = 0; u < units.size(); ++u) {
    const auto& unit = units[u];
    const std::span<const irs::ScoreDoc> hits{l.unique.data() + unit.first,
                                              unit.count};
    auto fetched = FetchHits(ctx, g.scan, l, l.fetch_tmp, unit.seg, hits,
                             u == 0 || units[u - 1].seg != unit.seg);
    if (g.scan.needs_lookup) {
      MaterializeHits(ctx, g.scan, l, *fetched.chunk, *fetched.pk, hits,
                      l.batch, l.row_hits);
    } else {
      l.answer_chunk->Append(*fetched.chunk,
                             duckdb::VectorAppendMode::ALLOW_RESIZE);
      l.row_hits.append_range(hits);
    }
  }
  irs::containers::EmptyFor(l.answer_row, l.row_hits.size());
  for (uint32_t r = 0; r < l.row_hits.size(); ++r) {
    l.answer_row.emplace(AddressOf(l.row_hits[r]), r);
  }
  l.answer.clear();
  l.emitted = 0;
  for (size_t q = 0; q < l.pools.size(); ++q) {
    for (const auto& hit : l.pools[q]) {
      if (const auto it = l.answer_row.find(AddressOf(hit));
          it != l.answer_row.end()) {
        l.answer.push_back(
          {.row = l.rows[q], .fetched = it->second, .score = hit.score});
      }
    }
  }
}

void AppendNullRows(AnnJoinLocalState& l, duckdb::idx_t first,
                    duckdb::idx_t end) {
  l.answered.assign(end - first, false);
  for (const auto& emit : l.answer) {
    l.answered[emit.row - first] = true;
  }
  for (auto row = first; row < end; ++row) {
    if (!l.answered[row - first]) {
      l.answer.push_back(
        {.row = static_cast<uint32_t>(row), .fetched = kNullRow, .score = 0});
    }
  }
}

void SearchRows(duckdb::ClientContext& ctx, AnnJoinGlobalState& g,
                AnnJoinLocalState& l, duckdb::DataChunk& input) {
  const auto first = l.next_row;
  PrepareQueries(g, l, input);
  const auto end = l.next_row;
  const auto count = static_cast<uint32_t>(l.rows.size());
  if (count == 0) {
    l.answer.clear();
    l.emitted = 0;
    if (g.left_join) {
      AppendNullRows(l, first, end);
    }
    return;
  }
  auto collectors = l.top.Reset(count, g.k, g.scan.score_static_floor);
  l.pools.resize(count);
  for (auto& pool : l.pools) {
    pool.clear();
  }
  if (!g.indexed_segments.empty()) {
    SearchIndexed(g, l, collectors);
    if (g.rescore) {
      Rescore(g, l);
    }
  }
  const auto want = std::min<uint64_t>(g.k, g.scan.view.version->LiveDocs());
  for (uint32_t q = 0; q < count; ++q) {
    for (const auto seg : g.exact_segments) {
      SearchExactly(g, l, seg, q);
    }
    KeepTop(l.pools[q], g.k, g.scan.score_static_floor);
    if (!g.indexed_segments.empty() && l.pools[q].size() < want) {
      l.pools[q].clear();
      l.top.floors[q].Reset(g.scan.score_static_floor);
      for (uint32_t seg = 0; seg < g.scan.reader.size(); ++seg) {
        if (g.scan.reader[seg].LiveDocs() != 0) {
          SearchExactly(g, l, seg, q);
        }
      }
      KeepTop(l.pools[q], g.k, g.scan.score_static_floor);
    }
  }
  FetchAnswer(ctx, g, l);
  if (g.left_join) {
    AppendNullRows(l, first, end);
  }
}

void EmitRows(AnnJoinGlobalState& g, AnnJoinLocalState& l,
              const duckdb::DataChunk& input, duckdb::DataChunk& output) {
  const bool null_rows = l.answer[l.emitted].fetched == kNullRow;
  const auto limit =
    std::min<size_t>(STANDARD_VECTOR_SIZE, l.answer.size() - l.emitted);
  duckdb::SelectionVector outer(limit);
  duckdb::idx_t n = 0;
  for (; n < limit; ++n) {
    const auto& hit = l.answer[l.emitted + n];
    if ((hit.fetched == kNullRow) != null_rows) {
      break;
    }
    outer.set_index(n, hit.row);
  }
  SDB_ASSERT(output.ColumnCount() ==
             g.outputs.size() + input.ColumnCount() - 1);
  for (duckdb::idx_t c = 1; c < input.ColumnCount(); ++c) {
    output.data[g.outputs.size() + c - 1].Slice(input.data[c], outer, n);
  }
  if (!null_rows) {
    duckdb::SelectionVector sel(n);
    auto* scores = duckdb::FlatVector::GetDataMutable<float>(l.scores);
    const auto score_emit = ScoreEmitOf(g.scan);
    for (duckdb::idx_t w = 0; w < n; ++w) {
      const auto& emit = l.answer[l.emitted + w];
      sel.set_index(w, emit.fetched);
      scores[w] = ApplyScoreEmit(score_emit, emit.score);
    }
    for (duckdb::idx_t c = 0; c < l.rows_chunk.ColumnCount(); ++c) {
      if (c == g.scan.score_output_idx) {
        l.rows_chunk.data[c].Reference(l.scores);
      } else {
        l.rows_chunk.data[c].Slice(l.answer_chunk->data[c], sel, n);
      }
    }
    l.rows_chunk.SetChildCardinality(n);
    l.executor.SetChunk(&l.rows_chunk);
  }
  duckdb::idx_t expr = 0;
  for (duckdb::idx_t c = 0; c < g.outputs.size(); ++c) {
    auto& column = output.data[c];
    const bool evaluated = !null_rows && g.outputs[c];
    if (evaluated) {
      l.executor.ExecuteExpression(expr, column);
    } else {
      column.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
      duckdb::ConstantVector::SetNull(column, true);
    }
    if (g.outputs[c]) {
      ++expr;
    }
  }
  l.emitted += n;
  output.SetChildCardinality(n);
}

duckdb::OperatorResultType AnnJoinFunction(duckdb::ExecutionContext& context,
                                           duckdb::TableFunctionInput& data,
                                           duckdb::DataChunk& input,
                                           duckdb::DataChunk& output) {
  auto& g = irs::utils::downCast<AnnJoinGlobalState>(*data.global_state);
  auto& l = irs::utils::downCast<AnnJoinLocalState>(*data.local_state);
  while (l.emitted == l.answer.size()) {
    if (l.next_row >= input.size()) {
      l.next_row = 0;
      output.SetChildCardinality(0);
      return duckdb::OperatorResultType::NEED_MORE_INPUT;
    }
    SearchRows(context.client, g, l, input);
  }
  EmitRows(g, l, input, output);
  if (l.emitted == l.answer.size() && l.next_row >= input.size()) {
    l.next_row = 0;
    return duckdb::OperatorResultType::NEED_MORE_INPUT;
  }
  return duckdb::OperatorResultType::HAVE_MORE_OUTPUT;
}

duckdb::InsertionOrderPreservingMap<duckdb::ExplainValue> AnnJoinToStringValue(
  duckdb::TableFunctionToStringInput& input) {
  if (!input.bind_data) {
    return {};
  }
  const auto& join = irs::utils::downCast<AnnJoinBindData>(*input.bind_data);
  duckdb::TableFunctionToStringInput scan{input.table_function,
                                          join.scan.get()};
  scan.projected_column_ids = &join.columns;
  return ScanToStringValue(scan);
}

}  // namespace

std::unique_ptr<duckdb::FunctionData> AnnJoinBindData::Copy() const {
  auto copy = std::make_unique<AnnJoinBindData>();
  copy->scan = irs::utils::downCast<ScanBindData>(scan->Copy());
  copy->columns = columns;
  copy->outputs.reserve(outputs.size());
  for (const auto& output : outputs) {
    copy->outputs.push_back(output->Copy());
  }
  copy->left_join = left_join;
  copy->exact_nearest = exact_nearest;
  return copy;
}

bool AnnJoinBindData::Equals(const duckdb::FunctionData& other) const {
  const auto& join = irs::utils::downCast<AnnJoinBindData>(other);
  return scan->Equals(*join.scan) && columns == join.columns &&
         duckdb::Expression::ListEquals(outputs, join.outputs) &&
         left_join == join.left_join && exact_nearest == join.exact_nearest;
}

duckdb::TableFunction CreateAnnJoinFunction() {
  duckdb::TableFunction func;
  func.name = "iresearch_ann_join";
  func.init_global = AnnJoinInitGlobal;
  func.init_local = AnnJoinInitLocal;
  func.in_out_function = AnnJoinFunction;
  func.to_string_value = AnnJoinToStringValue;
  func.projection_pushdown = true;
  func.verify_serialization = false;
  return func;
}

}  // namespace sdb::connector
