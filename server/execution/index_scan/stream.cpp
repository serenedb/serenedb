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

#include "iresearch/formats/ann_entries.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/ann/maxsim.hpp"
#include "iresearch/search/docs/make.hpp"
#include "iresearch/search/hits/make.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/column_id.hpp"
#include "server/execution/index_scan/plan.hpp"
#include "server/execution/index_scan/state.hpp"

namespace sdb::connector {
namespace {

template<bool Scored>
bool Resumes(const StreamLocalState<Scored>& l) noexcept {
  return l.hit_batcher->Bound(l.unit.seg) && l.unit.rows.begin >= l.stop_row;
}

template<bool Scored>
void StartUnit(ScanGlobalState& g, StreamLocalState<Scored>& l) {
  const auto seg_idx = l.unit.seg;
  const auto& seg = g.reader[seg_idx];
  const bool resume = Resumes(l);
  l.next_row = l.unit.rows.begin;
  l.stop_row = l.unit.rows.end;
  l.unit_done = false;
  l.started = true;
  if (!resume) {
    if (g.needs_lookup && !seg.Column(kGeneratedPKId)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("inverted-index segment has no stored PK column but the "
                "query needs to map hits back to source rows"));
    }
    SDB_ASSERT(l.hit_batcher->Empty());
    l.hit_batcher->BeginSegment(seg_idx, seg, g.client_context,
                                &l.filter_states, l.seg_cls.active);
  } else if (!g.remote) {
    l.unit_done = !l.root;
    return;
  }
  const auto& seg_query = EnsureSegmentQuery(g, &l, seg_idx);
  if (irs::QueryBuilder::IsEmpty(seg_query)) {
    l.ReleasePlans();
    l.unit_done = true;
    return;
  }
  const auto span = g.UnitSpan(l.unit);
  if constexpr (Scored) {
    SDB_ENSURE(g.scorer_obj,
               "a scan that emits a score has a scorer to compute it with");
    l.score_fetcher.Clear();
    l.root = irs::hits::MakeRoot(
      seg_query,
      {.scorer = *g.scorer_obj, .fetcher = l.score_fetcher, .span = span});
  } else {
    l.root = irs::docs::MakeRoot(seg_query, {.span = span});
  }
  EnsurePlanned(l.root != nullptr);
}

template<bool Scored>
uint64_t SampledRow(const ScanGlobalState& g, StreamLocalState<Scored>& l,
                    uint64_t row) {
  while (row < l.stop_row) {
    const auto vector = row / STANDARD_VECTOR_SIZE;
    const auto key = (uint64_t{l.unit.seg} << 32) | vector;
    if (key != l.sample_vector) {
      l.sample_vector = key;
      l.sample_keeps = g.sampling.KeepsVector(SampleRandom(g, l));
    }
    if (l.sample_keeps) {
      return row;
    }
    row = (vector + 1) * STANDARD_VECTOR_SIZE;
  }
  return row;
}

template<bool Scored>
duckdb::idx_t KeepSampledHits(const ScanGlobalState& g,
                              StreamLocalState<Scored>& l, duckdb::idx_t n) {
  auto& batcher = *l.hit_batcher;
  auto* docs = batcher.WindowHead();
  duckdb::idx_t kept = 0;
  const auto& segment = g.reader[l.unit.seg];
  auto row = g.units.FirstRow(l.claimed_run);
  auto position = g.units.RowsBefore(l.claimed_run);
  for (duckdb::idx_t i = 0; i != n; ++i) {
    const uint64_t next = docs[i];
    position += next - row - DeletedRows(segment, row, next);
    row = next;
    if (g.sampling.KeepsRow(position)) {
      docs[kept] = docs[i];
      if constexpr (Scored) {
        batcher.ScoreHead()[kept] = batcher.ScoreHead()[i];
      }
      ++kept;
    }
  }
  return kept;
}

void CheckWindow(ScanGlobalState& g, StreamLocalState<true>& l,
                 duckdb::idx_t n) {
  const auto* entries =
    g.reader[l.unit.seg].Base().Reader().Entries(g.vector_scorer->field_id);
  CheckNullVectors(
    g, l, l.unit.seg,
    irs::ann::NullVectors(*entries, {l.hit_batcher->WindowHead(), n},
                          l.hit_batcher->ScoreHead()));
}

template<bool Scored>
void PushHits(ScanGlobalState& g, StreamLocalState<Scored>& l) {
  auto& batcher = *l.hit_batcher;
  const auto& sampling = g.sampling;
  const bool sample_vectors =
    sampling.do_system_sample && sampling.is_percentage;
  const bool sample_rows = sampling.do_system_sample &&
                           !sampling.is_percentage && sampling.sample_rate < 1;
  while (!l.unit_done) {
    auto row = l.next_row;
    if (!batcher.Filters().Empty()) {
      if (const auto dead = batcher.Filters().DeadUntil(row); dead != 0) {
        row = dead;
      }
    }
    if (sample_vectors) {
      if (const auto sampled = SampledRow(g, l, row); sampled != row) {
        l.next_row = sampled;
        continue;
      }
    }
    if (row >= l.stop_row) {
      l.next_row = row;
      l.unit_done = true;
      return;
    }
    if (row >= l.ahead_check) [[unlikely]] {
      MoveReadAhead(g, l, row);
    }
    const auto span = batcher.OpenWindow(row);
    if (span == 0) {
      l.next_row = row;
      return;
    }
    const auto end =
      sample_vectors
        ? std::min<uint64_t>(
            l.stop_row, (row / STANDARD_VECTOR_SIZE + 1) * STANDARD_VECTOR_SIZE)
        : l.stop_row;
    const uint32_t width = std::min<uint64_t>(span, end - row);
    const irs::doc_id_t min = row;
    const irs::doc_id_t max = min + width;
    auto n = [&] {
      if constexpr (Scored) {
        return l.root->Run(min, max, batcher.WindowHead(), batcher.ScoreHead());
      } else {
        return l.root->Run(min, max, batcher.WindowHead());
      }
    }();
    if (sample_rows) {
      n = KeepSampledHits(g, l, n);
    }
    if constexpr (Scored) {
      if (n != 0 && g.vector_scorer && g.vector_scorer->maxsim) {
        CheckWindow(g, l, n);
      }
    }
    batcher.CommitWindow(n);
    l.next_row = row + width;
  }
}

template<bool Scored>
duckdb::idx_t EmitChunk(duckdb::ClientContext& ctx, ScanGlobalState& g,
                        StreamLocalState<Scored>& l, duckdb::DataChunk& output,
                        bool flush) {
  auto& batcher = *l.hit_batcher;
  for (;;) {
    if (!batcher.Ready()) {
      PushHits(g, l);
      if (!batcher.Ready()) {
        if (!flush || batcher.Empty()) {
          return 0;
        }
        batcher.Finalize();
        if (!batcher.Ready()) {
          return 0;
        }
      }
    }
    SDB_IF_FAILURE("SearchLookupFault") {
      if (g.needs_lookup) {
        THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
      }
    }
    const auto produced = EmitReadyBatch(ctx, g, l, output);
    if (produced != 0) {
      return produced;
    }
    output.Reset();
  }
}

template<bool Scored>
bool Deliver(duckdb::ClientContext& ctx, ScanGlobalState& g,
             StreamLocalState<Scored>& l, duckdb::DataChunk& output,
             duckdb::idx_t added) {
  SDB_ASSERT(added <= STANDARD_VECTOR_SIZE);
  const auto kept = FinalizeBatch(ctx, g, l, output, added);
  if (kept != 0) {
    output.SetChildCardinality(kept);
    return true;
  }
  output.Reset();
  return false;
}

}  // namespace

template<bool Scored>
void RunStreamScan(duckdb::ClientContext& ctx,
                   duckdb::TableFunctionInput& input, ScanGlobalState& g,
                   StreamLocalState<Scored>& l, duckdb::DataChunk& output) {
  if (!RunPrepareStage(input, g, l)) {
    return;
  }
  l.EnsureHitBatcher(g);
  for (;;) {
    if (l.has_unit) {
      if (!l.started) {
        if (!Resumes(l)) {
          if (const auto added = EmitChunk(ctx, g, l, output, true);
              added != 0) {
            if (Deliver(ctx, g, l, output, added)) {
              return;
            }
            continue;
          }
        }
        StartUnit(g, l);
      }
      if (const auto added = EmitChunk(ctx, g, l, output, g.in_order);
          added != 0) {
        if (Deliver(ctx, g, l, output, added)) {
          return;
        }
        continue;
      }
      FinishUnit(g, l);
    }
    if (!NextLiveUnit(g, l)) {
      if (const auto added = EmitChunk(ctx, g, l, output, true); added != 0) {
        if (Deliver(ctx, g, l, output, added)) {
          return;
        }
        continue;
      }
      break;
    }
    l.started = false;
  }
  output.SetChildCardinality(0);
}

template void RunStreamScan<false>(duckdb::ClientContext&,
                                   duckdb::TableFunctionInput&,
                                   ScanGlobalState&, StreamLocalState<false>&,
                                   duckdb::DataChunk&);
template void RunStreamScan<true>(duckdb::ClientContext&,
                                  duckdb::TableFunctionInput&, ScanGlobalState&,
                                  StreamLocalState<true>&, duckdb::DataChunk&);

}  // namespace sdb::connector
