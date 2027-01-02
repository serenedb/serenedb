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
#include <array>

#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/aggregate/group_counts.hpp"
#include "server/execution/aggregate/top_groups.hpp"
#include "server/execution/index_scan/state.hpp"
#include "server/storage/full_scanner.hpp"

namespace sdb::connector {
namespace {

std::unique_ptr<FullScanner> MakeScanner(
  ScanGlobalState& g, ColScanLocalState& l, uint32_t seg,
  std::span<const irs::ColumnstoreProjection> projections,
  double read_share = 0, WindowPause pause = {}) {
  const auto& segment = g.reader[seg];
  std::vector<MultiColumnCheck> multi;
  BuildMultiColumnChecks(g, segment, l.filter_states, multi);
  return std::make_unique<FullScanner>(
    segment, projections, l.seg_cls.active, multi, g.client_context,
    l.filter_states, g.Bind().share_payloads, read_share,
    g.distinct_hint ? &l.unread_codes : nullptr, pause);
}

void OpenScanner(ScanGlobalState& g, ColScanLocalState& l) {
  const auto& reader = g.reader;
  if (l.full_scanners.size() < reader.size()) {
    l.full_scanners.resize(reader.size());
  }
  const auto read_share = l.scanner ? l.scanner->ReadShare() : 0;
  const auto pause =
    l.scanner ? l.scanner->PauseFrom(l.doc_cursor) : WindowPause{};
  if (l.scanner && l.scanner_seg != l.unit.seg && !g.Ordered()) {
    l.full_scanners[l.scanner_seg].reset();
  }
  l.scanner_seg = l.unit.seg;
  auto& slot = l.full_scanners[l.unit.seg];
  if (!slot || l.doc_cursor < slot->ScannedEnd()) {
    slot = MakeScanner(g, l, l.unit.seg, g.cs_projections, read_share, pause);
  }
  l.scanner = slot.get();
}

uint64_t RowsBeforeCursor(const ScanGlobalState& g, ColScanLocalState& l) {
  l.counted_rows +=
    l.doc_cursor - l.counted_end -
    DeletedRows(g.reader[l.unit.seg], l.counted_end, l.doc_cursor);
  l.counted_end = l.doc_cursor;
  return l.counted_rows;
}

duckdb::idx_t SampleRows(const ScanGlobalState& g, ColScanLocalState& l,
                         duckdb::idx_t take, duckdb::idx_t live) {
  const auto first = RowsBeforeCursor(g, l);
  if (live == take) {
    l.live_sel.Initialize(l.live_sel_data);
    return g.sampling.SelectRows(first, live, l.live_sel);
  }
  std::array<duckdb::sel_t, STANDARD_VECTOR_SIZE> picks;
  duckdb::SelectionVector picked{picks.data(), picks.size()};
  const auto kept = g.sampling.SelectRows(first, live, picked);
  for (duckdb::idx_t i = 0; i != kept; ++i) {
    l.live_sel.set_index(i, l.live_sel.get_index(picks[i]));
  }
  return kept;
}

void DeclareProjectedRows(ScanGlobalState& g, ColScanLocalState& l) {
  if (l.doc_cursor >= l.projected_until) [[unlikely]] {
    DeclareProjected(g, l, l.doc_cursor);
  }
}

std::optional<duckdb::idx_t> ScanDistinct(ScanGlobalState& g,
                                          ColScanLocalState& l,
                                          duckdb::DataChunk& output) {
  constexpr duckdb::idx_t kGrowth = 4;
  const auto most = l.next_chunk;
  const auto largest = l.handed_rows < g.short_chunks_until
                         ? g.largest_chunk
                         : STANDARD_VECTOR_SIZE;
  l.next_chunk = std::min<duckdb::idx_t>(kGrowth * most, largest);
  const auto scanned = l.scanner->ScanDistinct(
    l.doc_cursor, l.doc_end, most, output, [&] { DeclareProjectedRows(g, l); });
  if (!scanned) {
    return std::nullopt;
  }
  const auto next = l.doc_cursor + scanned->rows;
  const auto live =
    scanned->rows - DeletedRows(g.reader[l.unit.seg], l.doc_cursor, next);
  l.doc_cursor = next;
  l.handed_rows += scanned->values;
  l.produced_rows += live - scanned->values;
  if (scanned->values == 0) {
    l.ahead_produced += live;
  }
  return scanned->values;
}

template<bool ReadsGroups>
IRS_FORCE_INLINE duckdb::idx_t EmitFromUnit(ScanGlobalState& g,
                                            ColScanLocalState& l,
                                            duckdb::DataChunk& output) {
  auto& scanner = *l.scanner;
  const bool sampled = g.sampling.do_system_sample;
  const bool sample_rows =
    sampled && !g.sampling.is_percentage && g.sampling.sample_rate < 1;
  while (l.doc_cursor < l.doc_end) {
    const auto dead_end = scanner.DeadUntil(l.doc_cursor);
    if (dead_end > l.doc_cursor) {
      l.doc_cursor = std::min<uint64_t>(dead_end, l.doc_end);
      continue;
    }
    if (l.doc_cursor >= l.ahead_check) [[unlikely]] {
      MoveReadAhead(g, l, l.doc_cursor);
    }
    if (scanner.DistinctIsDue(l.doc_cursor)) {
      if (const auto values = ScanDistinct(g, l, output)) {
        if (*values == 0) {
          output.Reset();
          continue;
        }
        WriteVirtualColumns(g, *values, nullptr, output);
        return *values;
      }
    }
    const auto row = l.doc_cursor - l.unit.rows.begin;
    const auto window = l.first_window + row / STANDARD_VECTOR_SIZE;
    const auto offset = ReadsGroups ? row % STANDARD_VECTOR_SIZE : 0;
    const auto take = static_cast<duckdb::idx_t>(std::min<uint64_t>(
      STANDARD_VECTOR_SIZE - offset, l.doc_end - l.doc_cursor));
    if (sampled && g.sampling.is_percentage &&
        !g.sampling.KeepsVector(SampleRandom(g, l))) {
      l.doc_cursor += take;
      continue;
    }
    const irs::doc_id_t first = l.doc_cursor;
    const duckdb::SelectionVector* live = nullptr;
    duckdb::idx_t live_count = take;
    if (ReadsGroups && l.winner_reader) {
      l.live_sel.Initialize(l.live_sel_data);
      live_count = l.winner_reader->Select(window, offset, take, l.live_sel);
      if (live_count == 0) {
        l.doc_cursor += take;
        continue;
      }
      live = &l.live_sel;
      scanner.SetFetchesInOrder(l.winner_reader->PassedRows(window) >=
                                irs::codecs::kSparseRows);
    } else if (l.has_mask) {
      l.live_sel.Initialize(l.live_sel_data);
      live_count =
        l.mask.FillLive(first, static_cast<uint32_t>(take), l.live_sel.data());
      live = &l.live_sel;
    }
    if (sample_rows) {
      live_count = SampleRows(g, l, take, live_count);
      if (live_count == 0) {
        l.doc_cursor += take;
        continue;
      }
      live = &l.live_sel;
    }
    const auto produced =
      scanner.Filter(l.doc_cursor, take, output, live, live_count);
    if (produced == 0) {
      l.doc_cursor += take;
      output.Reset();
      continue;
    }
    DeclareProjectedRows(g, l);
    scanner.Project(l.doc_cursor, take, produced, output);
    if constexpr (ReadsGroups) {
      output.SetChildCardinality(produced);
      if (l.run_writer) {
        l.run_writer->Write(output, window, offset, scanner.Selection());
        l.doc_cursor += take;
        for (const auto& key : g.cs_projections) {
          output.ResetColumn(key.output_slot);
        }
        continue;
      }
      l.winner_reader->NoteKeys(output);
    }
    if (g.NumbersRows()) {
      SDB_ASSERT(produced == live_count);
      output.data[g.numbering_output_idx].Sequence(
        static_cast<int64_t>(RowsBeforeCursor(g, l)) + 1, 1, produced);
    }
    l.doc_cursor += take;
    WriteRowPositions(g, l.unit.seg, first, scanner.Selection(), produced,
                      output);
    WriteVirtualColumns(g, produced, nullptr, output);
    return produced;
  }
  return 0;
}

std::shared_ptr<duckdb::SelectionData> NewLiveRows() {
  return std::make_shared<duckdb::SelectionData>(STANDARD_VECTOR_SIZE +
                                                 irs::doc_limits::kDocsSlack);
}

void StartUnit(const ScanGlobalState& g, ColScanLocalState& l) {
  const auto& sub = g.reader[l.unit.seg];
  l.doc_cursor = l.unit.rows.begin;
  l.doc_end = l.unit.rows.end;
  l.has_mask = static_cast<bool>(sub.Deleted());
  l.mask = irs::MakeGenericDocsMask(sub);
}

void ScanRows(duckdb::ClientContext& context, ScanGlobalState& g,
              ColScanLocalState& l, duckdb::DataChunk& output) {
  if (!l.live_sel_data) {
    l.live_sel_data = NewLiveRows();
    if (g.reads_winners) {
      l.winner_reader = &g.counts->NewReader();
    } else if (g.counts) {
      l.run_writer = &g.counts->NewWriter();
    }
  }
  for (;;) {
    if (l.has_unit) {
      const auto added = g.counts ? EmitFromUnit<true>(g, l, output)
                                  : EmitFromUnit<false>(g, l, output);
      if (added != 0) {
        output.SetChildCardinality(added);
        return;
      }
      FinishUnit(g, l);
    }
    if (!NextLiveUnit(g, l)) {
      break;
    }
    StartUnit(g, l);
    if (g.counts) {
      context.InterruptCheck();
      SDB_ASSERT(l.unit.rg_end == l.unit.rg_begin + 1);
      l.first_window = g.segments[l.unit.seg].FirstWindow(l.unit.rg_begin);
    }
    l.counted_end = g.units.FirstRow(l.claimed_run);
    l.counted_rows = g.units.RowsBefore(l.claimed_run);
    OpenScanner(g, l);
  }
  output.SetChildCardinality(0);
}

IRS_NO_INLINE void ScanSmallBatches(duckdb::ClientContext& context,
                                    ScanGlobalState& g, ColScanLocalState& l,
                                    duckdb::DataChunk& output) {
  l.small->Next(context, output, [&] { ScanRows(context, g, l, output); });
}

}  // namespace

void RunColScan(duckdb::ClientContext& context, duckdb::TableFunctionInput&,
                ScanGlobalState& g, ColScanLocalState& l,
                duckdb::DataChunk& output) {
  if (l.small) {
    ScanSmallBatches(context, g, l, output);
  } else {
    ScanRows(context, g, l, output);
  }
}

void LookAt(ScanGlobalState& g, duckdb::ClientContext& context, uint32_t unit,
            size_t look) {
  auto& top = *g.top_groups;
  ColScanLocalState l;
  l.unit = g.units.At(g.units.RunOf(unit), unit);
  if (!UnitLives(g, l)) {
    return;
  }
  StartUnit(g, l);
  l.live_sel_data = NewLiveRows();
  const auto scanner = MakeScanner(g, l, l.unit.seg, g.key_projections);
  l.scanner = scanner.get();
  std::vector<bool> is_key(g.projected_types.size());
  for (const auto& key : g.key_projections) {
    is_key[key.output_slot] = true;
  }
  duckdb::DataChunk rows;
  rows.Initialize(context, g.projected_types, is_key);
  const auto begin = l.doc_cursor;
  const auto end = std::min<uint64_t>(std::exchange(l.doc_end, begin),
                                      begin + top.MostReadPerLook());
  while (l.doc_end < end && top.LooksOn(look)) {
    context.InterruptCheck();
    const auto read = l.doc_cursor - begin;
    const auto next =
      read == 0 ? top.KeysPerLook()
                : (read / STANDARD_VECTOR_SIZE + 1) * STANDARD_VECTOR_SIZE;
    l.doc_end = std::min<uint64_t>(begin + next, end);
    const auto window = l.doc_end - l.doc_cursor;
    rows.SetChildCardinality(EmitFromUnit<false>(g, l, rows));
    top.Look(look, rows, window);
    for (const auto& key : g.key_projections) {
      rows.ResetColumn(key.output_slot);
    }
  }
}

}  // namespace sdb::connector
