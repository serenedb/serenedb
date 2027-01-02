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
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/index_scan/state.hpp"
#include "server/storage/full_scanner.hpp"

namespace sdb::connector {
namespace {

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
    const auto& segment = reader[l.unit.seg];
    std::vector<MultiColumnCheck> multi;
    BuildMultiColumnChecks(g, segment, l.filter_states, multi);
    slot = std::make_unique<FullScanner>(
      segment, g.cs_projections, l.seg_cls.active, multi, g.client_context,
      l.filter_states, g.Bind().share_payloads, read_share,
      g.distinct_hint ? &l.unread_codes : nullptr, pause);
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

duckdb::idx_t EmitFromUnit(ScanGlobalState& g, ColScanLocalState& l,
                           bool others_wait, duckdb::DataChunk& output) {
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
    const auto take = static_cast<duckdb::idx_t>(
      std::min<uint64_t>(STANDARD_VECTOR_SIZE, l.doc_end - l.doc_cursor));
    if (sampled && g.sampling.is_percentage &&
        !g.sampling.KeepsVector(SampleRandom(g, l))) {
      l.doc_cursor += take;
      continue;
    }
    const irs::doc_id_t first = l.doc_cursor;
    const duckdb::SelectionVector* live = nullptr;
    duckdb::idx_t live_count = take;
    if (l.has_mask) {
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
      if (others_wait) {
        return 0;
      }
      continue;
    }
    DeclareProjectedRows(g, l);
    scanner.Project(l.doc_cursor, take, produced, output);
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

}  // namespace

void RunColScan(duckdb::ClientContext&, duckdb::TableFunctionInput& data,
                ScanGlobalState& g, ColScanLocalState& l,
                duckdb::DataChunk& output) {
  if (!l.live_sel_data) {
    l.live_sel_data = std::make_shared<duckdb::SelectionData>(
      STANDARD_VECTOR_SIZE + irs::doc_limits::kDocsSlack);
  }
  const bool others_wait = !l.has_read && g.FirstThreads() < g.workers &&
                           data.results_execution_mode !=
                             duckdb::AsyncResultsExecutionMode::SYNCHRONOUS;
  for (;;) {
    if (l.has_unit) {
      const auto added = EmitFromUnit(g, l, others_wait, output);
      if (added != 0 || l.doc_cursor < l.doc_end) {
        l.has_read = true;
        data.async_result = duckdb::AsyncResultType::HAVE_MORE_OUTPUT;
        output.SetChildCardinality(added);
        return;
      }
      FinishUnit(g, l);
    }
    if (!NextLiveUnit(g, l)) {
      break;
    }
    const auto& sub = g.reader[l.unit.seg];
    l.doc_cursor = l.unit.rows.begin;
    l.doc_end = l.unit.rows.end;
    l.counted_end = g.units.FirstRow(l.claimed_run);
    l.counted_rows = g.units.RowsBefore(l.claimed_run);
    l.has_mask = static_cast<bool>(sub.Deleted());
    l.mask = irs::MakeGenericDocsMask(sub);
    OpenScanner(g, l);
  }
  output.SetChildCardinality(0);
}

}  // namespace sdb::connector
