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

#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/aggregate/group_counts.hpp"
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
  if (l.scanner && l.scanner_seg != l.unit.seg && !g.Ordered()) {
    l.full_scanners[l.scanner_seg].reset();
  }
  l.scanner_seg = l.unit.seg;
  auto& slot = l.full_scanners[l.unit.seg];
  if (!slot || l.doc_cursor < slot->ScannedEnd()) {
    const auto& segment = reader[l.unit.seg];
    std::vector<MultiColumnCheck> multi;
    BuildMultiColumnChecks(g, segment, multi);
    slot = std::make_unique<FullScanner>(
      segment, g.cs_projections, l.seg_cls.active, multi, g.client_context,
      l.filter_states, g.Bind().share_payloads, read_share,
      g.distinct_limit.IsValid() ? &l.unread_codes : nullptr,
      g.KnownEmpty(l.unit.seg));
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
  const bool every_row = live == take;
  if (every_row) {
    l.live_sel.Initialize(l.live_sel_data);
  }
  duckdb::idx_t kept = 0;
  const auto first = RowsBeforeCursor(g, l);
  for (duckdb::idx_t i = 0; i != live; ++i) {
    const auto row = every_row ? i : l.live_sel.get_index(i);
    if (g.sampling.KeepsRow(first + i)) {
      l.live_sel.set_index(kept++, row);
    }
  }
  return kept;
}

void DeclareProjectedRows(ScanGlobalState& g, ColScanLocalState& l) {
  if (l.doc_cursor >= l.projected_until) [[unlikely]] {
    DeclareProjected(g, l, l.doc_cursor);
  }
}

std::optional<DifferentRows> ScanDifferent(ScanGlobalState& g,
                                           ColScanLocalState& l,
                                           duckdb::DataChunk& output) {
  const duckdb::idx_t most =
    l.chunks++ < g.small_chunks ? g.small_chunk : STANDARD_VECTOR_SIZE;
  const auto rows = l.scanner->ScanDifferent(
    l.doc_cursor, l.doc_end, most, output, [&] { DeclareProjectedRows(g, l); });
  if (rows) {
    const auto next = l.doc_cursor + rows->scanned;
    const auto live =
      rows->scanned - DeletedRows(g.reader[l.unit.seg], l.doc_cursor, next);
    l.doc_cursor = next;
    l.produced_rows += live - rows->count;
    if (rows->count == 0) {
      l.ahead_produced += live;
    }
  }
  return rows;
}

struct WindowPlace {
  size_t window;
  size_t offset;
};

WindowPlace PlaceOfCursor(const ScanGlobalState& g, ColScanLocalState& l) {
  if (l.doc_cursor >= l.group_end) {
    const auto& groups = g.segments[l.unit.seg].groups;
    const auto rg = groups.Of(l.doc_cursor);
    l.group_begin = groups.Begin(rg);
    l.group_end = groups.End(rg);
    l.group_window = g.first_windows[l.unit.seg][rg];
  }
  const auto row = l.doc_cursor - l.group_begin;
  return {
    .window = l.group_window + row / STANDARD_VECTOR_SIZE,
    .offset = row % STANDARD_VECTOR_SIZE,
  };
}

void CountRows(ScanGlobalState& g, ColScanLocalState& l, WindowPlace place,
               duckdb::DataChunk& rows) {
  if (!l.run_writer) {
    l.run_writer = &g.counts->NewWriter();
  }
  l.run_writer->Write(rows, place.window, place.offset, l.scanner->Selection());
}

duckdb::idx_t SelectWinners(ScanGlobalState& g, ColScanLocalState& l,
                            WindowPlace place, duckdb::idx_t take) {
  if (!l.winner_reader) {
    l.winner_reader = &g.counts->NewReader();
  }
  l.live_sel.Initialize(l.live_sel_data);
  return l.winner_reader->Select(place.window, place.offset, take, l.live_sel);
}

duckdb::idx_t EmitFromUnit(ScanGlobalState& g, ColScanLocalState& l,
                           duckdb::DataChunk& output) {
  auto& scanner = *l.scanner;
  while (const auto rows = NextColRows(g, l, l.doc_end, output)) {
    const auto [first, take, produced, is_written] = rows;
    if (is_written) {
      WriteVirtualColumns(g, produced, nullptr, output);
      return produced;
    }
    scanner.Project(first, take, produced, output);
    if (g.counts) {
      output.SetChildCardinality(produced);
      if (!g.counts->HasWinners()) {
        CountRows(g, l, PlaceOfCursor(g, l), output);
        l.doc_cursor += take;
        for (const auto& key : g.cs_projections) {
          output.ResetColumn(key.output_slot);
        }
        continue;
      }
      l.winner_reader->NoteKeys(output);
    }
    if (g.NumbersRows()) {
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

ColRows NextColRows(ScanGlobalState& g, ColScanLocalState& l, uint64_t end,
                    duckdb::DataChunk& output) {
  auto& scanner = *l.scanner;
  const bool sampled = g.sampling.do_system_sample;
  const bool sample_rows =
    sampled && !g.sampling.is_percentage && g.sampling.sample_rate < 1;
  const bool reads_winners = g.counts && g.counts->HasWinners();
  while (l.doc_cursor < end) {
    const auto dead_end = scanner.DeadUntil(l.doc_cursor);
    WindowPlace place{};
    auto stop = end;
    if (g.counts) {
      place = PlaceOfCursor(g, l);
      stop = std::min(stop, l.group_end);
    }
    if (dead_end > l.doc_cursor) {
      l.doc_cursor = std::min(dead_end, end);
      continue;
    }
    if (l.doc_cursor >= l.ahead_check) [[unlikely]] {
      MoveReadAhead(g, l, l.doc_cursor);
    }
    if (scanner.CanSkipRepeats(l.doc_cursor)) {
      if (const auto rows = ScanDifferent(g, l, output)) {
        if (rows->count == 0) {
          output.Reset();
          continue;
        }
        return {.kept = rows->count, .is_written = true};
      }
    }
    const auto take = static_cast<duckdb::idx_t>(std::min<uint64_t>(
      STANDARD_VECTOR_SIZE - place.offset, stop - l.doc_cursor));
    if (sampled && g.sampling.is_percentage &&
        !g.sampling.KeepsVector(SampleRandom(g, l))) {
      l.doc_cursor += take;
      continue;
    }
    const irs::doc_id_t first = l.doc_cursor;
    const duckdb::SelectionVector* live = nullptr;
    duckdb::idx_t live_count = take;
    if (reads_winners) {
      live_count = SelectWinners(g, l, place, take);
      if (live_count == 0) {
        l.doc_cursor += take;
        continue;
      }
      live = &l.live_sel;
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
      continue;
    }
    DeclareProjectedRows(g, l);
    SDB_ASSERT(!g.NumbersRows() || produced == live_count);
    return {.first = first, .count = take, .kept = produced};
  }
  return {};
}

void OpenColRows(ScanGlobalState& g, ColScanLocalState& l, uint64_t begin,
                 uint64_t end) {
  if (!l.live_sel_data) {
    l.live_sel_data = std::make_shared<duckdb::SelectionData>(
      STANDARD_VECTOR_SIZE + irs::doc_limits::kDocsSlack);
  }
  const auto& sub = g.reader[l.unit.seg];
  l.doc_cursor = begin;
  l.doc_end = end;
  l.group_end = 0;
  l.has_mask = static_cast<bool>(sub.Deleted());
  l.mask = irs::MakeGenericDocsMask(sub);
  l.counter.window = {};
  OpenScanner(g, l);
}

bool NextColUnit(ScanGlobalState& g, ColScanLocalState& l) {
  if (!NextLiveUnit(g, l)) {
    return false;
  }
  l.counted_end = g.units.FirstRow(l.claimed_run);
  l.counted_rows = g.units.RowsBefore(l.claimed_run);
  OpenColRows(g, l, l.unit.rows.begin, l.unit.rows.end);
  return true;
}

void RunColScan(duckdb::ClientContext& context,
                duckdb::TableFunctionInput& input, ScanGlobalState& g,
                ColScanLocalState& l, duckdb::DataChunk& output) {
  if (g.top_values) {
    const auto added = EmitTopValues(input, g, l, output);
    if (added != 0 || input.async_result.GetResultType() !=
                        duckdb::AsyncResultType::IMPLICIT) {
      output.SetChildCardinality(added);
      return;
    }
  }
  for (;;) {
    if (l.has_unit) {
      const auto added = g.CountsValues() ? EmitValueCounts(g, l, output)
                                          : EmitFromUnit(g, l, output);
      if (added != 0) {
        output.SetChildCardinality(added);
        return;
      }
      FinishUnit(g, l);
    }
    context.InterruptCheck();
    if ((g.may_stop_early && input.enough_rows &&
         input.enough_rows->load(std::memory_order_relaxed)) ||
        !NextColUnit(g, l)) {
      break;
    }
  }
  if (!g.plain_rows.empty() && PassPlainRows(g, l, output)) {
    return;
  }
  output.SetChildCardinality(0);
}

}  // namespace sdb::connector
