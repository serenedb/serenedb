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
#include <atomic>
#include <memory>
#include <numeric>
#include <span>
#include <vector>

#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "server/execution/aggregate/group_counts.hpp"
#include "server/execution/aggregate/key_sample.hpp"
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
      l.filter_states, g.Bind().share_payloads, read_share);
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

duckdb::idx_t SelectWinners(ColScanLocalState& l, WindowPlace place,
                            duckdb::idx_t take) {
  l.live_sel.Initialize(l.live_sel_data);
  return l.winner_reader->Select(place.window, place.offset, take, l.live_sel);
}

duckdb::idx_t EmitFromUnit(ScanGlobalState& g, ColScanLocalState& l,
                           duckdb::DataChunk& output) {
  auto& scanner = *l.scanner;
  const bool sampled = g.sampling.do_system_sample;
  const bool sample_rows =
    sampled && !g.sampling.is_percentage && g.sampling.sample_rate < 1;
  const bool reads_groups = l.run_writer || l.winner_reader;
  while (l.doc_cursor < l.doc_end) {
    const auto dead_end = scanner.DeadUntil(l.doc_cursor);
    WindowPlace place{};
    auto end = l.doc_end;
    if (reads_groups) {
      place = PlaceOfCursor(g, l);
      end = std::min(end, l.group_end);
    }
    if (dead_end > l.doc_cursor) {
      l.doc_cursor = std::min<uint64_t>(dead_end, l.doc_end);
      continue;
    }
    if (l.doc_cursor >= l.ahead_check) [[unlikely]] {
      MoveReadAhead(g, l, l.doc_cursor);
    }
    const auto take = static_cast<duckdb::idx_t>(std::min<uint64_t>(
      STANDARD_VECTOR_SIZE - place.offset, end - l.doc_cursor));
    if (sampled && g.sampling.is_percentage &&
        !g.sampling.KeepsVector(SampleRandom(g, l))) {
      l.doc_cursor += take;
      continue;
    }
    const irs::doc_id_t first = l.doc_cursor;
    const duckdb::SelectionVector* live = nullptr;
    duckdb::idx_t live_count = take;
    if (l.winner_reader) {
      live_count = SelectWinners(l, place, take);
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
      output.Reset();
      continue;
    }
    if (l.doc_cursor >= l.projected_until) [[unlikely]] {
      DeclareProjected(g, l, l.doc_cursor);
    }
    scanner.Project(l.doc_cursor, take, produced, output);
    if (reads_groups) {
      output.SetChildCardinality(produced);
      if (l.run_writer) {
        l.run_writer->Write(output, place.window, place.offset,
                            scanner.Selection());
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

}  // namespace

irs::KeySample SampleKeys(ScanGlobalState& g, duckdb::ClientContext& context,
                          const irs::GroupKeys& keys, size_t top) {
  static constexpr size_t kPlaces = 16;
  static constexpr size_t kLeastPlaces = 4;
  static constexpr size_t kWindowsPerPlace = 64;
  static constexpr size_t kWindowsPerSampled = 256;
  static constexpr size_t kStepWithinGroup = 37;
  std::vector<SegmentRowGroups> segments;
  std::vector<size_t> ends;
  size_t row_groups = 0;
  size_t windows = 0;
  for (const auto& segment : g.reader) {
    segments.emplace_back(segment, g.rg_size);
    row_groups += segments.back().Count();
    ends.push_back(row_groups);
    windows += irs::math::DivCeil64(segment.Docs(), STANDARD_VECTOR_SIZE);
  }
  const size_t places = std::min(windows / kWindowsPerPlace, kPlaces);
  if (places < kLeastPlaces) {
    return {};
  }
  const size_t per_place =
    std::max<size_t>(windows / kWindowsPerSampled / places, 1);
  size_t step = std::max<size_t>(row_groups * 5 / 8, 1);
  while (std::gcd(step, row_groups) != 1) {
    ++step;
  }
  std::vector<bool> is_key(g.projected_types.size());
  for (const auto& key : g.cs_projections) {
    is_key[key.output_slot] = true;
  }
  std::vector<irs::HashRunWindow> runs(places * per_place);
  std::vector<std::unique_ptr<irs::HashRunWriter>> writers(
    std::min<size_t>(places, duckdb::TaskScheduler::QueryThreads(context)));
  std::atomic<size_t> asked{0};
  std::atomic<size_t> live{0};
  std::atomic<size_t> dead{0};
  std::atomic<size_t> windows_read{0};
  irs::ParallelFor(context, writers.size(), [&](size_t task) {
    writers[task] =
      std::make_unique<irs::HashRunWriter>(context, keys, runs, true);
    auto& writer = *writers[task];
    duckdb::DataChunk rows;
    rows.Initialize(context, g.projected_types, is_key);
    ColScanLocalState l;
    l.live_sel_data = std::make_shared<duckdb::SelectionData>(
      STANDARD_VECTOR_SIZE + irs::doc_limits::kDocsSlack);
    l.run_writer = &writer;
    while (live.load(std::memory_order_relaxed) < places) {
      const size_t probe = asked.fetch_add(1, std::memory_order_relaxed);
      if (probe >= row_groups) {
        break;
      }
      const size_t number = probe * step % row_groups;
      const auto seg =
        static_cast<uint32_t>(absl::c_upper_bound(ends, number) - ends.begin());
      const auto& groups = segments[seg];
      const auto rg =
        static_cast<uint32_t>(number - (seg == 0 ? 0 : ends[seg - 1]));
      l.unit = {
        .seg = seg,
        .rg_begin = rg,
        .rg_end = rg + 1,
        .whole = false,
        .rows = {.begin = groups.Begin(rg), .end = groups.End(rg)},
      };
      l.Classify(g, seg);
      if (l.seg_cls.segment_dead || !UnitLive(g, l)) {
        dead.fetch_add(1, std::memory_order_relaxed);
        continue;
      }
      const size_t place = live.fetch_add(1, std::memory_order_relaxed);
      if (place >= places) {
        break;
      }
      const size_t of_group = irs::math::DivCeil64(
        l.unit.rows.end - l.unit.rows.begin, STANDARD_VECTOR_SIZE);
      const uint64_t begin = l.unit.rows.begin + place * kStepWithinGroup %
                                                   of_group *
                                                   STANDARD_VECTOR_SIZE;
      const auto& segment = g.reader[seg];
      l.doc_cursor = begin;
      l.group_begin = begin;
      l.group_end =
        std::min(l.unit.rows.end, begin + per_place * STANDARD_VECTOR_SIZE);
      l.group_window = place * per_place;
      l.has_mask = static_cast<bool>(segment.Deleted());
      l.mask = irs::MakeGenericDocsMask(segment);
      OpenScanner(g, l);
      const size_t before = writer.Rows();
      while (l.doc_cursor < l.group_end &&
             writer.Rows() - before < STANDARD_VECTOR_SIZE) {
        l.doc_end =
          std::min<uint64_t>(l.doc_cursor + STANDARD_VECTOR_SIZE, l.group_end);
        EmitFromUnit(g, l, rows);
        windows_read.fetch_add(1, std::memory_order_relaxed);
      }
    }
    writer.Close();
  });
  auto sample = irs::KeySample::Of(context, runs, per_place, top);
  const auto live_groups = static_cast<double>(live);
  sample.rows_of_table = sample.rows / static_cast<double>(windows_read) *
                         static_cast<double>(windows) * live_groups /
                         (live_groups + static_cast<double>(dead));
  return sample;
}

void RunColScan(duckdb::ClientContext& context, duckdb::TableFunctionInput&,
                ScanGlobalState& g, ColScanLocalState& l,
                duckdb::DataChunk& output) {
  if (!l.live_sel_data) {
    l.live_sel_data = std::make_shared<duckdb::SelectionData>(
      STANDARD_VECTOR_SIZE + irs::doc_limits::kDocsSlack);
    if (g.counts && g.counts->HasWinners()) {
      l.winner_reader = &g.counts->NewReader();
    } else if (g.counts) {
      l.run_writer = &g.counts->NewWriter();
    }
  }
  for (;;) {
    if (l.has_unit) {
      const auto added = EmitFromUnit(g, l, output);
      if (added != 0) {
        output.SetChildCardinality(added);
        return;
      }
      FinishUnit(g, l);
    }
    context.InterruptCheck();
    if (!NextLiveUnit(g, l)) {
      break;
    }
    const auto& sub = g.reader[l.unit.seg];
    l.doc_cursor = l.unit.rows.begin;
    l.doc_end = l.unit.rows.end;
    l.group_end = 0;
    l.counted_end = g.units.FirstRow(l.claimed_run);
    l.counted_rows = g.units.RowsBefore(l.claimed_run);
    l.has_mask = static_cast<bool>(sub.Deleted());
    l.mask = irs::MakeGenericDocsMask(sub);
    OpenScanner(g, l);
  }
  output.SetChildCardinality(0);
}

}  // namespace sdb::connector
