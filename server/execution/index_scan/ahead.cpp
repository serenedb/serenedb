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
#include <limits>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/index/stored_field.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/files/async_memory_governor.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "server/execution/index_scan/plan.hpp"
#include "server/execution/index_scan/state.hpp"
#include "server/execution/index_scan/table_filter_iterator.hpp"

namespace sdb::connector {
namespace {

constexpr uint64_t kScanStart = duckdb::ExternalFileCache::MAX_FILE_IN_FLIGHT;
constexpr uint64_t kSampleRowGroups = 8;
constexpr uint64_t kScanAhead = uint64_t{256} << 20;
constexpr uint64_t kMinWorkerAhead = uint64_t{4} << 20;
constexpr uint64_t kMaxWorkerAhead = uint64_t{32} << 20;
constexpr uint64_t kMaxUnitAhead = uint64_t{64} << 20;
constexpr uint64_t kMaxAheadRowGroups = 256;
constexpr uint64_t kProjectedPass = 1024;
constexpr uint32_t kFindsPerUnit = 8;

struct AheadScratch {
  irs::ColFilterStateCache& states;
  SegmentAhead& ahead;
  duckdb::ClientContext& context;
  std::vector<duckdb::FileRange>& extents;
};

uint32_t Claim(std::atomic_uint32_t& mark, uint32_t end) noexcept {
  auto declared = mark.load(std::memory_order_relaxed);
  while (declared < end &&
         !mark.compare_exchange_weak(declared, end, std::memory_order_relaxed,
                                     std::memory_order_relaxed)) {
  }
  return std::min(declared, end);
}

UnitRows RowGroupRows(const SegmentRowGroups& groups, uint32_t rg) {
  return {.begin = groups.Begin(rg), .end = groups.End(rg)};
}

void FindFields(const ScanGlobalState& g, uint32_t seg,
                std::span<const FieldRead> reads,
                std::vector<irs::StoredField>& fields) {
  const auto& columns = g.reader[seg].Base().Reader();
  fields.clear();
  fields.reserve(reads.size());
  for (const auto& read : reads) {
    if (const auto* column = columns.Column(read.column)) {
      fields.emplace_back(*column, *read.path);
    }
  }
}

void OpenSegment(const ScanGlobalState& g, uint32_t seg, SegmentAhead& ahead) {
  ahead.seg = seg;
  ahead.is_checked = g.col_filters.empty() && !g.pushed_filters;
  ahead.filters.segment_dead = false;
  ahead.checks.Clear();
  FindFields(g, seg, g.ahead_fields, ahead.fields);
}

uint64_t CollectRowGroup(std::span<const irs::StoredField> fields,
                         UnitRows group,
                         std::vector<duckdb::FileRange>& extents) {
  const auto from = extents.size();
  for (const auto& field : fields) {
    field.CollectBlocks(group.begin, group.end - 1, extents);
  }
  uint64_t bytes = 0;
  for (auto i = from; i != extents.size(); ++i) {
    bytes += extents[i].size;
  }
  return bytes;
}

bool Cached(const irs::SegmentReader& col_reader,
            std::span<const duckdb::FileRange> extents) {
  return absl::c_all_of(extents, [&](const auto& extent) {
    return col_reader.File()->Warm(extent.offset, extent.size) == extent.size;
  });
}

void DeclareUnits(ScanGlobalState& g, const AheadScratch& scratch,
                  uint32_t begin, uint32_t end, uint64_t budget) {
  auto& extents = scratch.extents;
  auto& ahead = scratch.ahead;
  if (begin >= end) {
    return;
  }
  for (auto run = g.units.RunOf(begin), i = begin; i < end && budget != 0;
       ++run) {
    const auto run_end = std::min(end, g.units.RunEnd(run));
    if (i >= run_end) {
      continue;
    }
    const auto seg = g.units.At(run, i).seg;
    const auto& sub = g.reader[seg];
    SDB_ASSERT(sub.Docs() != 0);
    const auto& columns = sub.Base().Reader();
    const auto& groups = g.segments[seg].groups;
    if (ahead.seg != seg) {
      OpenSegment(g, seg, ahead);
    }
    const auto& dead = ahead.filters.segment_dead;
    extents.clear();
    for (; i < run_end && budget != 0 && !dead; ++i) {
      const auto unit = g.units.At(run, i);
      for (auto rg = unit.rg_begin; rg != unit.rg_end && budget != 0; ++rg) {
        --budget;
        const auto kept = extents.size();
        const auto group = RowGroupRows(groups, rg);
        CollectRowGroup(ahead.fields, group, extents);
        if (Cached(columns, std::span{extents}.subspan(kept))) {
          extents.resize(kept);
          continue;
        }
        if (!ahead.is_checked) {
          ClassifySegmentColFilters(sub, g, g.col_filters, scratch.states,
                                    ahead.filters);
          if (dead) {
            break;
          }
          BuildRowGroupChecks(g, sub, ahead.filters.active, scratch.context,
                              scratch.states, ahead.checks);
          ahead.is_checked = true;
        }
        if (!RowGroupLive(scratch.context, ahead.checks, group.begin,
                          group.end)) {
          extents.resize(kept);
        }
      }
    }
    i = run_end;
    if (!dead && !extents.empty()) {
      columns.File()->Prefetch(extents);
    }
  }
}

uint64_t RowGroups(const ScanGlobalState& g, uint32_t from, uint32_t end) {
  return g.units.GroupsBefore(end) - g.units.GroupsBefore(from);
}

uint32_t AheadUnits(const ScanGlobalState& g, uint32_t from, uint32_t end,
                    uint64_t budget) {
  if (from >= end || budget == 0) {
    return from;
  }
  return std::min(end,
                  g.units.UnitsCovering(g.units.GroupsBefore(from) + budget));
}

void DeclareNext(ScanGlobalState& g, const AheadScratch& scratch) {
  const auto claimed = g.units.Claimed();
  const auto end = AheadUnits(g, claimed, g.units.Size(), g.ahead_rgs);
  const auto from = std::max(Claim(g.ahead_unit, end), claimed);
  if (from < end) {
    DeclareUnits(g, scratch, from, end,
                 g.ahead_rgs - RowGroups(g, claimed, from));
  }
}

void DeclareStarts(ScanGlobalState& g, const AheadScratch& scratch) {
  if (g.Ordered() || g.in_order) {
    const auto end = AheadUnits(g, 0, g.units.Size(), g.ahead_rgs);
    DeclareUnits(g, scratch, 0, end, g.ahead_rgs);
    return;
  }
  const auto rgs = std::max<uint64_t>(1, g.ahead_rgs / g.workers);
  for (uint32_t w = 0; w != g.workers; ++w) {
    const auto slice = g.units.SliceOf(w);
    DeclareUnits(g, scratch, slice.next, slice.end, rgs);
  }
}

uint32_t AheadEnd(const ScanGlobalState& g, const ScanLocalState& l) {
  const auto& unit = l.unit;
  if (unit.whole) {
    return g.segments[unit.seg].groups.Count();
  }
  if (!l.slot) {
    return unit.rg_end;
  }
  const auto own = ScanUnits::Unpack(l.slot->load(std::memory_order_relaxed));
  return own.end > own.next
           ? std::max(unit.rg_end,
                      g.units.At(l.claimed_run, own.end - 1).rg_end)
           : unit.rg_end;
}

void OpenFinder(ScanGlobalState& g, ColScanLocalState& l, uint32_t seg) {
  if (!l.finder) {
    l.finder = std::make_unique<MatchFinder>();
    l.finder->live.Initialize(STANDARD_VECTOR_SIZE +
                              irs::doc_limits::kDocsSlack);
  }
  auto& finder = *l.finder;
  if (finder.segment.seg == seg) {
    return;
  }
  const auto& segment = g.reader[seg];
  OpenSegment(g, seg, finder.segment);
  FindFields(g, seg, g.ahead_projections, finder.segment.projections);
  ClassifySegmentColFilters(segment, g, g.col_filters, finder.states,
                            finder.segment.filters);
  BuildRowGroupChecks(g, segment, finder.segment.filters.active,
                      *g.client_context, finder.states, finder.segment.checks);
  finder.scanner.reset();
  finder.mask = irs::MakeGenericDocsMask(segment);
}

uint64_t FirstMatch(const ScanGlobalState& g, ColScanLocalState& l,
                    const ScanUnit& unit) {
  auto& finder = *l.finder;
  const auto& segment = g.reader[unit.seg];
  if (!finder.scanner || unit.rows.begin < finder.scanner->ScannedEnd()) {
    std::vector<MultiColumnCheck> multi;
    BuildMultiColumnChecks(g, segment, finder.states, multi);
    finder.scanner = std::make_unique<FullScanner>(
      segment, std::span<const irs::ColumnstoreProjection>{},
      finder.segment.filters.active, multi, g.client_context, finder.states,
      false);
  }
  for (auto row = unit.rows.begin; row < unit.rows.end;) {
    if (const auto dead_end = finder.scanner->DeadUntil(row); dead_end > row) {
      row = dead_end;
      continue;
    }
    const auto take =
      std::min<uint64_t>(STANDARD_VECTOR_SIZE, unit.rows.end - row);
    const duckdb::SelectionVector* live = nullptr;
    duckdb::idx_t live_count = take;
    if (segment.Deleted()) {
      live_count =
        finder.mask.FillLive(static_cast<irs::doc_id_t>(row),
                             static_cast<uint32_t>(take), finder.live.data());
      live = &finder.live;
    }
    if (finder.scanner->Filter(row, take, finder.nothing, live, live_count) !=
        0) {
      return row;
    }
    row += take;
  }
  return unit.rows.end;
}

uint64_t AskForMatch(ScanGlobalState& g, ColScanLocalState& l,
                     const ScanUnit& unit, uint64_t row) {
  const auto& groups = g.segments[unit.seg].groups;
  l.ahead_extents.clear();
  const auto bytes = CollectRowGroup(
    l.finder->segment.projections,
    {.begin = row, .end = groups.End(groups.Of(row))}, l.ahead_extents);
  if (!l.ahead_extents.empty()) {
    g.reader[unit.seg].Base().Reader().File()->Prefetch(l.ahead_extents);
  }
  return bytes;
}

bool FindInUnit(ScanGlobalState& g, ColScanLocalState& l, const ScanUnit& unit,
                std::atomic<UnitMatch>& match, bool waits) {
  OpenFinder(g, l, unit.seg);
  auto& segment = l.finder->segment;
  const bool dead =
    segment.filters.segment_dead ||
    (!unit.whole && !RowGroupLive(*g.client_context, segment.checks,
                                  unit.rows.begin, unit.rows.end));
  if (!dead) {
    const auto& columns = g.reader[unit.seg].Base().Reader();
    l.ahead_extents.clear();
    CollectRowGroup(segment.fields,
                    RowGroupRows(g.segments[unit.seg].groups, unit.rg_begin),
                    l.ahead_extents);
    if (!Cached(columns, l.ahead_extents)) {
      if (!waits) {
        return false;
      }
      columns.File()->Prefetch(l.ahead_extents);
    }
  }
  UnitMatch known;
  if (!match.compare_exchange_strong(known, {.row = UnitMatch::kLooking},
                                     std::memory_order_relaxed)) {
    return true;
  }
  const auto row = dead ? unit.rows.end : FirstMatch(g, l, unit);
  uint64_t asked_kb = 0;
  if (row != unit.rows.end) {
    asked_kb = AskForMatch(g, l, unit, row) >> 10;
    g.asked_kb.fetch_add(asked_kb, std::memory_order_relaxed);
  }
  match.store({.row = static_cast<uint32_t>(row),
               .asked_kb = static_cast<uint32_t>(asked_kb)},
              std::memory_order_release);
  return true;
}

template<typename Waits>
void FindAhead(ScanGlobalState& g, ColScanLocalState& l, const Waits& waits) {
  auto left = kFindsPerUnit;
  const auto find = [&](uint32_t run, uint32_t i) {
    auto& match = g.unit_matches[i];
    if (match.load(std::memory_order_relaxed).row != UnitMatch::kUnknown) {
      return true;
    }
    const bool waiting = waits();
    return (waiting || left-- != 0) &&
           g.asked_kb.load(std::memory_order_relaxed) < g.asked_most_kb &&
           FindInUnit(g, l, g.units.At(run, i), match, waiting);
  };
  try {
    if (l.slot) {
      const auto own =
        ScanUnits::Unpack(l.slot->load(std::memory_order_relaxed));
      for (auto i = own.next; i < own.end; ++i) {
        if (!find(l.claimed_run, i)) {
          return;
        }
      }
    }
    const auto size = g.units.Size();
    auto i = g.units.Claimed();
    if (i == size) {
      return;
    }
    for (auto run = g.units.RunOf(i); i < size; ++run) {
      for (const auto end = g.units.RunEnd(run); i < end; ++i) {
        if (!find(run, i)) {
          return;
        }
      }
    }
  } catch (...) {  // NOLINT: the scan of the unit reports what failed
    l.finder.reset();
  }
}

void CollectProjected(const ScanGlobalState& g, ScanLocalState& l,
                      uint64_t row) {
  if (row < l.projected_until) {
    return;
  }
  const auto& groups = g.segments[l.unit.seg].groups;
  const auto rg = groups.Of(row);
  auto group = RowGroupRows(groups, rg);
  const bool whole = group.begin == row;
  group.begin = row;
  const auto bytes =
    CollectRowGroup(l.ahead.projections, group, l.ahead_extents);
  if (l.projected_rgs == 0 && whole) {
    l.projected_rgs = std::clamp<uint64_t>(
      g.ahead_bytes / std::max<uint64_t>(bytes, 1), 1, kMaxAheadRowGroups);
  }
  l.projected_until = group.end;
}

void CollectProjectedAhead(const ScanGlobalState& g, ScanLocalState& l,
                           uint32_t rg, uint32_t end) {
  const auto& groups = g.segments[l.unit.seg].groups;
  const auto first = rg + 1;
  const auto declared = std::max(l.projected_rg, first);
  const auto ahead =
    std::min(std::max<uint64_t>(l.projected_rgs, 1), l.projected_run - 1);
  if (uint64_t{declared - first} * 4 > ahead) {
    return;
  }
  const auto stop =
    static_cast<uint32_t>(std::min<uint64_t>(end, first + ahead));
  for (auto next = declared; next < stop; ++next) {
    const auto group = RowGroupRows(groups, next);
    if (RowGroupLive(*g.client_context, l.ahead.checks, group.begin,
                     group.end)) {
      CollectRowGroup(l.ahead.projections, group, l.ahead_extents);
    }
  }
  l.projected_rg = std::max(l.projected_rg, stop);
}

}  // namespace

void PlanReadAhead(ScanGlobalState& g, duckdb::ClientContext& context) {
  const bool searched = g.shape == ScanShape::Stream;
  const bool filtered = searched || !g.col_filters.empty();
  std::vector<FieldRead> reads;
  reads.reserve(g.col_filters.size() + g.cs_projections.size());
  for (auto& filter : g.col_filters) {
    if (!filter.is_score && (!filter.optional || filter.is_dynamic)) {
      reads.emplace_back(filter.field, searched, &filter.extract_path,
                         &filter.type);
    }
  }
  for (auto& projection : g.cs_projections) {
    reads.emplace_back(projection.column_id, filtered, &projection.extract_path,
                       &projection.type);
  }
  SortByPlace(reads);
  for (const auto& read : reads) {
    const auto is_in = [&](std::span<const FieldRead> others) {
      return !others.empty() && read.IsIn(others.back());
    };
    if (is_in(g.ahead_fields) ||
        (read.is_returned && is_in(g.ahead_projections))) {
      continue;
    }
    (read.is_returned ? g.ahead_projections : g.ahead_fields).push_back(read);
  }
  g.ahead_projected =
    !g.Ordered() && absl::c_none_of(g.col_filters, [](const auto& filter) {
      return filter.is_dynamic;
    });
  g.ahead_bytes =
    std::clamp(kScanAhead / g.workers, kMinWorkerAhead, kMaxWorkerAhead);
  if (g.ahead_fields.empty()) {
    return;
  }
  if (g.shape == ScanShape::ColScan && !g.ahead_projections.empty() &&
      !g.Ordered() && !g.sampling.do_system_sample && !g.may_stop_early) {
    g.unit_matches = std::make_unique<std::atomic<UnitMatch>[]>(g.units.Size());
    const uint64_t most =
      g.workers * (g.ahead_projected ? g.ahead_bytes : kMinWorkerAhead);
    const uint64_t room =
      duckdb::BufferManager::GetBufferManager(context).GetMaxMemory() /
      duckdb::ManagedAsyncMemoryConfig::MAX_PENDING_MEMORY_LIMIT_DIVISOR;
    g.asked_most_kb = std::min(most, room) >> 10;
  }
  irs::ColFilterStateCache states;
  SegmentAhead ahead;
  std::vector<duckdb::FileRange> extents;
  uint64_t rg_bytes = 0;
  for (auto i = g.segment_order.begin();
       i != g.segment_order.end() && rg_bytes == 0; ++i) {
    const auto& groups = g.segments[*i].groups;
    OpenSegment(g, *i, ahead);
    const auto rgs = static_cast<uint32_t>(
      std::min<uint64_t>(groups.Count(), kSampleRowGroups));
    extents.clear();
    uint64_t bytes = 0;
    for (uint32_t rg = 0; rg != rgs; ++rg) {
      bytes += CollectRowGroup(ahead.fields, RowGroupRows(groups, rg), extents);
    }
    rg_bytes = bytes / rgs;
  }
  rg_bytes = std::max<uint64_t>(rg_bytes, 1);
  g.ahead_rgs = static_cast<uint32_t>(
    std::clamp<uint64_t>(kScanStart / rg_bytes, 1, kMaxAheadRowGroups));
  DeclareStarts(g, {states, ahead, context, extents});
}

void StartReadAhead(ScanGlobalState& g, ScanLocalState& l) {
  l.ahead_check = std::numeric_limits<uint64_t>::max();
  l.projected_until = std::numeric_limits<uint64_t>::max();
  const auto seg = l.unit.seg;
  if (const auto& rows = l.unit.rows; rows.begin != rows.end) {
    const auto rg = g.segments[seg].groups.Of(rows.begin);
    const bool is_new = l.ahead.seg != seg;
    if (is_new) {
      OpenSegment(g, seg, l.ahead);
      FindFields(g, seg, g.ahead_projections, l.ahead.projections);
      BuildRowGroupChecks(g, g.reader[seg], l.seg_cls.active, *g.client_context,
                          l.filter_states, l.ahead.checks);
    }
    if (is_new || rg < l.ahead_from || rg > l.ahead_rg) {
      l.ahead_live.clear();
      l.ahead_rg = rg;
      l.ahead_rgs = 0;
      l.projected_rg = rg + 1;
      l.projected_rgs = 0;
    }
    if (!g.ahead_projections.empty()) {
      l.projected_until = rows.begin;
    }
    MoveReadAhead(g, l, rows.begin);
  }
  if (g.Ordered() || g.ahead_fields.empty()) {
    return;
  }
  DeclareNext(
    g, {l.filter_states, l.declared, *g.client_context, l.ahead_extents});
}

void MoveReadAhead(ScanGlobalState& g, ScanLocalState& l, uint64_t row) {
  const auto& columns = g.reader[l.unit.seg].Base().Reader();
  const auto& groups = g.segments[l.unit.seg].groups;
  const auto rg = groups.Of(row);
  const auto end = AheadEnd(g, l);
  l.ahead_from = rg;
  l.ahead_live.erase(l.ahead_live.begin(),
                     absl::c_lower_bound(l.ahead_live, rg));
  l.ahead_rg = std::max(l.ahead_rg, rg);
  l.ahead_extents.clear();
  if (g.ahead_fields.empty()) {
    l.ahead_rg = std::max(l.ahead_rg, end);
  }
  while (l.ahead_rg < end &&
         (l.ahead_rgs == 0 || l.ahead_live.size() < l.ahead_rgs)) {
    const auto next = l.ahead_rg++;
    const auto group = RowGroupRows(groups, next);
    const auto kept = l.ahead_extents.size();
    const auto bytes = CollectRowGroup(l.ahead.fields, group, l.ahead_extents);
    if (Cached(columns, std::span{l.ahead_extents}.subspan(kept))) {
      l.ahead_extents.resize(kept);
    } else if (!RowGroupLive(*g.client_context, l.ahead.checks, group.begin,
                             group.end)) {
      l.ahead_extents.resize(kept);
      continue;
    }
    l.ahead_live.push_back(next);
    if (l.ahead_rgs == 0) {
      const auto budget =
        g.shape == ScanShape::Count ? kMaxUnitAhead : g.ahead_bytes;
      l.ahead_rgs = std::clamp<uint64_t>(budget / std::max<uint64_t>(bytes, 1),
                                         1, kMaxAheadRowGroups);
    }
  }
  const auto passed =
    l.produced_rows - std::exchange(l.ahead_produced, l.produced_rows);
  if (g.unit_matches || passed * kProjectedPass < g.rg_size) {
    l.projected_run = 0;
  } else if (!g.ahead_projections.empty()) {
    ++l.projected_run;
    CollectProjected(g, l, row);
    if (g.ahead_projected) {
      CollectProjectedAhead(g, l, rg, end);
    }
  }
  if (!l.ahead_extents.empty()) {
    columns.File()->Prefetch(l.ahead_extents);
  }
  l.ahead_check = l.ahead_rg >= end && g.ahead_projections.empty()
                    ? std::numeric_limits<uint64_t>::max()
                    : groups.End(rg);
}

void TakeMatch(ScanGlobalState& g, ColScanLocalState& l) {
  const auto match = g.unit_matches[l.batch].load(std::memory_order_acquire);
  if (!match.Known()) {
    return;
  }
  l.doc_cursor = match.row;
  if (l.doc_cursor == l.doc_end) {
    return;
  }
  const auto& groups = g.segments[l.unit.seg].groups;
  l.projected_until = groups.End(groups.Of(match.row));
  g.asked_kb.fetch_sub(match.asked_kb, std::memory_order_relaxed);
  FindAhead(g, l, [] { return false; });
}

void DeclareProjected(ScanGlobalState& g, ColScanLocalState& l, uint64_t row) {
  const auto& columns = g.reader[l.unit.seg].Base().Reader();
  l.ahead_extents.clear();
  CollectProjected(g, l, row);
  if (Cached(columns, l.ahead_extents)) {
    return;
  }
  if (!g.unit_matches) {
    columns.File()->Prefetch(l.ahead_extents);
    return;
  }
  const auto awaited = l.ahead_extents;
  columns.File()->Prefetch(l.ahead_extents);
  FindAhead(g, l, [&] { return !Cached(columns, awaited); });
}

}  // namespace sdb::connector
