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
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/utils/debug/assert.hpp"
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

struct AheadScratch {
  irs::ColFilterStateCache& states;
  irs::ColFilterClassification& cls;
  RowGroupChecks& checks;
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

uint64_t CollectRowGroup(const irs::SegmentReader& col_reader,
                         std::span<const irs::field_id> fields, UnitRows group,
                         std::vector<duckdb::FileRange>& extents) {
  const auto from = extents.size();
  for (const auto field : fields) {
    if (const auto* column = col_reader.Column(field)) {
      column->CollectBlocks(group.begin, group.end - 1, extents);
    }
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

uint64_t BytesInMemory(const irs::SegmentReader& col_reader,
                       std::span<const duckdb::FileRange> extents) {
  uint64_t bytes = 0;
  for (const auto& extent : extents) {
    bytes += col_reader.File()->IsResident(extent.offset, 1) ? extent.size : 0;
  }
  return bytes;
}

void DeclareUnits(ScanGlobalState& g, const AheadScratch& scratch,
                  uint32_t begin, uint32_t end, uint64_t budget) {
  auto& extents = scratch.extents;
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
    bool classified = g.col_filters.empty() && !g.pushed_filters;
    bool dead = false;
    scratch.checks.Clear();
    extents.clear();
    for (; i < run_end && budget != 0 && !dead; ++i) {
      const auto unit = g.units.At(run, i);
      for (auto rg = unit.rg_begin; rg != unit.rg_end && budget != 0; ++rg) {
        --budget;
        const auto kept = extents.size();
        const auto group = RowGroupRows(groups, rg);
        CollectRowGroup(columns, g.ahead_fields, group, extents);
        if (Cached(columns, std::span{extents}.subspan(kept))) {
          extents.resize(kept);
          continue;
        }
        if (!classified) {
          ClassifySegmentColFilters(sub, g, g.col_filters, scratch.states,
                                    scratch.cls);
          if (scratch.cls.segment_dead) {
            dead = true;
            break;
          }
          BuildRowGroupChecks(g, sub, scratch.cls.active, scratch.context,
                              scratch.states, scratch.checks);
          classified = true;
        }
        if (!RowGroupLive(scratch.context, scratch.checks, group.begin,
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

void CollectProjected(const ScanGlobalState& g, ScanLocalState& l,
                      const irs::SegmentReader& col_reader, uint64_t row) {
  if (row < l.projected_until) {
    return;
  }
  const auto& groups = g.segments[l.unit.seg].groups;
  const auto rg = groups.Of(row);
  auto group = RowGroupRows(groups, rg);
  const bool whole = group.begin == row;
  group.begin = row;
  const auto bytes =
    CollectRowGroup(col_reader, g.ahead_projections, group, l.ahead_extents);
  if (l.projected_rgs == 0 && whole) {
    l.projected_rgs = std::clamp<uint64_t>(
      g.ahead_bytes / std::max<uint64_t>(bytes, 1), 1, kMaxAheadRowGroups);
  }
  l.projected_until = group.end;
}

void CollectProjectedAhead(const ScanGlobalState& g, ScanLocalState& l,
                           const irs::SegmentReader& col_reader, uint32_t rg,
                           uint32_t end) {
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
    if (RowGroupLive(*g.client_context, l.ahead_checks, group.begin,
                     group.end)) {
      CollectRowGroup(col_reader, g.ahead_projections, group, l.ahead_extents);
    }
  }
  l.projected_rg = std::max(l.projected_rg, stop);
}

}  // namespace

void ListReadFields(ScanGlobalState& g) {
  const auto add = [&](irs::field_id field) {
    if (!absl::c_linear_search(g.read_fields, field)) {
      g.read_fields.push_back(field);
    }
  };
  for (const auto& filter : g.col_filters) {
    if (!filter.is_score && (!filter.optional || filter.is_dynamic)) {
      add(filter.field);
    }
  }
  g.filter_fields = g.read_fields.size();
  for (const auto& projection : g.cs_projections) {
    add(static_cast<irs::field_id>(projection.column_id));
  }
}

bool SomethingIsInMemory(const ScanGlobalState& g) {
  constexpr uint32_t kMostAsked = 16;
  const auto asked = std::min(g.units.Size(), kMostAsked);
  std::vector<duckdb::FileRange> blocks;
  for (uint32_t i = 0; i != asked; ++i) {
    const auto at = static_cast<uint32_t>((2 * uint64_t{i} + 1) *
                                          g.units.Size() / (2 * asked));
    const auto unit = g.units.At(g.units.RunOf(at), at);
    const auto& columns = g.reader[unit.seg].Base().Reader();
    const auto* const file = columns.File();
    if (!file || !file->IsPaged()) {
      continue;
    }
    blocks.clear();
    const auto row = unit.rows.begin;
    CollectRowGroup(columns, g.read_fields, {.begin = row, .end = row + 1},
                    blocks);
    if (BytesInMemory(columns, blocks) != 0) {
      return true;
    }
  }
  return false;
}

bool MostlyInMemory(const ScanGlobalState& g, ScanLocalState& l) {
  const auto& columns = g.reader[l.unit.seg].Base().Reader();
  const auto* const file = columns.File();
  if (!file || !file->IsPaged()) {
    return true;
  }
  auto& blocks = l.ahead_extents;
  blocks.clear();
  const auto bytes =
    CollectRowGroup(columns, g.read_fields, l.unit.rows, blocks);
  return 2 * BytesInMemory(columns, blocks) >= bytes;
}

void PlanReadAhead(ScanGlobalState& g, duckdb::ClientContext& context) {
  const std::span<const irs::field_id> fields{g.read_fields};
  const auto first = g.shape == ScanShape::Stream ? 0
                     : g.col_filters.empty()      ? fields.size()
                                                  : g.filter_fields;
  g.ahead_fields = fields.first(first);
  g.ahead_projections = fields.subspan(first);
  g.ahead_projected =
    !g.Ordered() && absl::c_none_of(g.col_filters, [](const auto& filter) {
      return filter.is_dynamic;
    });
  g.ahead_bytes =
    std::clamp(kScanAhead / g.workers, kMinWorkerAhead, kMaxWorkerAhead);
  if (g.ahead_fields.empty()) {
    return;
  }
  irs::ColFilterStateCache states;
  irs::ColFilterClassification cls;
  RowGroupChecks checks;
  std::vector<duckdb::FileRange> extents;
  uint64_t rg_bytes = 0;
  for (auto i = g.segment_order.begin();
       i != g.segment_order.end() && rg_bytes == 0; ++i) {
    const auto& groups = g.segments[*i].groups;
    const auto& columns = g.reader[*i].Base().Reader();
    const auto rgs = static_cast<uint32_t>(
      std::min<uint64_t>(groups.Count(), kSampleRowGroups));
    extents.clear();
    uint64_t bytes = 0;
    for (uint32_t rg = 0; rg != rgs; ++rg) {
      bytes += CollectRowGroup(columns, g.ahead_fields,
                               RowGroupRows(groups, rg), extents);
    }
    rg_bytes = bytes / rgs;
  }
  rg_bytes = std::max<uint64_t>(rg_bytes, 1);
  g.ahead_rgs = static_cast<uint32_t>(
    std::clamp<uint64_t>(kScanStart / rg_bytes, 1, kMaxAheadRowGroups));
  const AheadScratch scratch{states, cls, checks, context, extents};
  DeclareStarts(g, scratch);
}

void StartReadAhead(ScanGlobalState& g, ScanLocalState& l) {
  l.ahead_check = std::numeric_limits<uint64_t>::max();
  l.projected_until = std::numeric_limits<uint64_t>::max();
  const auto seg = l.unit.seg;
  if (const auto& rows = l.unit.rows; rows.begin != rows.end) {
    const auto rg = g.segments[seg].groups.Of(rows.begin);
    if (l.ahead_seg != seg || rg < l.ahead_from || rg > l.ahead_rg) {
      l.ahead_seg = seg;
      l.ahead_checks.Clear();
      BuildRowGroupChecks(g, g.reader[seg], l.seg_cls.active, *g.client_context,
                          l.filter_states, l.ahead_checks);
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
  const AheadScratch scratch{l.filter_states, l.ahead_cls, l.declare_checks,
                             *g.client_context, l.ahead_extents};
  DeclareNext(g, scratch);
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
    const auto bytes =
      CollectRowGroup(columns, g.ahead_fields, group, l.ahead_extents);
    if (Cached(columns, std::span{l.ahead_extents}.subspan(kept))) {
      l.ahead_extents.resize(kept);
    } else if (!RowGroupLive(*g.client_context, l.ahead_checks, group.begin,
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
  if (passed * kProjectedPass < g.rg_size) {
    l.projected_run = 0;
  } else if (!g.ahead_projections.empty()) {
    ++l.projected_run;
    CollectProjected(g, l, columns, row);
    if (g.ahead_projected) {
      CollectProjectedAhead(g, l, columns, rg, end);
    }
  }
  if (!l.ahead_extents.empty()) {
    columns.File()->Prefetch(l.ahead_extents);
  }
  l.ahead_check = l.ahead_rg >= end && g.ahead_projections.empty()
                    ? std::numeric_limits<uint64_t>::max()
                    : groups.End(rg);
}

void DeclareProjected(const ScanGlobalState& g, ScanLocalState& l,
                      uint64_t row) {
  const auto& columns = g.reader[l.unit.seg].Base().Reader();
  l.ahead_extents.clear();
  CollectProjected(g, l, columns, row);
  if (!l.ahead_extents.empty()) {
    columns.File()->Prefetch(l.ahead_extents);
  }
}

}  // namespace sdb::connector
