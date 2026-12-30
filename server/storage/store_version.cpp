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

#include "server/storage/store_version.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <iterator>

#include "iresearch/formats/column/reader.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/statistics/hyperloglog.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/distinct_estimate.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/storage/row_position.hpp"

namespace sdb::search {
namespace {

constexpr auto kByMin = [](const auto& lhs, const auto& rhs) {
  return lhs.min < rhs.min;
};

uint64_t DistinctOfOverlapping(uint64_t terms, uint64_t docs, uint64_t sum) {
  const auto distinct = static_cast<double>(terms);
  const auto samples = static_cast<double>(docs);
  const auto most = static_cast<double>(sum);
  if (terms >= docs || irs::ExpectedDistinct(most, samples) <= distinct) {
    return sum;
  }
  return static_cast<uint64_t>(
    std::llround(irs::ValuesForDistinct(distinct, samples, most)));
}

bool Opened(const irs::SegmentView& segment) noexcept {
  return segment.Base().Opened();
}

enum class Bound : bool {
  Min,
  Max,
};

bool Attains(const duckdb::BaseStatistics& segment,
             const duckdb::BaseStatistics& table, Bound bound) {
  using duckdb::NumericStats;
  using duckdb::StringStats;
  switch (table.GetStatsType()) {
    case duckdb::StatisticsType::NUMERIC_STATS:
      if (bound == Bound::Min) {
        return NumericStats::HasMin(segment) && NumericStats::HasMin(table) &&
               duckdb::VisitPhysicalType(
                 table.GetType().InternalType(), [&]<typename T>() {
                   return duckdb::LessThanEquals::Operation(
                     NumericStats::GetMinUnsafe<T>(segment),
                     NumericStats::GetMinUnsafe<T>(table));
                 });
      }
      return NumericStats::HasMax(segment) && NumericStats::HasMax(table) &&
             duckdb::VisitPhysicalType(
               table.GetType().InternalType(), [&]<typename T>() {
                 return duckdb::GreaterThanEquals::Operation(
                   NumericStats::GetMaxUnsafe<T>(segment),
                   NumericStats::GetMaxUnsafe<T>(table));
               });
    case duckdb::StatisticsType::STRING_STATS:
      if (bound == Bound::Min) {
        return StringStats::HasMin(segment) && StringStats::HasMin(table) &&
               StringStats::Min(segment) <= StringStats::Min(table);
      }
      return StringStats::HasMax(segment) && StringStats::HasMax(table) &&
             StringStats::Max(segment) >= StringStats::Max(table);
    default:
      return false;
  }
}

uint64_t HeldRegisters(const duckdb::DistinctStatistics* segment,
                       const duckdb::DistinctStatistics& table) {
  static_assert(duckdb::HyperLogLog::M <= 64);
  uint64_t held = 0;
  if (!segment) {
    return held;
  }
  for (duckdb::idx_t i = 0; i != duckdb::HyperLogLog::M; ++i) {
    const auto max = table.log->GetRegister(i);
    if (max != 0 && segment->log->GetRegister(i) == max) {
      held |= uint64_t{1} << i;
    }
  }
  return held;
}

struct Held {
  bool min = false;
  bool max = false;
  bool sums_unknown = false;
  uint64_t registers = 0;
};

bool Any(const Held& held) noexcept {
  return held.min || held.max || held.sums_unknown || held.registers != 0;
}

Held HeldBy(const irs::ColumnReader& column,
            const duckdb::BaseStatistics& merged,
            const duckdb::DistinctStatistics* distinct) {
  return {
    .min = Attains(column.MergedStatistics(), merged, Bound::Min),
    .max = Attains(column.MergedStatistics(), merged, Bound::Max),
    .sums_unknown = !column.MergedStatistics().HasAdditiveStatistics(),
    .registers = distinct ? HeldRegisters(column.Distinct(), *distinct) : 0,
  };
}

void Release(Held& held, const duckdb::BaseStatistics& other,
             const duckdb::DistinctStatistics* other_distinct,
             const duckdb::BaseStatistics& merged,
             const duckdb::DistinctStatistics* distinct) {
  held.min = held.min && !Attains(other, merged, Bound::Min);
  held.max = held.max && !Attains(other, merged, Bound::Max);
  held.sums_unknown = held.sums_unknown && other.HasAdditiveStatistics();
  if (held.registers != 0) {
    held.registers &= ~HeldRegisters(other_distinct, *distinct);
  }
}

void MergeColumn(const irs::ColumnReader& column,
                 std::unique_ptr<duckdb::BaseStatistics>& merged,
                 std::unique_ptr<duckdb::DistinctStatistics>& distinct) {
  if (!merged) {
    merged = column.MergedStatistics().ToUnique();
  } else {
    merged->Merge(column.MergedStatistics());
  }
  if (const auto* segment = column.Distinct()) {
    if (!distinct) {
      distinct = segment->Copy();
    } else {
      distinct->Merge(*segment);
    }
  }
}

}  // namespace

PatchedRows::PatchedRows(Tick tick_p,
                         std::shared_ptr<const irs::DocumentMask> rows_p)
  : tick{tick_p}, first{rows_p->Min()}, last{rows_p->Max()} {
  if (rows_p->Count() > 2) {
    rows = std::move(rows_p);
  }
}

bool PatchedRows::Intersects(const irs::DocumentMask& docs,
                             irs::doc_id_t docs_first,
                             irs::doc_id_t docs_last) const noexcept {
  if (first > docs_last || docs_first > last) {
    return false;
  }
  if (rows) {
    return docs.Intersects(*rows);
  }
  return docs.Contains(first) || docs.Contains(last);
}

std::shared_ptr<const irs::DocumentMask> PatchedRows::Rows() const {
  if (rows) {
    return rows;
  }
  irs::DocumentMaskBuilder built;
  built.Add(first);
  built.Add(last);
  return std::make_shared<const irs::DocumentMask>(
    std::move(built).Finish(irs::DocumentMaskBuilder::kCanonical));
}

std::shared_ptr<const RowRuns> OneRun(uint64_t place) {
  return std::make_shared<const RowRuns>(1, RowRun{.place = place});
}

StoreVersion::StoreVersion(const StoreVersion& other)
  : entries{other.entries},
    moved{other.moved},
    layout{other.layout},
    manifest{other.manifest},
    tick{other.tick},
    written{other.written},
    arranged{other.arranged},
    memory_end{other.memory_end},
    first_place{other.first_place},
    insertion_order{other.insertion_order} {}

void StoreVersion::SealView() {
  _views.clear();
  _views.reserve(entries.size());
  for (const auto& entry : entries) {
    _views.push_back(entry->View());
  }
  Count();
}

void StoreVersion::Seal(const StoreVersion* prev) {
  SealView();
  if (prev && !prev->entries.empty()) {
    UpdateStats(*prev);
  }
}

void StoreVersion::Count() noexcept {
  _docs = 0;
  _live = 0;
  _patched = 0;
  for (const auto& view : _views) {
    _docs += view.Docs();
    _live += view.LiveDocs();
    _patched += view.PatchedDocs();
  }
}

void StoreVersion::UpdateStats(const StoreVersion& prev) {
  SDB_ASSERT(prev._views.size() == prev.entries.size());
  irs::TrackedFlatHashMap<uint64_t, size_t> before;
  before.reserve(prev.entries.size());
  for (size_t i = 0; i != prev.entries.size(); ++i) {
    before.emplace(prev.entries[i]->Id(), i);
  }
  struct Patched {
    irs::SegmentView old_view;
    irs::SegmentView new_view;
  };
  irs::TrackedVector<irs::SegmentView> added;
  irs::TrackedVector<Patched> patched;
  for (size_t i = 0; i != entries.size(); ++i) {
    const auto it = before.find(entries[i]->Id());
    if (it == before.end()) {
      added.push_back(_views[i]);
    } else {
      if (prev.entries[it->second]->patches != entries[i]->patches) {
        patched.push_back(
          {.old_view = prev._views[it->second], .new_view = _views[i]});
      }
      before.erase(it);
    }
  }
  if (before.size() == prev.entries.size() || !absl::c_all_of(added, Opened) ||
      !absl::c_all_of(
        patched, [](const Patched& view) { return Opened(view.new_view); })) {
    return;
  }
  irs::TrackedVector<irs::SegmentView> removed;
  removed.reserve(before.size());
  for (const auto& [id, i] : before) {
    removed.push_back(prev._views[i]);
  }
  if (prev._terms.Done()) {
    _terms.Get([&] {
      const auto& prev_terms = prev.LoadedTerms();
      if (added.empty() && removed.empty()) {
        return prev_terms;
      }
      Terms terms;
      terms.reserve(prev_terms->size());
      for (const auto& [key, stats] : *prev_terms) {
        terms.try_emplace(key, TermStats{.segments = stats.segments});
      }
      for (const auto& segment : removed) {
        RemoveTerms(terms, segment);
      }
      for (const auto& segment : added) {
        AddTerms(terms, segment, /*keep_sorted=*/true);
      }
      PublishTerms(terms);
      return std::make_shared<const Terms>(std::move(terms));
    });
  }
  if (const auto* prev_columns = prev._columns.TryGet()) {
    _columns.Get([&] {
      Columns columns;
      columns.reserve(prev_columns->size());
      for (const auto& [field, column] : *prev_columns) {
        columns.try_emplace(
          field,
          ColumnStatsEntry{
            .merged = column.merged->ToUnique(),
            .distinct = column.distinct ? column.distinct->Copy() : nullptr,
            .docs = column.docs,
          });
      }
      for (const auto& segment : removed) {
        RemoveColumns(columns, segment);
      }
      for (const auto& segment : added) {
        AddColumns(columns, segment);
      }
      std::vector<ReplacedColumn> replaced;
      for (const auto& [old_view, new_view] : patched) {
        RemoveColumns(columns, old_view);
        AddColumns(columns, new_view);
        if (const auto* patches = new_view.Patches()) {
          for (const auto& [field, patch] : patches->Fields()) {
            const auto* before = old_view.Column(field);
            if (before && patch->Count() == new_view.Docs()) {
              replaced.push_back({before, new_view.Column(field)});
            }
          }
        }
      }
      RecomputeLost(columns, added, removed, replaced);
      PublishColumns(columns);
      return columns;
    });
  }
}

void StoreVersion::RecomputeLost(
  Columns& columns, std::span<const irs::SegmentView> added,
  std::span<const irs::SegmentView> removed,
  std::span<const ReplacedColumn> replaced) const {
  struct Lost {
    irs::field_id field;
    ColumnStatsEntry* stats;
    Held held;
    std::unique_ptr<duckdb::BaseStatistics> merged;
    std::unique_ptr<duckdb::DistinctStatistics> distinct;
    uint64_t count = 0;
  };
  irs::TrackedVector<Lost> lost;
  irs::containers::FlatHashMap<irs::field_id, size_t> lost_at;
  const auto lose = [&](const irs::ColumnReader& column,
                        ColumnStatsEntry& stats,
                        const irs::ColumnReader* after) {
    const auto field = column.Id();
    auto held = HeldBy(column, *stats.merged, stats.distinct.get());
    if (after) {
      Release(held, after->MergedStatistics(), after->Distinct(), *stats.merged,
              stats.distinct.get());
    }
    for (const auto& kept : added) {
      if (const auto* same = kept.Column(field)) {
        Release(held, same->MergedStatistics(), same->Distinct(), *stats.merged,
                stats.distinct.get());
      }
    }
    if (!Any(held)) {
      return;
    }
    const auto [at, fresh] = lost_at.try_emplace(field, lost.size());
    if (fresh) {
      lost.push_back({.field = field, .stats = &stats, .held = held});
      return;
    }
    auto& entry = lost[at->second].held;
    entry.min = entry.min || held.min;
    entry.max = entry.max || held.max;
    entry.sums_unknown = entry.sums_unknown || held.sums_unknown;
    entry.registers |= held.registers;
  };
  for (const auto& segment : removed) {
    for (const auto* column : segment.Columns()) {
      const auto it = columns.find(column->Id());
      if (it == columns.end()) {
        continue;
      }
      if (it->second.docs == 0) {
        columns.erase(it);
        continue;
      }
      lose(*column, it->second, nullptr);
    }
  }
  for (const auto& [before, after] : replaced) {
    const auto it = columns.find(before->Id());
    SDB_ASSERT(it != columns.end());
    lose(*before, it->second, after);
  }
  auto pending = lost.size();
  for (size_t i = 0; pending != 0 && i != _views.size(); ++i) {
    for (auto& entry : lost) {
      const auto* column =
        Any(entry.held) ? _views[i].Column(entry.field) : nullptr;
      if (!column) {
        continue;
      }
      MergeColumn(*column, entry.merged, entry.distinct);
      if (!std::has_single_bit(++entry.count)) {
        continue;
      }
      Release(entry.held, *entry.merged, entry.distinct.get(),
              *entry.stats->merged, entry.stats->distinct.get());
      if (!Any(entry.held)) {
        --pending;
      }
    }
  }
  for (auto& entry : lost) {
    if (Any(entry.held)) {
      entry.stats->merged = std::move(entry.merged);
      entry.stats->distinct = std::move(entry.distinct);
    }
  }
}

void StoreVersion::Open() const {
  if (absl::c_all_of(_views, Opened)) {
    return;
  }
  irs::ParallelFor(irs::IoWorkers(), _views.size(),
                   [&](size_t i) { _views[i].Base().Reader(); });
}

StoreVersion::Columns StoreVersion::BuildColumns() const {
  Open();
  Columns columns;
  for (const auto& view : _views) {
    AddColumns(columns, view);
  }
  PublishColumns(columns);
  return columns;
}

StoreVersion::Terms StoreVersion::BuildTerms() const {
  Open();
  Terms terms;
  for (const auto& view : _views) {
    AddTerms(terms, view, /*keep_sorted=*/false);
  }
  for (auto& [key, stats] : terms) {
    absl::c_stable_sort(stats.segments, kByMin);
  }
  PublishTerms(terms);
  return terms;
}

const StoreVersion::Columns& StoreVersion::LoadedColumns() const {
  return _columns.Get([&] { return BuildColumns(); });
}

const std::shared_ptr<const StoreVersion::Terms>& StoreVersion::LoadedTerms()
  const {
  return _terms.Get(
    [&] { return std::make_shared<const Terms>(BuildTerms()); });
}

void StoreVersion::LoadStats() const {
  LoadedColumns();
  LoadedTerms();
}

void StoreVersion::AddTerms(Terms& terms, const irs::SegmentView& segment,
                            bool keep_sorted) {
  for (const auto id : segment.FieldIds()) {
    for (const auto* field : segment.Fields(id)) {
      if (field->size() == 0) {
        continue;
      }
      auto& segments = terms[std::pair{id, field->meta().dict}].segments;
      const SegmentTerms added{
        .field = field,
        .min = field->min(),
        .max = field->max(),
        .terms = field->size(),
        .docs = field->docs_count(),
      };
      if (keep_sorted) {
        segments.insert(absl::c_upper_bound(segments, added, kByMin), added);
      } else {
        segments.push_back(added);
      }
    }
  }
}

void StoreVersion::RemoveTerms(Terms& terms, const irs::SegmentView& segment) {
  for (const auto id : segment.FieldIds()) {
    for (const auto* field : segment.Fields(id)) {
      if (field->size() == 0) {
        continue;
      }
      const auto it = terms.find(std::pair{id, field->meta().dict});
      SDB_ASSERT(it != terms.end());
      auto& segments = it->second.segments;
      std::erase_if(segments, [&](const SegmentTerms& stats) {
        return stats.field == field;
      });
      if (segments.empty()) {
        terms.erase(it);
      }
    }
  }
}

void StoreVersion::AddColumns(Columns& columns,
                              const irs::SegmentView& segment) {
  for (const auto* column : segment.Columns()) {
    auto& stats = columns[column->Id()];
    MergeColumn(*column, stats.merged, stats.distinct);
    stats.docs += segment.Docs();
  }
}

void StoreVersion::RemoveColumns(Columns& columns,
                                 const irs::SegmentView& segment) {
  for (const auto* column : segment.Columns()) {
    const auto it = columns.find(column->Id());
    SDB_ASSERT(it != columns.end() && it->second.docs >= segment.Docs());
    auto& stats = it->second;
    stats.docs -= segment.Docs();
    stats.merged->SubtractAdditiveStatistics(column->MergedStatistics());
    if (const auto* distinct = column->Distinct()) {
      SDB_ASSERT(stats.distinct);
      stats.distinct->SubtractCounts(*distinct);
    }
  }
}

void StoreVersion::PublishColumns(Columns& columns) const {
  for (auto& [field, column] : columns) {
    column.published = column.merged->ToUnique();
    if (column.docs < _docs) {
      column.published->SetHasNull();
    }
    if (column.distinct) {
      column.published->SetDistinctCount(
        std::min<uint64_t>(column.distinct->GetCount(), _live));
    }
  }
}

void StoreVersion::PublishTerms(Terms& terms) {
  for (auto& [key, stats] : terms) {
    const auto& segments = stats.segments;
    SDB_ASSERT(!segments.empty());
    auto& range = stats.range;
    range = {.min = segments.front().min, .max = segments.front().max};
    const SegmentTerms* largest = nullptr;
    uint64_t sum = 0;
    for (const auto& segment : segments) {
      if (largest && segment.min > range.max) {
        range.distinct +=
          DistinctOfOverlapping(largest->terms, largest->docs, sum);
        largest = nullptr;
        sum = 0;
      }
      range.docs += segment.docs;
      range.max = std::max(range.max, segment.max);
      if (!largest || segment.terms > largest->terms) {
        largest = &segment;
      }
      sum += segment.terms;
    }
    range.distinct += DistinctOfOverlapping(largest->terms, largest->docs, sum);
  }
}

const duckdb::BaseStatistics* StoreVersion::ColumnStats(
  irs::field_id field) const {
  const auto& columns = LoadedColumns();
  const auto it = columns.find(field);
  return it == columns.end() ? nullptr : it->second.published.get();
}

const FieldTermRange* StoreVersion::TermRange(irs::field_id field,
                                              irs::DictRef dict) const {
  const auto& terms = *LoadedTerms();
  const auto it = terms.find(std::pair{field, dict});
  return it == terms.end() ? nullptr : &it->second.range;
}

void RowPlaces::Find(uint64_t address) noexcept {
  const auto index = connector::RowPositionIndex(address);
  const auto& runs = *_version.entries[index]->runs;
  const auto next = absl::c_upper_bound(
    runs, connector::RowPositionDoc(address),
    [](uint64_t row, const RowRun& run) { return row < run.row; });
  SDB_ASSERT(next != runs.begin());
  const auto& run = *std::prev(next);
  _begin = connector::MakeRowPosition(index, static_cast<uint32_t>(run.row));
  _end = next != runs.end()
           ? connector::MakeRowPosition(index, static_cast<uint32_t>(next->row))
           : connector::MakeRowPosition(index + 1, 0);
  _shift = run.place - _version.first_place - _begin;
}

}  // namespace sdb::search
