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

#include "iresearch/index/group_keys.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iresearch/common/page_residency.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/execution/aggregate_hashtable.hpp>
#include <iresearch/optimizer/statistics_propagator.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/storage/statistics/base_statistics.hpp>
#include <iresearch/storage/statistics/numeric_stats.hpp>
#include <iresearch/storage/statistics/string_stats.hpp>
#include <limits>

#include "iresearch/formats/column/covering_blocks.hpp"
#include "iresearch/utils/bit_utils.hpp"

namespace irs {
namespace {

using duckdb::NumericStats;
using duckdb::StringStats;
using Groups = GroupKeys::Groups;

bool OneValue(const duckdb::BaseStatistics& stats) {
  duckdb::Value value;
  return duckdb::StatisticsPropagator::TryInferConstantBounds(stats, value);
}

bool SeveralValues(const duckdb::BaseStatistics& stats) {
  switch (stats.GetStatsType()) {
    case duckdb::StatisticsType::NUMERIC_STATS:
      return NumericStats::HasMinMax(stats) && !NumericStats::IsConstant(stats);
    case duckdb::StatisticsType::STRING_STATS:
      return StringStats::HasMinMax(stats) &&
             StringStats::Min(stats) != StringStats::Max(stats);
    default:
      return false;
  }
}

Groups GroupsOf(const duckdb::BaseStatistics& stats) {
  if (stats.CanHaveNoNull() && SeveralValues(stats)) {
    return Groups::Several;
  }
  return OneValue(stats) ? Groups::One : Groups::Unknown;
}

}  // namespace

Groups GroupKeys::In(const SegmentView& segment, const SummaryScope& scope) {
  auto groups = Groups::One;
  for (const auto& key : scope.keys) {
    const auto of_key = GroupsOf(segment.Column(key.field)->MergedStatistics());
    if (of_key == Groups::Several && scope.expressions.empty()) {
      return Groups::Several;
    }
    if (of_key != Groups::One) {
      groups = Groups::Unknown;
    }
  }
  return groups;
}

struct GroupKeys::KeyScan {
  std::vector<ColumnReader::ScanState> scans;
  std::vector<std::unique_ptr<ColumnReader::PointReader>> points;
  duckdb::DataChunk keys;
};

GroupKeys::GroupKeys(const SegmentView& segment, const SummaryScope& scope,
                     ReadContext& ctx, duckdb::ClientContext& context,
                     KeyAttempts& attempts, uint64_t rows_before,
                     SummaryCounts* counts)
  : _segment{segment},
    _scope{scope},
    _ctx{ctx},
    _context{context},
    _attempts{attempts},
    _rows_before{rows_before},
    _counts{counts},
    _blocks(scope.keys.size()) {
  for (const auto& key : scope.keys) {
    _columns.push_back(segment.Column(key.field));
    _comparable &= duckdb::IsRunKey(key.type.InternalType());
  }
}

GroupKeys::~GroupKeys() = default;

Groups GroupKeys::Compare(uint64_t begin, uint64_t end) {
  uint64_t first = 0;
  bool one_group = true;
  _known_end = std::numeric_limits<uint64_t>::max();
  _changes = false;
  for (size_t i = 0; i != _columns.size(); ++i) {
    auto& [window, groups] = _blocks[i];
    if (begin < window.begin || begin >= window.end) {
      window = _columns[i]->Locate(begin, window);
      groups = GroupsOf(_columns[i]->DataBlocks()[window.block].statistics);
    }
    first = std::max(first, window.begin);
    _known_end = std::min(_known_end, window.end);
    one_group &= groups == Groups::One;
    _changes |=
      groups == Groups::Several && begin <= window.begin && window.end <= end;
  }
  if (one_group && end <= _known_end) {
    return Groups::One;
  }
  const bool one_vector =
    std::max(end, _known_end) - first <= STANDARD_VECTOR_SIZE;
  return one_vector || (_changes && _scope.expressions.empty())
           ? Groups::Several
           : Groups::Unknown;
}

Groups GroupKeys::Look(uint64_t begin, uint64_t end,
                       const duckdb::FileRange& block, bool entered,
                       KeyAttempts::Wait& wait) {
  const auto paused = [&](const KeyAttempts::Wait& attempt, uint64_t until) {
    if (Pays(attempt, until, block)) {
      return false;
    }
    _known_end = attempt.next - _rows_before - (until - begin);
    return true;
  };
  const auto until = std::max(end, _known_end);
  const auto known =
    end <= _known_end ? _proofs.find(_known_end) : _proofs.end();
  auto proof = Proof::None;
  if (known != _proofs.end()) {
    proof = known->second;
  } else if (paused(_attempts.proofs, until)) {
    return Groups::Several;
  } else {
    proof = Prove(begin, end);
    _attempts.proofs.Fail(_rows_before + until, until - begin);
    if (until == _known_end) {
      _proofs.emplace(_known_end, proof);
    }
  }
  if (proof == Proof::None || (proof == Proof::Rows && _changes)) {
    return Groups::Several;
  }
  if (proof == Proof::Rows) {
    if (!entered && !InMemory(begin, end)) {
      return Groups::Unknown;
    }
    const auto unread = FirstUnread(begin, end);
    if (unread != end &&
        paused(wait, std::max(end, unread + STANDARD_VECTOR_SIZE))) {
      return Groups::Several;
    }
    if (!OneRun(begin, end, wait)) {
      _known_end = end;
      return Groups::Several;
    }
  }
  return Groups::One;
}

bool GroupKeys::Pays(const KeyAttempts::Wait& wait, uint64_t end,
                     const duckdb::FileRange& block) const {
  if (_rows_before + end >= wait.next) {
    return true;
  }
  const auto* file = _ctx.File();
  return file && block.size != 0 && !file->IsResident(block.offset, block.size);
}

GroupKeys::Proof GroupKeys::Prove(uint64_t begin, uint64_t end) const {
  std::vector<duckdb::BaseStatistics> stats;
  stats.reserve(_columns.size() + _scope.expressions.size());
  bool small = _comparable;
  for (const auto* column : _columns) {
    const CoveringBlocks blocks{column, begin, end};
    small &= absl::c_all_of(blocks.Blocks(), [](const auto& block) {
      return block.byte_size <= duckdb::PageResidency::PAGE_SIZE;
    });
    blocks.MergeOthers(stats.emplace_back(blocks.FirstStatistics().Copy()));
  }
  if (absl::c_all_of(stats, OneValue)) {
    return Proof::Statistics;
  }
  for (const auto& expression : _scope.expressions) {
    auto derived = duckdb::ExpressionFilter::TryGetExpressionStatistics(
      _context, *expression, stats);
    stats.push_back(derived ? std::move(*derived)
                            : duckdb::BaseStatistics::CreateUnknown(
                                expression->GetReturnType()));
  }
  if (absl::c_all_of(_scope.groups,
                     [&](size_t group) { return OneValue(stats[group]); })) {
    return Proof::Statistics;
  }
  return small ? Proof::Rows : Proof::None;
}

bool GroupKeys::InMemory(uint64_t begin, uint64_t end) const {
  if (FirstUnread(begin, end) == end) {
    return true;
  }
  std::vector<duckdb::FileRange> ranges;
  for (const auto* column : _columns) {
    column->CollectBlocks(begin, end - 1, ranges);
  }
  const auto* file = _ctx.File();
  return file && absl::c_all_of(ranges, [&](const auto& range) {
           return file->IsResident(range.offset, range.size);
         });
}

uint64_t GroupKeys::FirstUnread(uint64_t begin, uint64_t end) const {
  while (begin < end) {
    const auto* window = Find(begin);
    if (!window) {
      return begin;
    }
    begin = window->end;
  }
  return end;
}

const GroupKeys::Window* GroupKeys::Find(uint64_t row) const {
  const auto next = _windows.upper_bound(row);
  if (next == _windows.begin()) {
    return nullptr;
  }
  const auto& window = std::prev(next)->second;
  return row < window.end ? &window : nullptr;
}

bool GroupKeys::OneRun(uint64_t begin, uint64_t end, KeyAttempts::Wait& wait) {
  if (end - FirstUnread(begin, end) > STANDARD_VECTOR_SIZE &&
      !SameEnds(begin, end)) {
    wait.Fail(_rows_before + end, STANDARD_VECTOR_SIZE);
    return false;
  }
  uint64_t read = 0;
  const Window* before = nullptr;
  for (auto row = begin; row < end; row = before->end) {
    const auto* window = Find(row);
    if (!window) {
      window = &ReadAround(row);
      read += window->end - window->begin;
    }
    const bool joined =
      !before || absl::c_equal(before->last, window->first,
                               duckdb::Value::NotDistinctFrom);
    if (!joined || window->NextStart(row) < std::min(end, window->end)) {
      if (read != 0) {
        wait.Fail(_rows_before + window->end, read);
      }
      return false;
    }
    before = window;
  }
  return true;
}

bool GroupKeys::SameEnds(uint64_t begin, uint64_t end) {
  auto& [scans, points, keys] = Scan();
  keys.Reset();
  keys.SetChildCardinality(2);
  if (_counts) {
    _counts->keys += 2;
  }
  for (size_t i = 0; i != _columns.size(); ++i) {
    points[i]->FetchRow(begin, keys.data[i], 0);
    points[i]->FetchRow(end - 1, keys.data[i], 1);
    if (!duckdb::Value::NotDistinctFrom(keys.GetValue(i, 0),
                                        keys.GetValue(i, 1))) {
      return false;
    }
  }
  return true;
}

uint64_t GroupKeys::Window::NextStart(uint64_t row) const noexcept {
  const auto from = row - begin + 1;
  if (from >= end - begin) {
    return end;
  }
  return std::min(end, begin + NextSetBit(starts.data(), from, kWords));
}

GroupKeys::KeyScan& GroupKeys::Scan() {
  if (!_scan) {
    _scan = std::make_unique<KeyScan>();
    std::vector<duckdb::LogicalType> types;
    for (const auto* column : _columns) {
      _scan->scans.push_back(column->InitScan(_ctx));
      _scan->points.push_back(std::make_unique<ColumnReader::PointReader>(
        _segment.Base().Reader(), *column));
      types.push_back(column->Type());
    }
    _scan->keys.Initialize(duckdb::Allocator::DefaultAllocator(), types);
  }
  return *_scan;
}

const GroupKeys::Window& GroupKeys::ReadAround(uint64_t row) {
  auto& [scans, points, keys] = Scan();
  uint64_t first = 0;
  auto limit = std::numeric_limits<uint64_t>::max();
  for (size_t i = 0; i != _columns.size(); ++i) {
    const auto block = _columns[i]->Locate(row, _blocks[i].window);
    first = std::max(first, block.begin);
    limit = std::min(limit, block.end);
  }
  const auto begin = row - (row - first) % STANDARD_VECTOR_SIZE;
  const auto count = std::min<uint64_t>(STANDARD_VECTOR_SIZE, limit - begin);
  keys.Reset();
  for (size_t i = 0; i != _columns.size(); ++i) {
    const auto& column = *_columns[i];
    if (column.GatherCursor(scans[i]) > begin) {
      scans[i] = column.InitScan(_ctx);
    }
    column.Skip(scans[i], begin - column.GatherCursor(scans[i]));
    column.Scan(scans[i], keys.data[i], count);
  }
  keys.SetChildCardinality(count);
  auto& window = _windows[begin];
  window.begin = begin;
  window.end = begin + count;
  if (duckdb::MarkRunStarts(keys, window.starts.data()) == count) {
    window.starts.fill(~uint64_t{0});
  }
  for (size_t i = 0; i != _columns.size(); ++i) {
    window.first.push_back(keys.GetValue(i, 0));
    window.last.push_back(keys.GetValue(i, count - 1));
  }
  if (_counts) {
    _counts->keys += count;
  }
  return window;
}

}  // namespace irs
