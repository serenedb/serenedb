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
#include <iresearch/execution/group_runs.hpp>
#include <iresearch/optimizer/statistics_propagator.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/storage/statistics/base_statistics.hpp>
#include <iresearch/storage/statistics/numeric_stats.hpp>
#include <iresearch/storage/statistics/string_stats.hpp>
#include <limits>

#include "iresearch/formats/column/covering_blocks.hpp"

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
  duckdb::GroupRuns runs;
  std::vector<duckdb::Value> last;
};

GroupKeys::GroupKeys(const SegmentView& segment, const SummaryWork& work,
                     uint64_t rows_before, ReadContext& ctx,
                     duckdb::ClientContext& context)
  : _segment{segment},
    _scope{work.scope},
    _counts{work.counts},
    _rows_before{rows_before},
    _ctx{ctx},
    _context{context},
    _blocks(_scope.keys.size()) {
  for (const auto& key : _scope.keys) {
    _columns.push_back(segment.Column(key.field));
  }
}

GroupKeys::~GroupKeys() = default;

void GroupKeys::BeginUnit(uint64_t begin) {
  _starts.erase(_starts.begin(), absl::c_lower_bound(_starts, begin));
  _read_begin = std::max(_read_begin, begin);
}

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
      _proved.reset();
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
                       const ColumnBlockMeta& block, bool entered,
                       SummaryWork::Column& waits) {
  const auto paused = [&](const SummaryWork::Wait& wait, uint64_t until) {
    if (Pays(wait, until, block)) {
      return false;
    }
    _known_end = wait.next - _rows_before - (until - begin);
    return true;
  };
  auto groups = end <= _known_end ? _proved : std::nullopt;
  if (!groups) {
    const auto until = std::max(end, _known_end);
    if (paused(waits.proofs, until)) {
      return Groups::Several;
    }
    groups = Prove(begin, end);
    waits.proofs.Fail(_rows_before + until, until - begin);
    if (until == _known_end) {
      _proved = groups;
    }
  }
  if (groups != Groups::Unknown) {
    return *groups;
  }
  if (_changes) {
    return Groups::Several;
  }
  if (!WasRead(begin, end)) {
    if (!entered && !InMemory(begin, end)) {
      return Groups::Unknown;
    }
    if (paused(waits.looks, std::max(end, begin + STANDARD_VECTOR_SIZE))) {
      return Groups::Several;
    }
  }
  if (OneRun(begin, end, waits.looks)) {
    return Groups::One;
  }
  _known_end = end;
  return Groups::Several;
}

bool GroupKeys::Pays(const SummaryWork::Wait& wait, uint64_t end,
                     const ColumnBlockMeta& block) const {
  if (_rows_before + end >= wait.next) {
    return true;
  }
  const auto* file = _ctx.File();
  return file && block.byte_size != 0 &&
         !file->IsResident(block.file_offset, 1);
}

Groups GroupKeys::Prove(uint64_t begin, uint64_t end) const {
  std::vector<duckdb::BaseStatistics> stats;
  stats.reserve(_columns.size() + _scope.expressions.size());
  bool small = true;
  for (const auto* column : _columns) {
    const CoveringBlocks blocks{column, begin, end};
    small &= absl::c_all_of(blocks.Blocks(), [](const auto& block) {
      return block.byte_size <= duckdb::PageResidency::kPageSize;
    });
    blocks.MergeOthers(stats.emplace_back(blocks.FirstStatistics().Copy()));
  }
  if (absl::c_all_of(stats, OneValue)) {
    return Groups::One;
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
    return Groups::One;
  }
  return small ? Groups::Unknown : Groups::Several;
}

bool GroupKeys::InMemory(uint64_t begin, uint64_t end) const {
  std::vector<duckdb::FileRange> ranges;
  for (const auto* column : _columns) {
    column->CollectBlocks(begin, end - 1, ranges);
  }
  const auto* file = _ctx.File();
  return file && absl::c_all_of(ranges, [&](const auto& range) {
           return file->IsResident(range.offset, range.size);
         });
}

bool GroupKeys::OneRun(uint64_t begin, uint64_t end, SummaryWork::Wait& wait) {
  if (begin < _read_begin || begin > _read_end) {
    _read_begin = _read_end = begin;
    _starts.clear();
  }
  const auto changes = [&] {
    const auto next = absl::c_upper_bound(_starts, begin);
    return next != _starts.end() && *next < end;
  };
  if (changes()) {
    return false;
  }
  const auto unread = _read_end;
  if (unread + STANDARD_VECTOR_SIZE < end && !SameEnds(begin, end)) {
    wait.Fail(_rows_before + end, STANDARD_VECTOR_SIZE);
    return false;
  }
  while (_read_end < end) {
    ReadMore();
    if (changes()) {
      wait.Fail(_rows_before + _read_end, _read_end - unread);
      return false;
    }
  }
  return true;
}

bool GroupKeys::SameEnds(uint64_t begin, uint64_t end) {
  auto& [scans, points, keys, runs, last] = Scan();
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
    _scan->last.resize(_columns.size());
  }
  return *_scan;
}

void GroupKeys::ReadMore() {
  auto& [scans, points, keys, runs, last] = Scan();
  const auto begin = _read_end;
  auto end = begin + STANDARD_VECTOR_SIZE;
  for (size_t i = 0; i != _columns.size(); ++i) {
    end = std::min(end, _columns[i]->Locate(begin, _blocks[i].window).end);
  }
  const auto count = end - begin;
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
  bool goes_on = true;
  for (size_t i = 0; i != _columns.size(); ++i) {
    goes_on &= duckdb::Value::NotDistinctFrom(last[i], keys.GetValue(i, 0));
    last[i] = keys.GetValue(i, count - 1);
  }
  if (begin != _read_begin && !goes_on) {
    _starts.push_back(begin);
  }
  const auto found = runs.Find(keys, count);
  for (uint64_t run = 1; run < found.value_or(count); ++run) {
    _starts.push_back(begin + (found ? runs.Starts()[run] : run));
  }
  _read_end = end;
  if (_counts) {
    _counts->keys += count;
  }
}

}  // namespace irs
