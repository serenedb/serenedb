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
#include <iresearch/common/types/row/key_type_axis.hpp>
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
using SameIfEqual = duckdb::FixedKeyTypeAxis<duckdb::PhysicalType::VARCHAR>;

bool OneValue(const duckdb::BaseStatistics& stats) {
  duckdb::Value value;
  return duckdb::StatisticsPropagator::TryInferConstantBounds(stats, value);
}

bool Some(duckdb::optional_idx count) {
  return count.IsValid() && count.GetIndex() != 0;
}

bool SeveralLengths(const duckdb::BaseStatistics& stats) {
  const auto shortest = StringStats::MinStringLength(stats);
  return shortest.IsValid() && StringStats::HasMaxStringLength(stats) &&
         shortest.GetIndex() != StringStats::MaxStringLength(stats);
}

bool SeveralValues(const duckdb::BaseStatistics& stats) {
  switch (stats.GetStatsType()) {
    case duckdb::StatisticsType::NUMERIC_STATS:
      return NumericStats::HasMinMax(stats) && !NumericStats::IsConstant(stats);
    case duckdb::StatisticsType::STRING_STATS:
      return SeveralLengths(stats) ||
             (StringStats::HasMinMax(stats) &&
              StringStats::Min(stats) != StringStats::Max(stats));
    default:
      return false;
  }
}

Groups GroupsOf(const duckdb::BaseStatistics& stats) {
  const bool null_and_value =
    Some(stats.NullCount()) && Some(stats.ValueCount());
  if (null_and_value || (stats.CanHaveNoNull() && SeveralValues(stats))) {
    return Groups::Several;
  }
  return OneValue(stats) ? Groups::One : Groups::Unknown;
}

Groups GroupsOf(const ColumnReader& column, const ColumnBlockMeta& block) {
  const bool one_value =
    !column.Patched() && !block.statistics.CanHaveNull() &&
    block.codec->type == duckdb::CompressionType::COMPRESSION_CONSTANT;
  return one_value ? Groups::One : GroupsOf(block.statistics);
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
  explicit KeyScan(const SegmentReader& reader) : ctx{reader} {
    ctx.SetCache({});
  }

  ReadContext ctx;
  std::vector<ColumnReader::ScanState> scans;
  std::vector<std::unique_ptr<ColumnReader::PointReader>> points;
  duckdb::DataChunk keys;
  duckdb::GroupRuns runs;
  std::vector<duckdb::Value> last;
};

GroupKeys::GroupKeys(const SegmentView& segment, const SummaryWork& work,
                     const uint64_t& rows_before,
                     duckdb::ClientContext& context)
  : _segment{segment},
    _scope{work.scope},
    _counts{work.counts},
    _rows_before{rows_before},
    _context{context},
    _blocks(_scope.keys.size()) {
  for (const auto& key : _scope.keys) {
    _columns.push_back(segment.Column(key.field));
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
      groups = GroupsOf(*_columns[i], _columns[i]->DataBlocks()[window.block]);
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
  if (std::max(end, _known_end) - first <= STANDARD_VECTOR_SIZE) {
    return Groups::Several;
  }
  if (!_scope.expressions.empty()) {
    return Groups::Unknown;
  }
  if (_changes) {
    return Groups::Several;
  }
  if (KeyChanges(begin, end)) {
    _known_end = end;
    return Groups::Several;
  }
  return Groups::Unknown;
}

bool GroupKeys::Look(uint64_t begin, uint64_t end, const ColumnBlockMeta& block,
                     SummaryWork::Wait& wait) {
  const bool was_read = _read_begin <= begin && end <= _read_end;
  if (!was_read && !Pays(begin, block, wait)) {
    _known_end = wait.next - _rows_before;
    return false;
  }
  const auto spent = _spent;
  if (OneGroup(begin, end)) {
    wait = {};
    return true;
  }
  if (_spent != spent) {
    wait.Fail(_rows_before + begin, _spent - spent);
  }
  return false;
}

bool GroupKeys::OneGroup(uint64_t begin, uint64_t end) {
  const bool one_range = end <= _known_end;
  const auto groups = one_range && _proved ? *_proved : Prove(begin, end);
  if (one_range) {
    _proved = groups;
  }
  if (groups != Groups::Unknown || _changes) {
    return groups == Groups::One;
  }
  if (OneRun(begin, end)) {
    return true;
  }
  _known_end = end;
  return false;
}

bool GroupKeys::Pays(uint64_t begin, const ColumnBlockMeta& block,
                     const SummaryWork::Wait& wait) const {
  const auto* file = _segment.Base().Reader().File();
  return !Waits(begin, wait) || (file && block.byte_size != 0 &&
                                 !file->IsResident(block.file_offset, 1));
}

Groups GroupKeys::Prove(uint64_t begin, uint64_t end) {
  _spent += STANDARD_VECTOR_SIZE;
  std::vector<duckdb::BaseStatistics> stats;
  stats.reserve(_columns.size() + _scope.expressions.size());
  bool small = true;
  for (const auto* column : _columns) {
    const CoveringBlocks blocks{column, begin, end};
    small &= SameIfEqual::Contains(column->Type().InternalType()) &&
             absl::c_all_of(blocks.Blocks(), [](const auto& block) {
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

bool GroupKeys::OneRun(uint64_t begin, uint64_t end) {
  if (begin < _read_begin || begin > _read_end) {
    _read_begin = _read_end = begin;
    _starts.clear();
  }
  if (_read_end + STANDARD_VECTOR_SIZE < end && !KeyChanges(begin, end) &&
      !SameEnds(begin, end)) {
    return false;
  }
  while (_read_end < end && !KeyChanges(begin, end)) {
    ReadMore();
  }
  return !KeyChanges(begin, end);
}

bool GroupKeys::KeyChanges(uint64_t begin, uint64_t end) const {
  const auto next = absl::c_upper_bound(_starts, begin);
  return next != _starts.end() && *next < end;
}

bool GroupKeys::SameEnds(uint64_t begin, uint64_t end) {
  _spent += STANDARD_VECTOR_SIZE;
  auto& [ctx, scans, points, keys, runs, last] = Scan();
  keys.Reset();
  for (size_t i = 0; i != _columns.size(); ++i) {
    points[i]->FetchRow(begin, keys.data[i], 0);
    points[i]->FetchRow(end - 1, keys.data[i], 1);
  }
  keys.SetChildCardinality(2);
  return runs.Mark(keys, 1);
}

GroupKeys::KeyScan& GroupKeys::Scan() {
  if (!_scan) {
    const auto& reader = _segment.Base().Reader();
    _scan = std::make_unique<KeyScan>(reader);
    std::vector<duckdb::LogicalType> types;
    for (const auto* column : _columns) {
      _scan->scans.push_back(column->InitScan(_scan->ctx));
      _scan->points.push_back(
        std::make_unique<ColumnReader::PointReader>(reader, *column));
      _scan->points.back()->SetCache({});
      types.push_back(column->Type());
    }
    _scan->keys.Initialize(duckdb::Allocator::DefaultAllocator(), types);
    _scan->last.resize(_columns.size());
  }
  return *_scan;
}

void GroupKeys::ReadMore() {
  auto& [ctx, scans, points, keys, runs, last] = Scan();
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
      scans[i] = column.InitScan(ctx);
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
  const bool found = runs.Mark(keys, count);
  const auto groups = found ? runs.count : count;
  for (uint64_t run = 1; run < groups; ++run) {
    _starts.push_back(begin + (found ? runs.starts.get_index(run) : run));
  }
  _read_end = end;
  _spent += count;
  if (_counts) {
    _counts->keys += count;
  }
}

}  // namespace irs
