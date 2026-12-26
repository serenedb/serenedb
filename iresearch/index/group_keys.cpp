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

bool OneValue(const duckdb::BaseStatistics& stats) {
  duckdb::Value value;
  return duckdb::StatisticsPropagator::TryInferConstantBounds(stats, value);
}

}  // namespace

bool HoldsOneGroup(const SegmentView& segment, const SummaryScope& scope) {
  return absl::c_all_of(scope.keys, [&](const auto& key) {
    return OneValue(segment.Column(key.field)->MergedStatistics());
  });
}

struct GroupKeys::KeyScan {
  std::vector<ColumnReader::ScanState> scans;
  duckdb::DataChunk keys;
};

GroupKeys::GroupKeys(const SegmentView& segment, const SummaryScope& scope,
                     ReadContext& ctx, duckdb::ClientContext& context,
                     SummaryCounts* counts)
  : _scope{scope},
    _ctx{ctx},
    _context{context},
    _counts{counts},
    _blocks(scope.keys.size()) {
  for (const auto& key : scope.keys) {
    const auto type = key.type.InternalType();
    _columns.push_back(segment.Column(key.field));
    _row_bytes += duckdb::GetTypeIdSize(type);
    _comparable &= duckdb::IsRunKey(type);
  }
}

GroupKeys::~GroupKeys() = default;

GroupKeys::Values GroupKeys::ValuesOf(const duckdb::BaseStatistics& stats) {
  using duckdb::NumericStats;
  using duckdb::StringStats;
  if (OneValue(stats)) {
    return Values::One;
  }
  bool several = false;
  if (stats.GetStatsType() == duckdb::StatisticsType::NUMERIC_STATS) {
    several =
      NumericStats::HasMinMax(stats) && !NumericStats::IsConstant(stats);
  } else if (stats.GetStatsType() == duckdb::StatisticsType::STRING_STATS) {
    several = StringStats::HasMinMax(stats) &&
              StringStats::Min(stats) != StringStats::Max(stats);
  }
  return several ? Values::Several : Values::Unknown;
}

GroupKeys::Proof GroupKeys::OneGroup(uint64_t begin, uint64_t end) {
  uint64_t first = 0;
  _proof_end = std::numeric_limits<uint64_t>::max();
  bool one_value = true;
  bool changes = false;
  for (size_t i = 0; i != _columns.size(); ++i) {
    auto& [window, values] = _blocks[i];
    if (begin < window.begin || begin >= window.end) {
      window = _columns[i]->Locate(begin, window);
      values = ValuesOf(_columns[i]->DataBlocks()[window.block].statistics);
    }
    first = std::max(first, window.begin);
    _proof_end = std::min(_proof_end, window.end);
    one_value &= values == Values::One;
    changes |=
      values == Values::Several && begin <= window.begin && window.end <= end;
  }
  const bool within = end <= _proof_end;
  if (one_value && within) {
    return Proof::Statistics;
  }
  const bool one_vector =
    std::max(end, _proof_end) - first <= STANDARD_VECTOR_SIZE;
  if (one_vector || (changes && _scope.expressions.empty())) {
    return Proof::None;
  }
  auto proof = Proof::None;
  if (within) {
    const auto [known, added] = _proofs.try_emplace(first);
    if (added) {
      known->second = Prove(begin, end);
    }
    proof = known->second;
  } else {
    proof = Prove(begin, end);
  }
  return proof == Proof::Rows && changes ? Proof::None : proof;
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
  if (Knows(begin, end)) {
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

bool GroupKeys::Pays(uint64_t begin, uint64_t end,
                     const duckdb::FileRange& block) const {
  if (begin >= Resume() || _vain * _row_bytes <= block.size ||
      Knows(begin, end)) {
    return true;
  }
  const auto* file = _ctx.File();
  return file && block.size != 0 && !file->IsResident(block.offset, block.size);
}

bool GroupKeys::Knows(uint64_t begin, uint64_t end) const {
  while (begin < end) {
    const auto* window = Find(begin);
    if (!window) {
      return false;
    }
    begin = window->end;
  }
  return true;
}

const GroupKeys::Window* GroupKeys::Find(uint64_t row) const {
  const auto next = _windows.upper_bound(row);
  if (next == _windows.begin()) {
    return nullptr;
  }
  const auto& window = std::prev(next)->second;
  return row < window.end ? &window : nullptr;
}

bool GroupKeys::OneRun(uint64_t begin, uint64_t end) {
  const Window* before = nullptr;
  for (auto row = begin; row < end; row = before->end) {
    const auto* window = Find(row);
    if (!window) {
      window = &ReadAround(row);
    }
    if (before && !absl::c_equal(before->last, window->first,
                                 duckdb::Value::NotDistinctFrom)) {
      return false;
    }
    if (window->NextStart(row) < std::min(end, window->end)) {
      return false;
    }
    before = window;
  }
  _vain = 0;
  return true;
}

uint64_t GroupKeys::Window::NextStart(uint64_t row) const noexcept {
  const auto from = row - begin + 1;
  if (from >= end - begin) {
    return end;
  }
  return std::min(end, begin + NextSetBit(starts.data(), from, kWords));
}

const GroupKeys::Window& GroupKeys::ReadAround(uint64_t row) {
  if (!_scan) {
    _scan = std::make_unique<KeyScan>();
    std::vector<duckdb::LogicalType> types;
    for (const auto* column : _columns) {
      _scan->scans.push_back(column->InitScan(_ctx));
      types.push_back(column->Type());
    }
    _scan->keys.Initialize(duckdb::Allocator::DefaultAllocator(), types);
  }
  auto& [scans, keys] = *_scan;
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
  _read = std::max(_read, window.end);
  _vain += count;
  if (_counts) {
    _counts->keys += count;
  }
  return window;
}

}  // namespace irs
