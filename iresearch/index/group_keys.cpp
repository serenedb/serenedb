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
  std::vector<duckdb::Value> last;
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
  if (_first <= begin && end <= _read) {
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
  const bool known = begin >= _first && end <= _read;
  if (known || begin >= Resume() || _vain * _row_bytes <= block.size) {
    return true;
  }
  const auto* file = _ctx.File();
  return file && block.size != 0 && !file->IsResident(block.offset, block.size);
}

bool GroupKeys::OneRun(uint64_t begin, uint64_t end) {
  if (begin < _first || begin >= _read) {
    const auto known = _looks.find(begin);
    if (known != _looks.end() &&
        (known->second.closed || known->second.end >= end)) {
      return known->second.end >= end;
    }
  }
  const auto read = _read;
  const auto run = Look(begin, end);
  if (_read != read) {
    if (_looks.size() == STANDARD_VECTOR_SIZE) {
      _looks.clear();
    }
    _looks[begin] = run;
  }
  if (run.end < end) {
    return false;
  }
  _vain = 0;
  return true;
}

uint64_t GroupKeys::Window::NextStart(uint64_t row) const noexcept {
  const auto from = row < begin ? 0 : row - begin + 1;
  if (from >= end - begin) {
    return end;
  }
  return std::min(end, begin + NextSetBit(starts.data(), from, kWords));
}

GroupKeys::Run GroupKeys::Look(uint64_t begin, uint64_t end) {
  if (begin < _first || begin >= _read + STANDARD_VECTOR_SIZE) {
    _first = _read = begin;
    _windows.clear();
  }
  const auto known = _windows.empty() ? begin : _windows.front().begin;
  for (size_t i = begin < known ? 0 : (begin - known) / STANDARD_VECTOR_SIZE;;
       ++i) {
    if (i == _windows.size()) {
      if (_read >= end) {
        return {.end = _read};
      }
      if (_windows.size() == kKnownWindows) {
        _first = begin;
        _windows.clear();
        i = 0;
      }
      ReadKeys(end);
    }
    const auto& window = _windows[i];
    if (const auto next = window.NextStart(begin); next != window.end) {
      return {.end = next, .closed = true};
    }
  }
}

void GroupKeys::ReadKeys(uint64_t end) {
  if (!_scan) {
    _scan = std::make_unique<KeyScan>();
    std::vector<duckdb::LogicalType> types;
    for (const auto* column : _columns) {
      _scan->scans.push_back(column->InitScan(_ctx));
      types.push_back(column->Type());
    }
    _scan->keys.Initialize(duckdb::Allocator::DefaultAllocator(), types);
    _scan->last.resize(types.size());
  }
  auto& [scans, keys, last] = *_scan;
  auto limit = std::numeric_limits<uint64_t>::max();
  for (size_t i = 0; i != _columns.size(); ++i) {
    limit =
      std::min(limit, _columns[i]->Locate(end - 1, _blocks[i].window).end);
  }
  const auto count = std::min<uint64_t>(STANDARD_VECTOR_SIZE, limit - _read);
  keys.Reset();
  for (size_t i = 0; i != _columns.size(); ++i) {
    const auto& column = *_columns[i];
    if (column.GatherCursor(scans[i]) > _read) {
      scans[i] = column.InitScan(_ctx);
    }
    column.Skip(scans[i], _read - column.GatherCursor(scans[i]));
    column.Scan(scans[i], keys.data[i], count);
  }
  keys.SetChildCardinality(count);
  auto& window = _windows.emplace_back(_read, _read + count);
  if (duckdb::MarkRunStarts(keys, window.starts.data()) == count) {
    window.starts.fill(~uint64_t{0});
  }
  bool joins = _read != _first;
  for (size_t i = 0; i != _columns.size(); ++i) {
    joins =
      joins && duckdb::Value::NotDistinctFrom(last[i], keys.GetValue(i, 0));
    last[i] = keys.GetValue(i, count - 1);
  }
  if (joins) {
    window.starts.front() &= ~uint64_t{1};
  }
  _read += count;
  _vain += count;
  if (_counts) {
    _counts->keys += count;
  }
}

}  // namespace irs
