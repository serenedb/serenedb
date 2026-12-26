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

#include "iresearch/index/block_summary.hpp"

#include <algorithm>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/storage/statistics/string_stats.hpp>

#include "iresearch/formats/column/codecs/statistics_rows.hpp"
#include "iresearch/formats/column/covering_blocks.hpp"
#include "iresearch/index/document_mask.hpp"

namespace irs {
namespace {

using enum duckdb::FilterPropagateResult;

bool PassesEveryRow(const ColFilterChain::Col& filter, size_t block) {
  return filter.expr->CheckStatistics(
           filter.reader->DataBlocks()[block].statistics, *filter.state) ==
         FILTER_ALWAYS_TRUE;
}

bool KeepsNonEmpty(const ColFilterChain::Col& filter) {
  return filter.column.Derived() && filter.split->TestsEmptiness() &&
         filter.column_filter->Cast<duckdb::ExpressionFilter>().CheckStatistics(
           duckdb::BaseStatistics::FromConstant(duckdb::Value::BIGINT(1)),
           *filter.column_state) == FILTER_ALWAYS_TRUE;
}

bool HoldsOnlyNonEmpty(const duckdb::BaseStatistics& stats) {
  const auto shortest = duckdb::StringStats::MinStringLength(stats);
  return !stats.CanHaveNull() && shortest.IsValid() && shortest.GetIndex() != 0;
}

}  // namespace

BlockSummary::BlockSummary(const SegmentView& segment,
                           const ColumnReader& column, const ScanColumn& output,
                           Answer answer, const ColFilterChain& filters,
                           GroupKeys& keys, SummaryCounts* counts)
  : _segment{segment},
    _column{column},
    _output{output},
    _bounds{answer == Answer::Bounds},
    _filters{filters},
    _keys{keys},
    _counts{counts},
    _reads(column.DataBlocks().size(), Read::Unknown) {}

void BlockSummary::BeginUnit(uint64_t begin, uint64_t end) {
  const CoveringBlocks blocks{&_column, begin, end};
  if (blocks.first.begin != begin) {
    _reads[blocks.first.block] = Read::Rows;
  }
  if (blocks.last.end != end) {
    _reads[blocks.last.block] = Read::Rows;
  }
  if (_counts) {
    _counts->blocks += blocks.Blocks().size();
  }
}

BlockSource BlockSummary::Enter(size_t block) {
  const auto read = Decide(block, true);
  if (_counts && block >= _counted) {
    _counted = block + 1;
    _counts->answered += read != Read::Rows;
  }
  return SourceOf(read);
}

BlockSummary::Read BlockSummary::Decide(size_t block, bool entered) {
  auto& read = _reads[block];
  if (read != Read::Unknown) {
    return read;
  }
  const auto begin = _column.DataBlockFirstRow(block);
  const auto end = _column.DataBlockFirstRow(block + 1);
  const auto proof = _keys.OneGroup(begin, end);
  if (proof == GroupKeys::Proof::None) {
    return read = Read::Rows;
  }
  const auto& meta = _column.DataBlocks()[block];
  const auto passing = Passing(meta.statistics, begin, end);
  const auto* deleted = _segment.Deleted();
  if (!Answers(meta, passing) ||
      (deleted && deleted->CountInRange(begin, end) != 0)) {
    return read = Read::Rows;
  }
  if (proof == GroupKeys::Proof::Rows) {
    if (!entered && !_keys.InMemory(begin, end)) {
      return Read::Rows;
    }
    if (!_keys.OneRun(begin, end)) {
      return read = Read::Rows;
    }
  }
  return read = passing;
}

bool BlockSummary::Passes(const ColFilterChain::Col& filter, Passed& passed,
                          uint64_t begin, uint64_t end) {
  const auto& reader = *filter.reader;
  if (filter.nested || end > reader.RowCount()) {
    return false;
  }
  if (begin < passed.block.begin || begin >= passed.block.end) {
    passed.block = reader.Locate(begin, passed.block);
    passed.every_row = PassesEveryRow(filter, passed.block.block);
  }
  bool every_row = passed.every_row;
  for (auto block = passed.block.block + 1;
       every_row && reader.DataBlockFirstRow(block) < end; ++block) {
    every_row = PassesEveryRow(filter, block);
  }
  return every_row;
}

BlockSummary::Read BlockSummary::Passing(const duckdb::BaseStatistics& stats,
                                         uint64_t begin, uint64_t end) {
  const auto filters = _filters.Cols();
  _passed.resize(filters.size());
  auto read = Read::Nothing;
  for (size_t i = 0; i != filters.size(); ++i) {
    const auto& filter = filters[i];
    if (filter.choice == this && !_keeps_non_empty) {
      _keeps_non_empty = KeepsNonEmpty(filter);
    }
    if (filter.choice == this && *_keeps_non_empty) {
      if (!HoldsOnlyNonEmpty(stats)) {
        read = Read::Survivors;
      }
    } else if (!Passes(filter, _passed[i], begin, end)) {
      return Read::Rows;
    }
  }
  return read;
}

bool BlockSummary::Answers(const ColumnBlockMeta& block, Read read) const {
  const auto& stats = block.statistics;
  if (read == Read::Rows || !stats.CanHaveNoNull()) {
    return false;
  }
  if (read == Read::Survivors) {
    const auto& codec = *block.codec;
    if (_bounds || _column.Patched() ||
        !codec.Functions(ColumnOutput::NonZeroLength).prefix_bytes ||
        codec.Functions(ColumnOutput::ByteLength).prefix_bytes) {
      return false;
    }
  } else if (stats.CanHaveNull() ||
             (_bounds && _column.Patched() && !_output.Derived())) {
    return false;
  }
  return codecs::HoldRows(stats, _output, _bounds);
}

BlockSource BlockSummary::SourceOf(Read read) const {
  if (read == Read::Nothing) {
    return {
      .column = _output,
      .functions =
        &codecs::StatisticsRows(_output, _column.Type().InternalType()),
      .unread = true,
    };
  }
  if (read == Read::Survivors) {
    return {
      .column = ScanColumn{ColumnOutput::NonZeroLength},
      .functions = &codecs::NonEmptyStatisticsRows(),
    };
  }
  return {.column = _output};
}

}  // namespace irs
