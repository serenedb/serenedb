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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/table_filter_state.hpp>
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
                           const ColumnReader& column,
                           const ColumnstoreProjection& projection,
                           GroupKeys& keys, KeyAttempts::Column& attempts,
                           SummaryCounts* counts)
  : BlockChoice{column.DataBlocks().size()},
    _segment{segment},
    _column{column},
    _output{projection.output},
    _bounds{projection.answer == Answer::Bounds},
    _keys{keys},
    _attempts{attempts},
    _counts{counts} {}

void BlockSummary::FinishBind(const ColFilterChain& filters) {
  for (const auto& filter : filters.Cols()) {
    const bool own = filter.choice == this;
    if (own && (_column.Patched() || filter.column_state->can_throw)) {
      absl::c_fill(reads, BlockRead::Full);
    }
    if (own && KeepsNonEmpty(filter)) {
      _keeps_non_empty = true;
    } else {
      _others.push_back({.column = &filter});
    }
  }
}

void BlockSummary::BeginUnit(uint64_t begin, uint64_t end) {
  _unit_end = end;
  if (begin == end) {
    return;
  }
  const auto first = _column.Locate(begin, _last);
  _last = _column.Locate(end - 1, first);
  if (first.begin != begin) {
    reads[first.block] = BlockRead::Full;
  }
  if (_last.end != end) {
    reads[_last.block] = BlockRead::Full;
  }
  if (_counts) {
    _counts->blocks += _last.block - first.block + 1;
  }
}

BlockSource BlockSummary::Enter(size_t block) {
  const auto read = Decide(block, true);
  if (_counts && block >= _counted) {
    _counted = block + 1;
    _counts->answered += read != BlockRead::Full;
  }
  return SourceOf(block, read);
}

BlockRead BlockSummary::Decide(size_t block, bool entered) {
  if (reads[block] != BlockRead::Undecided) {
    return reads[block];
  }
  const auto blocks = _column.DataBlocks();
  const auto begin = _column.DataBlockFirstRow(block);
  const auto end = _column.DataBlockFirstRow(block + 1);
  auto groups = _keys.Compare(begin, end);
  if (groups == GroupKeys::Groups::Several) {
    return Reject(block, _keys.KnownEnd());
  }
  const auto read = Allows(blocks[block]);
  if (read == BlockRead::Full) {
    auto next = block + 1;
    while (next != blocks.size() &&
           _column.DataBlockFirstRow(next) < _unit_end &&
           Allows(blocks[next]) == BlockRead::Full) {
      ++next;
    }
    return Reject(block, _column.DataBlockFirstRow(next));
  }
  if (const auto row = FailsUntil(begin, end); row != 0) {
    return Reject(block, row);
  }
  const auto* deleted = _segment.Deleted();
  if (deleted && deleted->CountInRange(begin, end) != 0) {
    return Reject(block, end);
  }
  if (groups == GroupKeys::Groups::Unknown) {
    groups = _keys.Look(begin, end, Needs(blocks[block]), entered, _attempts);
  }
  switch (groups) {
    case GroupKeys::Groups::One:
      _attempts = {};
      return reads[block] = read;
    case GroupKeys::Groups::Several:
      return Reject(block, _keys.KnownEnd());
    case GroupKeys::Groups::Unknown:
      return BlockRead::Full;
  }
}

BlockRead BlockSummary::Reject(size_t block, uint64_t until) {
  until = std::min(until, _unit_end);
  do {
    if (reads[block] == BlockRead::Undecided) {
      reads[block] = BlockRead::Full;
    }
  } while (++block != reads.size() && _column.DataBlockFirstRow(block) < until);
  return BlockRead::Full;
}

BlockRead BlockSummary::Allows(const ColumnBlockMeta& block) const {
  const auto& stats = block.statistics;
  auto read = BlockRead::Nothing;
  if (_keeps_non_empty && !HoldsOnlyNonEmpty(stats)) {
    const auto& codec = *block.codec;
    if (_bounds || !codec.Functions(ColumnOutput::NonZeroLength).prefix_bytes ||
        codec.Functions(ColumnOutput::ByteLength).prefix_bytes) {
      return BlockRead::Full;
    }
    read = BlockRead::Emptiness;
  } else if (stats.CanHaveNull() ||
             (_bounds && _column.Patched() && !_output.Derived())) {
    return BlockRead::Full;
  }
  return stats.CanHaveNoNull() && codecs::HoldRows(stats, _output, _bounds)
           ? read
           : BlockRead::Full;
}

uint64_t BlockSummary::FailsUntil(uint64_t begin, uint64_t end) {
  for (auto& [column, checked, passes] : _others) {
    const auto& reader = *column->reader;
    if (column->nested || end > reader.RowCount()) {
      return _unit_end;
    }
    for (auto row = begin; row < end; row = checked.end) {
      if (row < checked.begin || row >= checked.end) {
        checked = reader.Locate(row, checked);
        passes = PassesEveryRow(*column, checked.block);
      }
      if (!passes) {
        return checked.end;
      }
    }
  }
  return 0;
}

duckdb::FileRange BlockSummary::Needs(const ColumnBlockMeta& block) const {
  const auto output = _output.ForBlock(block.statistics).Output();
  return {.offset = block.file_offset,
          .size = block.codec->Functions(output).prefix_bytes
                    ? std::min<uint64_t>(block.byte_size,
                                         block.tuple_count * sizeof(uint32_t))
                    : block.byte_size};
}

BlockSource BlockSummary::SourceOf(size_t block, BlockRead read) const {
  const auto* stats = &_column.DataBlocks()[block].statistics;
  if (read == BlockRead::Nothing) {
    return {
      .column = _output,
      .functions = &codecs::StatisticsRows(
        _output, _column.Type().InternalType(), _bounds),
      .stats = stats,
      .unread = true,
    };
  }
  if (read == BlockRead::Emptiness) {
    return {
      .column = ScanColumn{ColumnOutput::NonZeroLength},
      .functions = &codecs::NonEmptyStatisticsRows(),
      .stats = stats,
    };
  }
  return {.column = _output};
}

Summaries::Summaries(const SegmentView& segment, const SummaryScope& scope,
                     std::span<const ColFilterSpec> filters, ReadContext& ctx,
                     duckdb::ClientContext& context, KeyAttempts& attempts,
                     SummaryCounts* counts)
  : _segment{segment},
    _scope{scope},
    _filters{filters},
    _ctx{ctx},
    _context{context},
    _attempts{attempts},
    _counts{counts},
    _rows_before{attempts.rows} {
  attempts.rows += segment.Docs();
  attempts.columns.resize(scope.answers.size());
  if (absl::c_all_of(scope.keys, [&](const auto& key) {
        return HoldsStatistics(segment.Column(key.field), key.type);
      })) {
    _groups = GroupKeys::In(segment, scope);
    _parts = _groups == GroupKeys::Groups::One ||
             segment.Docs() > STANDARD_VECTOR_SIZE;
  }
}

BlockChoice* Summaries::Add(const ColumnReader& column,
                            const ColumnstoreProjection& projection) {
  if (!_parts || projection.answer == Answer::None) {
    return nullptr;
  }
  auto& attempts = _attempts.columns[projection.output_slot];
  if (column.DataBlocks().size() == 1 &&
      !OneGroupPossible(attempts, projection.column_id)) {
    return nullptr;
  }
  if (!HoldsStatistics(&column, projection.type)) {
    return nullptr;
  }
  if (!_keys) {
    _keys.emplace(_segment, _scope, _ctx, _context, _rows_before, _counts);
    _columns.reserve(_scope.answers.size());
  }
  SDB_ASSERT(_columns.size() < _columns.capacity());
  return &_columns.emplace_back(_segment, column, projection, *_keys, attempts,
                                _counts);
}

bool Summaries::OneGroupPossible(const KeyAttempts::Column& attempts,
                                 field_id column) const {
  using enum GroupKeys::Groups;
  const bool possible =
    _groups == One || (_groups == Unknown &&
                       attempts.proofs.next <= _rows_before + _segment.Docs());
  return possible && absl::c_all_of(_filters, [&](const auto& filter) {
           return filter.field == column;
         });
}

void Summaries::FinishBind(const ColFilterChain& filters) {
  for (auto& column : _columns) {
    column.FinishBind(filters);
  }
}

void Summaries::BeginUnit(uint64_t begin, uint64_t end) {
  if (_keys) {
    _keys->BeginUnit(begin);
  }
  for (auto& column : _columns) {
    column.BeginUnit(begin, end);
  }
}

bool Summaries::HoldsStatistics(const ColumnReader* column,
                                const duckdb::LogicalType& type) const {
  return column && !column->InMemory() &&
         irs::HoldsStatistics(*column, type, _segment.Docs());
}

}  // namespace irs
