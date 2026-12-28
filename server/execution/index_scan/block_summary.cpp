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

#include "server/execution/index_scan/block_summary.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

#include "iresearch/formats/column/codecs/statistics_rows.hpp"
#include "iresearch/formats/column/covering_blocks.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/filter/state.hpp"

namespace irs {
namespace {

using enum duckdb::FilterPropagateResult;

bool KeepsNonEmpty(const ColFilterChain::Col& filter) {
  return filter.column.Derived() && filter.split->TestsEmptiness() &&
         utils::downCast<duckdb::ExpressionFilter>(*filter.column_filter)
             .CheckStatistics(
               duckdb::BaseStatistics::FromConstant(duckdb::Value::BIGINT(1)),
               *filter.column_state) == FILTER_ALWAYS_TRUE;
}

bool Answered(BlockRead read) noexcept {
  return read == BlockRead::Emptiness || read == BlockRead::Nothing;
}

bool HoldsOnlyNonEmpty(const duckdb::BaseStatistics& stats) {
  const auto shortest = duckdb::StringStats::MinStringLength(stats);
  return !stats.CanHaveNull() && shortest.IsValid() && shortest.GetIndex() != 0;
}

}  // namespace

BlockSummary::BlockSummary(const SegmentView& segment,
                           const ColumnReader& column,
                           const ColumnstoreProjection& projection,
                           GroupKeys& keys, SummaryWork& work)
  : BlockChoice{column.DataBlocks().size()},
    _segment{segment},
    _column{column},
    _output{projection.output},
    _answer{projection.summary.answer},
    _keys{keys},
    _wait{work.waits[projection.output_slot]},
    _counts{work.counts} {}

void BlockSummary::FinishBind(std::span<ColFilterChain::Col> filters) {
  for (auto& filter : filters) {
    const bool own = filter.choice == this;
    if (own && (_column.Patched() || filter.column_state->can_throw)) {
      absl::c_fill(reads, BlockRead::Full);
    }
    if (own && KeepsNonEmpty(filter)) {
      _keeps_non_empty = true;
    } else {
      _others.push_back(&filter);
    }
  }
}

void BlockSummary::BeginUnit(uint64_t begin, uint64_t end) {
  _unit_end = end;
  if (begin == end) {
    return;
  }
  const CoveringBlocks unit{&_column, begin, end};
  const bool begun_elsewhere = unit.first.begin != begin;
  if (begun_elsewhere) {
    reads[unit.first.block] = BlockRead::Full;
  }
  if (unit.last.end != end) {
    reads[unit.last.block] = BlockRead::Full;
  }
  if (_counts) {
    const std::span known{reads.data() + unit.first.block,
                          unit.Blocks().size()};
    _counts->blocks += known.size() - begun_elsewhere;
    _counts->answered += absl::c_count_if(known, Answered);
  }
}

bool BlockSummary::Answers(uint64_t begin, uint64_t end) {
  _window = _column.Locate(begin, _window);
  return end <= _window.end && Answered(Decide(_window.block));
}

BlockSource BlockSummary::SourceOf(size_t block) {
  switch (Decide(block)) {
    case BlockRead::Undecided:
      return {.column = _output, .undecided = true};
    case BlockRead::Nothing:
      return {
        .column = _output,
        .functions = &codecs::StatisticsRows(
          _output, _column.Type().InternalType(), _answer),
        .unread = true,
      };
    case BlockRead::Emptiness:
      return {
        .column = ScanColumn{ColumnOutput::NonZeroLength},
        .functions = &codecs::NonEmptyStatisticsRows(),
      };
    default:
      return {.column = _output};
  }
}

BlockRead BlockSummary::Decide(size_t block) {
  if (reads[block] != BlockRead::Undecided) {
    return reads[block];
  }
  const auto& meta = _column.DataBlocks()[block];
  const auto begin = _column.DataBlockFirstRow(block);
  const auto end = _column.DataBlockFirstRow(block + 1);
  const auto groups = _keys.Compare(begin, end);
  if (groups == GroupKeys::Groups::Several) {
    return Reject(block, _keys.KnownEnd());
  }
  const auto read = Allows(meta);
  if (read == BlockRead::Full) {
    return Reject(block, end);
  }
  if (const auto row = FailsUntil(begin, end); row != 0) {
    return Reject(block, row);
  }
  const auto* deleted = _segment.Deleted();
  if (deleted && deleted->CountInRange(begin, end) != 0) {
    return Reject(block, end);
  }
  if (groups == GroupKeys::Groups::Unknown) {
    if (begin >= _unit_end) {
      return _keys.Waits(end, _wait) ? Reject(block, end)
                                     : BlockRead::Undecided;
    }
    if (!_keys.Look(begin, end, meta, _wait)) {
      return Reject(block, _keys.KnownEnd());
    }
  } else {
    _wait.Shorten(end - begin);
  }
  if (_counts && begin < _unit_end) {
    ++_counts->answered;
  }
  return reads[block] = read;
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
  if (!_keeps_non_empty || HoldsOnlyNonEmpty(stats)) {
    return codecs::HoldRows(stats, _output, _answer) ? BlockRead::Nothing
                                                     : BlockRead::Full;
  }
  const auto& codec = *block.codec;
  return codec.Functions(ColumnOutput::NonZeroLength).prefix_bytes &&
             !codec.Functions(ColumnOutput::ByteLength).prefix_bytes &&
             codecs::HoldNonEmptyRows(stats, _output, _answer)
           ? BlockRead::Emptiness
           : BlockRead::Full;
}

uint64_t BlockSummary::FailsUntil(uint64_t begin, uint64_t end) const {
  for (auto* filter : _others) {
    const auto& reader = *filter->reader;
    if (filter->nested || end > reader.RowCount()) {
      return _unit_end;
    }
    auto checked = filter->checked;
    for (auto row = begin; row < end; row = checked.end) {
      checked = reader.Locate(row, checked);
      if (filter->Check(checked.block) != FILTER_ALWAYS_TRUE) {
        return checked.end;
      }
    }
  }
  return 0;
}

Summaries::Summaries(const SegmentView& segment, SummaryWork& work,
                     duckdb::ClientContext& context)
  : _segment{segment},
    _work{work},
    _rows_before{work.rows},
    _context{context} {}

BlockChoice* Summaries::Add(const ColumnReader& column,
                            const ColumnstoreProjection& projection,
                            std::span<const ColFilterSpec> filters) {
  if (!projection.summary.answer || projection.IsExtract() ||
      column.InMemory() || !HoldsStatistics(column, _segment.Docs())) {
    return nullptr;
  }
  const auto on_column = [&](const ColFilterSpec& filter) {
    return filter.field == projection.column_id;
  };
  const bool whole = column.DataBlocks().size() == 1;
  if ((whole && !absl::c_all_of(filters, on_column)) ||
      !MayHoldOneGroup(whole, _work.waits[projection.output_slot])) {
    return nullptr;
  }
  if (!_keys) {
    _keys.emplace(_segment, _work, _rows_before, _context);
    _columns.reserve(_work.waits.size());
  }
  SDB_ASSERT(_columns.size() < _columns.capacity());
  return &_columns.emplace_back(_segment, column, projection, *_keys, _work);
}

bool Summaries::MayHoldOneGroup(bool whole, const SummaryWork::Wait& wait) {
  using enum GroupKeys::Groups;
  if (!_groups) {
    const auto& scope = _work.scope;
    const bool known = absl::c_all_of(scope.keys, [&](const auto& key) {
      const auto* column = _segment.Column(key.field);
      return column && HoldsStatistics(*column, _segment.Docs()) &&
             column->Type() == key.type;
    });
    _groups = known ? GroupKeys::In(_segment, scope) : Several;
    _parts = known && _segment.Docs() > STANDARD_VECTOR_SIZE;
  }
  return *_groups == One ||
         (_parts &&
          (!whole || (*_groups == Unknown && _rows_before >= wait.next)));
}

void Summaries::FinishBind(ColFilterChain& filters) {
  if (_columns.empty()) {
    return;
  }
  filters.RememberVerdicts();
  for (auto& column : _columns) {
    column.FinishBind(filters.Cols());
  }
}

void Summaries::BeginUnit(uint64_t begin, uint64_t end) {
  _rows_before = _work.rows - begin;
  _work.rows += end - begin;
  for (auto& column : _columns) {
    column.BeginUnit(begin, end);
  }
}

bool Summaries::OneGroup(uint64_t begin, uint64_t end) {
  for (auto& column : _columns) {
    if (column.Answers(begin, end)) {
      return true;
    }
  }
  return false;
}

}  // namespace irs
