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

#include <algorithm>
#include <array>
#include <iresearch/common/vector/constant_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/formats/column/codecs/dictionary_block.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/filter_selection.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/index/table_filter_iterator.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <limits>
#include <memory>
#include <vector>

#include "connector/full_scanner.h"
#include "connector/scan/scan_state.h"

namespace sdb::connector {
namespace {

const irs::ColumnstoreProjection& Counted(const ScanGlobalState& g) {
  SDB_ASSERT(g.cs_projections.size() == 1);
  return g.cs_projections.front();
}

const irs::ColumnReader* CountedColumn(const irs::SegmentView& segment,
                                       const ScanGlobalState& g) {
  return segment.Column(static_cast<irs::field_id>(Counted(g).column_id));
}

duckdb::Vector& Values(const ScanGlobalState& g, duckdb::DataChunk& output) {
  return output.data[Counted(g).output_slot];
}

duckdb::Vector& Counts(const ScanGlobalState& g, duckdb::DataChunk& output) {
  return output.data[g.value_count_output_idx];
}

duckdb::Vector& Picked(const ScanGlobalState& g, ValueCounter& c) {
  return irs::ResetScratch(c.picked, g.projected_types[Counted(g).output_slot]);
}

bool CountsBlock(const irs::ColumnReader& column, size_t block) noexcept {
  const auto& meta = column.DataBlocks()[block];
  return !column.Patched() && meta.tuple_count > STANDARD_VECTOR_SIZE &&
         irs::codecs::IsTextDictionary(meta.codec->type);
}

irs::codecs::DictionaryBlock& OpenDictionary(
  const ScanGlobalState& g, ValueCounter& c, const irs::ColumnReader& column,
  irs::ColumnReader::ScanState& state, uint64_t row) {
  column.Skip(state, row - column.GatherCursor(state));
  column.Scan(state, Picked(g, c), 0);
  return state.st.scan_state->Cast<irs::codecs::DictionaryBlock>();
}

irs::codecs::DictionaryBlock& OpenDictionary(const ScanGlobalState& g,
                                             ValueCounter& c, uint32_t seg,
                                             uint64_t row) {
  const auto& column = *CountedColumn(g.reader[seg], g);
  c.scans.resize(g.reader.size());
  auto& scan = c.scans[seg];
  if (!scan || row < column.GatherCursor(scan->state)) {
    scan = std::make_unique<ValueCounter::Scan>(g.reader[seg], column);
  }
  return OpenDictionary(g, c, column, scan->state, row);
}

bool FewRows(const ValueCounter& c, duckdb::idx_t rows) noexcept {
  const auto kept = c.kept.size() + rows;
  const auto vectors = c.kept_vectors + 1;
  return rows <= irs::codecs::kSparseRows ||
         (kept <= irs::codecs::kSparseRows * vectors &&
          rows * vectors <= 2 * kept);
}

bool KeptEnough(const ValueCounter& c) noexcept {
  return c.kept.size() + 2 * irs::codecs::kSparseRows > STANDARD_VECTOR_SIZE;
}

duckdb::TableFilterState& FilterState(const ScanGlobalState& g,
                                      ColScanLocalState& l) {
  return l.filter_states.State(*g.client_context, *l.counter.filter->filter);
}

void StartBlock(ValueCounter& c, irs::codecs::DictionaryBlock& block) {
  c.block = &block;
  c.counts.assign(duckdb::AlignValue<size_t, irs::codecs::kCountsAlignment>(
                    block.EntryCount()),
                  0);
}

void NextBlock(ScanGlobalState& g, ColScanLocalState& l,
               const irs::ColumnReader* column) {
  auto& c = l.counter;
  auto& scanner = *l.scanner;
  scanner.KeepEveryRow(false);
  c.counts_block = false;
  c.filtered = nullptr;
  if (!column || column->DataBlocks().empty()) {
    l.doc_end = c.unit_end;
    return;
  }
  const auto row = l.doc_cursor;
  const auto window = column->Locate(row);
  c.block_begin = window.begin;
  l.doc_end = std::min<uint64_t>(window.end, c.unit_end);
  c.counts_block = CountsBlock(*column, window.block);
  if (!c.filter || !c.counts_block || scanner.DeadUntil(row) > row) {
    return;
  }
  auto& block =
    OpenDictionary(g, c, *column, scanner.OnlyFilteredColumn(row), row);
  const auto accepted =
    block.FilterEntries(*c.filter->filter, FilterState(g, l));
  if (accepted == 0) {
    l.doc_cursor = l.doc_end;
    return;
  }
  c.filtered = &block;
  if (2 * accepted >= block.EntryCount()) {
    scanner.KeepEveryRow(true);
    StartBlock(c, block);
  }
}

duckdb::idx_t ProjectRows(ScanGlobalState& g, ColScanLocalState& l,
                          const ColRows& rows, duckdb::DataChunk& output) {
  l.scanner->Project(rows.first, rows.count, rows.kept, output);
  const bool constant =
    Values(g, output).GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR;
  auto& counts = Counts(g, output);
  counts.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  *duckdb::ConstantVector::GetData<int64_t>(counts) =
    constant ? static_cast<int64_t>(rows.kept) : 1;
  return constant ? 1 : rows.kept;
}

uint64_t RowsPerValue(const duckdb::Vector& counts) {
  return static_cast<uint64_t>(
    *duckdb::ConstantVector::GetData<int64_t>(counts));
}

duckdb::idx_t CountNext(ScanGlobalState& g, ColScanLocalState& l,
                        duckdb::DataChunk& output) {
  auto& c = l.counter;
  const auto* column = CountedColumn(g.reader[l.unit.seg], g);
  c.block = nullptr;
  for (;;) {
    while (const auto rows = NextColRows(g, l, output)) {
      l.doc_cursor += rows.count;
      l.produced_rows += rows.kept;
      if (!c.block && c.counts_block && !FewRows(c, rows.kept)) {
        StartBlock(c, c.filtered
                        ? *c.filtered
                        : OpenDictionary(g, c, l.unit.seg, rows.first));
      }
      if (!c.block) {
        return ProjectRows(g, l, rows, output);
      }
      c.block->CountRows(rows.first - c.block_begin, rows.count,
                         l.scanner->Selection(), rows.kept, c.counts.data());
      if (!l.seg_cls.active.empty() && !l.scanner->KeepsEveryRow()) {
        output.Reset();
      }
    }
    if (c.block) {
      if (l.scanner->KeepsEveryRow()) {
        l.produced_rows -= c.block->DropRejected(c.counts);
      }
      return 0;
    }
    if (l.doc_cursor == c.unit_end) {
      return 0;
    }
    NextBlock(g, l, column);
  }
}

duckdb::idx_t EmitEntries(const ScanGlobalState& g, ValueCounter& c,
                          duckdb::DataChunk& output) {
  const auto kept =
    std::min<size_t>(c.entries.size() - c.next, STANDARD_VECTOR_SIZE);
  if (kept == 0) {
    return 0;
  }
  auto* entries = c.entries.data() + c.next;
  auto* counts = duckdb::FlatVector::GetDataMutable<int64_t>(Counts(g, output));
  for (size_t i = 0; i != kept; ++i) {
    counts[i] = c.counts[entries[i]];
  }
  c.block->ReadEntries(duckdb::SelectionVector{entries, kept}, kept,
                       Values(g, output));
  c.next += kept;
  return kept;
}

void Keep(const ScanGlobalState& g, ValueCounter& c,
          const duckdb::Vector& values, const duckdb::Vector& counts,
          duckdb::idx_t count) {
  if (c.kept.ColumnCount() == 0) {
    c.kept.Initialize(*g.client_context,
                      std::array{values.GetType(), counts.GetType()});
  }
  c.kept.data[0].Append(values, count);
  c.kept.data[1].Append(counts, count);
  ++c.kept_vectors;
}

duckdb::idx_t EmitKept(const ScanGlobalState& g, ValueCounter& c,
                       duckdb::DataChunk& output) {
  duckdb::DataChunk kept;
  kept.Move(c.kept);
  c.kept_vectors = 0;
  if (kept.size() != 0) {
    Values(g, output).Reference(kept.data[0]);
    Counts(g, output).Reference(kept.data[1]);
  }
  return kept.size();
}

}  // namespace

void StartValueCounts(const ScanGlobalState& g, ColScanLocalState& l) {
  auto& c = l.counter;
  c.unit_end = l.doc_end;
  l.doc_end = l.doc_cursor;
  const auto& active = l.seg_cls.active;
  const bool filters_values = active.size() == 1 &&
                              active[0].field == Counted(g).column_id &&
                              active[0].row_fields.empty() &&
                              !active[0].row_gather && !active[0].is_dynamic;
  c.filter = filters_values ? active.data() : nullptr;
  if (c.filter && FilterState(g, l).can_throw) {
    c.filter = nullptr;
  }
}

duckdb::idx_t EmitValueCounts(ScanGlobalState& g, ColScanLocalState& l,
                              duckdb::DataChunk& output) {
  auto& c = l.counter;
  for (;;) {
    if (const auto kept = EmitEntries(g, c, output)) {
      return kept;
    }
    g.client_context->InterruptCheck();
    const auto rows = CountNext(g, l, output);
    const auto& counts = Counts(g, output);
    if (rows == 0) {
      if (!c.block) {
        return EmitKept(g, c, output);
      }
      irs::codecs::ListEntries<uint32_t>(
        c.counts, 1, std::numeric_limits<uint32_t>::max(), c.entries);
      c.next = 0;
    } else if (FewRows(c, rows * RowsPerValue(counts))) {
      Keep(g, c, Values(g, output), counts, rows);
      output.Reset();
      if (KeptEnough(c) || duckdb::TaskScheduler::ShouldYield()) {
        return EmitKept(g, c, output);
      }
    } else {
      return rows;
    }
  }
}

}  // namespace sdb::connector
