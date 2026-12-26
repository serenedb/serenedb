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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/vector/constant_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/execution/frequent_values.hpp>
#include <iresearch/formats/column/codecs/dictionary_block.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/filter_selection.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/index/table_filter_iterator.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <limits>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "connector/full_scanner.hpp"
#include "connector/scan/scan_state.hpp"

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
  return irs::utils::downCast<irs::codecs::DictionaryBlock>(
    *state.st.scan_state);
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
  return !c.joined && (rows <= irs::codecs::kSparseRows ||
                       (kept <= irs::codecs::kSparseRows * vectors &&
                        rows * vectors <= 2 * kept));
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
  c.block_id = window.block;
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
  if (const auto nulls = std::exchange(c.nulls, 0)) {
    const auto one = duckdb::count_t(1);
    Keep(
      g, c, duckdb::Vector{duckdb::Value{Values(g, output).GetType()}, one},
      duckdb::Vector{duckdb::Value::BIGINT(static_cast<int64_t>(nulls)), one},
      1);
  }
  duckdb::DataChunk kept;
  kept.Move(c.kept);
  c.kept_vectors = 0;
  if (kept.size() != 0) {
    SDB_IF_FAILURE("top_values_kept_rows_fail") {
      THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
    }
    Values(g, output).Reference(kept.data[0]);
    Counts(g, output).Reference(kept.data[1]);
  }
  return kept.size();
}

constexpr uint64_t SourceOf(uint32_t seg, size_t block) noexcept {
  return uint64_t{seg} << 32 | block;
}

irs::codecs::DictionaryBlock& OpenSource(const ScanGlobalState& g,
                                         ValueCounter& c, uint64_t source) {
  const auto seg = static_cast<uint32_t>(source >> 32);
  c.block =
    &OpenDictionary(g, c, seg,
                    CountedColumn(g.reader[seg], g)
                      ->DataBlockFirstRow(static_cast<uint32_t>(source)));
  return *c.block;
}

void AddValues(const ScanGlobalState& g, ColScanLocalState& l,
               const duckdb::Vector& values, duckdb::idx_t count,
               auto&& rows_of) {
  auto& frequent = *g.value_cut->values;
  auto& worker = frequent.GetWorker(l.worker);
  duckdb::UnifiedVectorFormat format;
  values.ToUnifiedFormat(format);
  const auto* data =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
  for (duckdb::idx_t i = 0; i != count; ++i) {
    const auto at = format.sel->get_index(i);
    if (format.validity.RowIsValid(at)) {
      frequent.Add(worker, data[at], rows_of(i));
    } else {
      l.counter.nulls += rows_of(i);
    }
  }
}

void AddPicked(const ScanGlobalState& g, ColScanLocalState& l,
               const auto& counts) {
  auto& c = l.counter;
  auto& picked = g.value_cut->values->GetWorker(l.worker).entries;
  for (size_t done = 0; done != picked.size();) {
    const auto count =
      std::min<size_t>(picked.size() - done, STANDARD_VECTOR_SIZE);
    auto* entries = picked.data() + done;
    auto& values = Picked(g, c);
    c.block->ReadEntries(duckdb::SelectionVector{entries, count}, count,
                         values);
    AddValues(g, l, values, count,
              [&](size_t i) { return counts[entries[i]]; });
    done += count;
  }
}

void Join(const ScanGlobalState& g, ColScanLocalState& l) {
  auto& c = l.counter;
  auto& cut = *g.value_cut;
  if (std::exchange(c.joined, true)) {
    return;
  }
  cut.joins.store(true, std::memory_order_relaxed);
  duckdb::DataChunk kept;
  kept.Move(c.kept);
  c.kept_vectors = 0;
  if (kept.size() != 0) {
    const auto* counts = duckdb::FlatVector::GetData<int64_t>(kept.data[1]);
    uint64_t rows = 0;
    AddValues(g, l, kept.data[0], kept.size(), [&](size_t i) {
      rows += counts[i];
      return counts[i];
    });
    cut.values->AddMissed(rows);
  }
}

void AddRows(const ScanGlobalState& g, ColScanLocalState& l,
             duckdb::DataChunk& rows, duckdb::idx_t count) {
  auto& c = l.counter;
  const auto& values = Values(g, rows);
  const auto& counts = Counts(g, rows);
  const auto each = RowsPerValue(counts);
  if (FewRows(c, count * each)) {
    Keep(g, c, values, counts, count);
    auto& frequent = *g.value_cut->values;
    frequent.Miss(count * each);
    if (KeptEnough(c)) {
      frequent.GiveUp();
    }
    return;
  }
  Join(g, l);
  AddValues(g, l, values, count, [&](size_t) { return each; });
}

StageShare CountUnits(duckdb::TableFunctionInput& input, ScanGlobalState& g,
                      ColScanLocalState& l, duckdb::DataChunk& scratch) {
  static constexpr uint32_t kCounted = uint32_t{1} << 31;
  auto& cut = *g.value_cut;
  auto& c = l.counter;
  if (cut.counting.fetch_add(1, std::memory_order_acq_rel) >= kCounted) {
    return StageShare::None;
  }
  auto& frequent = *cut.values;
  auto& worker = frequent.GetWorker(l.worker);
  bool leaves = false;
  while (!leaves && frequent.HasRoom(worker) &&
         (l.has_unit || NextColUnit(g, l))) {
    g.client_context->InterruptCheck();
    if (cut.joins.load(std::memory_order_relaxed)) {
      Join(g, l);
    }
    if (const auto rows = CountNext(g, l, scratch)) {
      AddRows(g, l, scratch, rows);
      scratch.Reset();
    } else if (c.block) {
      Join(g, l);
      c.nulls += std::exchange(c.counts[0], 0);
      frequent.AddBlock(worker, SourceOf(l.unit.seg, c.block_id), c.counts);
      AddPicked(g, l, c.counts);
    } else {
      FinishUnit(g, l);
    }
    leaves = LeavesStage(input, cut.counted);
  }
  g.units.Finished(std::exchange(l.finished, 0));
  auto counting = cut.counting.fetch_sub(1, std::memory_order_acq_rel) - 1;
  const bool last = counting == 0 &&
                    (g.units.Done() || !frequent.HasRoom(worker)) &&
                    cut.counting.compare_exchange_strong(
                      counting, kCounted, std::memory_order_acq_rel);
  return last                  ? StageShare::Last
         : c.joined && !leaves ? StageShare::Some
                               : StageShare::None;
}

duckdb::idx_t EmitCut(ScanGlobalState& g, ColScanLocalState& l,
                      duckdb::DataChunk& output) {
  auto& cut = *g.value_cut;
  auto& c = l.counter;
  for (;;) {
    if (const auto kept = EmitEntries(g, c, output)) {
      return kept;
    }
    if (c.emits && cut.emitted.barrier.Arrive(cut.parts)) {
      cut.values.reset();
    }
    const auto part = cut.emitted.next.fetch_add(1, std::memory_order_relaxed);
    c.emits = part < cut.parts;
    if (!c.emits) {
      return 0;
    }
    if (part < cut.rests) {
      const auto& block = cut.values->blocks[part];
      irs::codecs::ListEntries<uint8_t>(
        block.counts, 1, static_cast<uint8_t>(block.added - 1), c.entries);
      c.next = 0;
      if (!c.entries.empty()) {
        c.counts.assign(block.counts.begin(), block.counts.end());
        OpenSource(g, c, block.source);
      }
      continue;
    }
    const auto values = std::span{cut.values->candidates}.subspan(
      size_t{part - cut.rests} * STANDARD_VECTOR_SIZE);
    const auto count = std::min<size_t>(values.size(), STANDARD_VECTOR_SIZE);
    auto* texts =
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(Values(g, output));
    auto* counts =
      duckdb::FlatVector::GetDataMutable<int64_t>(Counts(g, output));
    for (size_t i = 0; i != count; ++i) {
      texts[i] = values[i]->value;
      counts[i] =
        static_cast<int64_t>(values[i]->count.load(std::memory_order_relaxed));
    }
    if (count != 0) {
      return count;
    }
  }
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

void InitValueCut(ScanGlobalState& g, duckdb::ClientContext& context) {
  const auto& spec = g.Bind().value_counts;
  if (spec.limit == 0 && spec.minimum <= 1) {
    return;
  }
  uint64_t rows = 0;
  uint64_t plain_rows = 0;
  uint64_t values = 0;
  for (const auto& segment : g.reader) {
    rows += segment.Docs();
    const auto* column = CountedColumn(segment, g);
    if (!column || column->DataBlocks().empty()) {
      plain_rows += segment.Docs();
      continue;
    }
    const auto& blocks = column->DataBlocks();
    for (size_t block = 0; block != blocks.size(); ++block) {
      const auto block_rows = blocks[block].tuple_count;
      plain_rows += CountsBlock(*column, block) ? 0 : block_rows;
      values += std::min<uint64_t>(2 * spec.limit, block_rows);
    }
  }
  if (plain_rows * 8 > rows) {
    return;
  }
  g.value_cut = std::make_unique<ValueCut>();
  g.value_cut->values.emplace(context, spec.limit, spec.minimum, values,
                              g.workers);
}

duckdb::idx_t EmitValueCut(duckdb::TableFunctionInput& input,
                           ScanGlobalState& g, ColScanLocalState& l,
                           duckdb::DataChunk& output) {
  auto& cut = *g.value_cut;
  auto& c = l.counter;
  const auto pass_on = [&](uint32_t rests) {
    cut.rests = rests;
    cut.parts = rests + 1 +
                static_cast<uint32_t>(cut.values->candidates.size() /
                                      STANDARD_VECTOR_SIZE);
  };
  const auto fail = [&](uint32_t i) {
    if (i + 1 == cut.blocks) {
      THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
    }
  };
  const auto finish_count = [&] {
    SDB_IF_FAILURE("top_values_cut_fails") {
      THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
    }
    cut.cuts = cut.values->Cut();
    cut.blocks = static_cast<uint32_t>(cut.values->blocks.size());
    pass_on(cut.blocks);
  };
  const bool counted = RunStage(
    input, cut.counted, [&] { return CountUnits(input, g, l, output); },
    finish_count);
  if (input.async_result.GetResultType() != duckdb::AsyncResultType::IMPLICIT) {
    return 0;
  }
  c.joined = false;
  if (const auto kept = EmitKept(g, c, output); kept != 0 || !counted) {
    return kept;
  }
  const auto add = [&](uint32_t i) {
    SDB_IF_FAILURE("top_values_last_add_fails") { fail(i); }
    auto& frequent = *cut.values;
    auto& worker = frequent.GetWorker(l.worker);
    if (!frequent.HasRoom(worker)) {
      return;
    }
    auto& block = frequent.blocks[i];
    frequent.PickFrequent(worker, block);
    if (!worker.entries.empty()) {
      OpenSource(g, c, block.source);
      AddPicked(g, l, block.counts);
    }
  };
  const auto finish_add = [&] {
    cut.finds = cut.values->FindCandidates();
    pass_on(cut.finds ? 0 : cut.blocks);
  };
  if (cut.cuts && !RunStage(input, g, cut.added, cut.blocks, add, finish_add)) {
    return 0;
  }
  const auto find = [&](uint32_t i) {
    SDB_IF_FAILURE("top_values_last_search_fails") { fail(i); }
    auto& frequent = *cut.values;
    const auto& block = frequent.blocks[i];
    if (block.added > 1) {
      c.found.resize(frequent.candidates.size());
      OpenSource(g, c, block.source)
        .FindEntries(frequent.candidate_values, c.found.data());
      frequent.AddFound(block, c.found.data());
    }
  };
  if (cut.finds && !RunStage(input, g, cut.found, cut.blocks, find, [] {})) {
    return 0;
  }
  return EmitCut(g, l, output);
}

}  // namespace sdb::connector
