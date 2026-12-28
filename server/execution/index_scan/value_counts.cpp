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
#include <limits>
#include <memory>
#include <ranges>
#include <span>
#include <utility>

#include "iresearch/formats/column/codecs/dictionary_block.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/index_scan/frequent_values.hpp"
#include "server/execution/index_scan/state.hpp"
#include "server/execution/index_scan/table_filter_iterator.hpp"
#include "server/storage/full_scanner.hpp"

namespace sdb::connector {
namespace {

const irs::ColumnReader* CountedColumn(const ScanGlobalState& g, uint32_t seg) {
  SDB_ASSERT(g.cs_projections.size() == 1);
  return g.reader[seg].Column(g.cs_projections.front().column_id);
}

duckdb::Vector& Values(const ScanGlobalState& g, duckdb::DataChunk& chunk) {
  return chunk.data[g.cs_projections.front().output_slot];
}

duckdb::Vector& Counts(const ScanGlobalState& g, duckdb::DataChunk& chunk) {
  return chunk.data[g.value_count_output_idx];
}

bool CountsBlock(const irs::ColumnReader& column, size_t block) noexcept {
  const auto& meta = column.DataBlocks()[block];
  return !column.Patched() &&
         irs::codecs::CountsTexts(meta.codec->type, meta.tuple_count);
}

bool HasPlainRows(const irs::ColumnReader& column, size_t block) noexcept {
  return !CountsBlock(column, block) &&
         column.DataBlocks()[block].codec->type !=
           duckdb::CompressionType::COMPRESSION_CONSTANT;
}

bool SharesRows(const irs::ColumnReader& column, size_t block) noexcept {
  return HasPlainRows(column, block) &&
         column.DataBlocks()[block].tuple_count > STANDARD_VECTOR_SIZE;
}

duckdb::TableFilterState* ValueFilter(const ScanGlobalState& g,
                                      ColScanLocalState& l) {
  const auto& active = l.seg_cls.active;
  if (active.size() != 1) {
    return nullptr;
  }
  const auto& only = active.front();
  if (only.field != g.cs_projections.front().column_id ||
      !only.row_fields.empty() || only.row_gather || only.is_dynamic) {
    return nullptr;
  }
  auto& state = l.filter_states.State(*g.client_context, *only.filter);
  return state.can_throw ? nullptr : &state;
}

irs::codecs::DictionaryBlock& OpenDictionary(const irs::ColumnReader& column,
                                             irs::ColumnReader::ScanState& scan,
                                             uint64_t row) {
  if (scan.opened_block != scan.window.block || row < scan.window.begin ||
      row >= scan.window.end) {
    column.Skip(scan, row - column.GatherCursor(scan));
    column.Scan(scan, irs::ResetScratch(scan.scanned, column.Type()), 0);
  }
  return irs::utils::downCast<irs::codecs::DictionaryBlock>(
    *scan.st.scan_state);
}

void NextBlock(const ScanGlobalState& g, ColScanLocalState& l) {
  auto& c = l.counter;
  auto& scanner = *l.scanner;
  scanner.KeepEveryRow(false);
  const auto row = l.doc_cursor;
  const auto* column = CountedColumn(g, l.unit.seg);
  if (!column || column->DataBlocks().empty()) {
    c.window = {.begin = row, .end = l.doc_end};
    c.counts_block = false;
    return;
  }
  c.window = column->Locate(row);
  c.counts_block = CountsBlock(*column, c.window.block);
  c.accepted = 0;
  if (!g.plain_rows.empty() && SharesRows(*column, c.window.block)) {
    l.doc_cursor = std::min<uint64_t>(c.window.end, l.doc_end);
    return;
  }
  auto* filter = c.counts_block ? ValueFilter(g, l) : nullptr;
  if (!filter || scanner.DeadUntil(row) > row) {
    return;
  }
  auto& block = OpenDictionary(*column, scanner.OnlyColumn(row), row);
  const auto accepted = block.FilterEntries(*filter);
  if (accepted == 0) {
    l.doc_cursor = std::min<uint64_t>(c.window.end, l.doc_end);
  } else {
    c.accepted = accepted;
    scanner.KeepEveryRow(2 * accepted >= block.EntryCount());
  }
}

bool KeepFew(ColScanLocalState& l, const ColRows& rows, size_t most) {
  auto& c = l.counter;
  const auto* selection = l.scanner->Selection();
  if (c.block || !selection || l.scanner->FiltersOutput() ||
      rows.kept >= irs::codecs::kSparseRows ||
      c.few_rows.size() + rows.kept > most) {
    return false;
  }
  const auto first = static_cast<duckdb::sel_t>(rows.first - c.window.begin);
  for (duckdb::idx_t i = 0; i != rows.kept; ++i) {
    c.few_rows.push_back(first + selection->get_index(i));
  }
  return true;
}

void CountRows(const ScanGlobalState& g, ColScanLocalState& l,
               const ColRows& rows) {
  auto& c = l.counter;
  if (!c.block) {
    c.block = &OpenDictionary(*CountedColumn(g, l.unit.seg),
                              l.scanner->OnlyColumn(rows.first), rows.first);
    c.counts.assign(
      duckdb::AlignValue<size_t, kCountsAlignment>(c.block->EntryCount()), 0);
  }
  if (!c.few_rows.empty()) {
    const duckdb::SelectionVector few{c.few_rows.data(), c.few_rows.size()};
    c.block->CountRows(0, c.few_rows.back() + 1, &few, c.few_rows.size(),
                       c.counts.data());
    c.few_rows.clear();
  }
  c.block->CountRows(rows.first - c.window.begin, rows.count,
                     l.scanner->Selection(), rows.kept, c.counts.data());
}

void SetCounts(const ScanGlobalState& g, duckdb::DataChunk& output,
               duckdb::idx_t values, int64_t rows_of_each) {
  auto& counts = Counts(g, output);
  counts.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  *duckdb::ConstantVector::GetData<int64_t>(counts) = rows_of_each;
  output.SetChildCardinality(values);
}

void ProjectRows(const ScanGlobalState& g, ColScanLocalState& l,
                 const ColRows& rows, duckdb::DataChunk& output) {
  l.scanner->Project(rows.first, rows.count, rows.kept, output);
  if (Values(g, output).GetVectorType() ==
      duckdb::VectorType::CONSTANT_VECTOR) {
    SetCounts(g, output, 1, rows.kept);
  } else {
    SetCounts(g, output, rows.kept, 1);
  }
}

void ProjectFew(const ScanGlobalState& g, ColScanLocalState& l,
                duckdb::DataChunk& output) {
  auto& c = l.counter;
  auto& scan = l.scanner->OnlyColumn(c.window.begin + c.few_rows.back());
  const auto same_vector = [](duckdb::sel_t row, duckdb::sel_t next) {
    return row / STANDARD_VECTOR_SIZE == next / STANDARD_VECTOR_SIZE;
  };
  duckdb::idx_t count = 0;
  for (auto rows : c.few_rows | std::views::chunk_by(same_vector)) {
    const duckdb::SelectionVector few{rows.data(), rows.size()};
    CountedColumn(g, l.unit.seg)
      ->GatherScatter(scan, c.window.begin, few, rows.size(), Values(g, output),
                      count);
    count += rows.size();
  }
  SetCounts(g, output, count, 1);
  c.few_rows.clear();
}

enum class Counted : uint8_t {
  Nothing,
  Rows,
  Block,
};

Counted CountNext(ScanGlobalState& g, ColScanLocalState& l,
                  duckdb::DataChunk& output, size_t most_few) {
  auto& c = l.counter;
  auto& scanner = *l.scanner;
  c.block = nullptr;
  c.rows_seen = 0;
  for (;;) {
    const auto end = std::min<uint64_t>(c.window.end, l.doc_end);
    while (const auto rows = NextColRows(g, l, end, output)) {
      l.doc_cursor += rows.count;
      c.rows_seen += rows.count;
      l.produced_rows += rows.kept;
      if (!c.counts_block) {
        ProjectRows(g, l, rows, output);
        return Counted::Rows;
      }
      if (!KeepFew(l, rows, most_few)) {
        CountRows(g, l, rows);
      } else if (c.few_rows.size() >
                 STANDARD_VECTOR_SIZE - irs::codecs::kSparseRows) {
        ProjectFew(g, l, output);
        return Counted::Rows;
      }
      if (scanner.FiltersOutput() && !scanner.KeepsEveryRow()) {
        output.Reset();
      }
    }
    if (!c.few_rows.empty()) {
      ProjectFew(g, l, output);
      return Counted::Rows;
    }
    if (c.block) {
      if (scanner.KeepsEveryRow()) {
        l.produced_rows -= c.block->DropRejected(c.counts);
      }
      return Counted::Block;
    }
    if (l.doc_cursor == l.doc_end) {
      return Counted::Nothing;
    }
    NextBlock(g, l);
  }
}

duckdb::idx_t ReadEntries(const ScanGlobalState& g, ValueCounter& c,
                          const auto& counts, duckdb::DataChunk& output) {
  const auto count =
    std::min<size_t>(c.entries.size() - c.next_entry, STANDARD_VECTOR_SIZE);
  if (count == 0) {
    c.entries.clear();
    c.next_entry = 0;
    return 0;
  }
  auto* entries = c.entries.data() + c.next_entry;
  auto* rows = duckdb::FlatVector::GetDataMutable<int64_t>(Counts(g, output));
  for (size_t i = 0; i != count; ++i) {
    rows[i] = counts[entries[i]];
  }
  c.block->ReadEntries(duckdb::SelectionVector{entries, count}, count,
                       Values(g, output));
  c.next_entry += count;
  output.SetChildCardinality(count);
  return count;
}

void AddNulls(TopValues& top, uint64_t nulls) {
  if (nulls != 0) {
    top.nulls.fetch_add(nulls, std::memory_order_relaxed);
  }
}

void AddValues(const ScanGlobalState& g, ColScanLocalState& l,
               duckdb::DataChunk& values) {
  auto& top = *g.top_values;
  AddNulls(top,
           top.frequent->Add(l.worker, Values(g, values), Counts(g, values)));
  values.Reset();
}

void AddEntries(const ScanGlobalState& g, ColScanLocalState& l,
                const auto& counts, duckdb::DataChunk& scratch) {
  while (ReadEntries(g, l.counter, counts, scratch) != 0) {
    AddValues(g, l, scratch);
  }
}

const PlainRows* ClaimPlainRows(ScanGlobalState& g) {
  const auto i = g.next_plain.fetch_add(1, std::memory_order_relaxed);
  return i < g.plain_rows.size() ? &g.plain_rows[i] : nullptr;
}

bool ReadPlainRows(ScanGlobalState& g, ColScanLocalState& l,
                   const PlainRows& plain, duckdb::DataChunk& output) {
  g.client_context->InterruptCheck();
  l.Classify(g, plain.seg);
  if (l.seg_cls.segment_dead) {
    return false;
  }
  l.unit.seg = plain.seg;
  l.ahead_check = l.projected_until = std::numeric_limits<uint64_t>::max();
  OpenColRows(g, l, plain.begin, plain.end);
  l.scanner->KeepEveryRow(false);
  const auto rows = NextColRows(g, l, plain.end, output);
  if (!rows) {
    return false;
  }
  l.produced_rows += rows.kept;
  ProjectRows(g, l, rows, output);
  return true;
}

StagePiece CountPiece(ScanGlobalState& g, ColScanLocalState& l,
                      duckdb::DataChunk& scratch) {
  auto& c = l.counter;
  auto& top = *g.top_values;
  g.client_context->InterruptCheck();
  if (top.frequent->GivesUp()) {
    return c.keeps_blocks ? StagePiece::NoneLeft : StagePiece::Quit;
  }
  if (!l.has_unit && !NextColUnit(g, l)) {
    const bool stays = c.keeps_blocks || !top.frequent->IsSmall() ||
                       top.waits_for_plain++ < g.plain_rows.size();
    return stays ? StagePiece::NoneLeft : StagePiece::Quit;
  }
  switch (CountNext(g, l, scratch, irs::codecs::kSparseRows - 1)) {
    case Counted::Nothing:
      FinishUnit(g, l);
      break;
    case Counted::Rows:
      AddValues(g, l, scratch);
      break;
    case Counted::Block:
      AddNulls(top, std::exchange(c.counts[0], 0));
      c.keeps_blocks |= top.frequent->AddBlock(
        l.worker,
        {
          .seg = l.unit.seg,
          .block = static_cast<uint32_t>(c.window.block),
          .rows_seen = c.rows_seen,
          .texts = c.accepted != 0 ? c.accepted : c.counts.size(),
          .text_size = c.block->TextBytes() / c.block->EntryCount(),
        },
        c.counts, c.entries);
      if (!top.frequent->GivesUp()) {
        AddEntries(g, l, c.counts, scratch);
      }
      break;
  }
  return StagePiece::Done;
}

void OpenBlock(const ScanGlobalState& g, ValueCounter& c,
               const CountedBlock& block) {
  const auto& column = *CountedColumn(g, block.seg);
  const auto row = column.DataBlockFirstRow(block.block);
  auto& scan = c.scan;
  if (!scan || scan->seg != block.seg ||
      row < column.GatherCursor(scan->state)) {
    scan = std::make_unique<ValueCounter::Scan>(g.reader[block.seg], column,
                                                block.seg);
  }
  c.block = &OpenDictionary(column, scan->state, row);
}

CountedBlock* ClaimBlock(const ScanGlobalState& g, ScanStage& stage) {
  g.client_context->InterruptCheck();
  const auto blocks = g.top_values->frequent->Blocks();
  const auto i = stage.next.fetch_add(1, std::memory_order_relaxed);
  return i < blocks.size() ? &blocks[i] : nullptr;
}

StagePiece AddPiece(ScanGlobalState& g, ColScanLocalState& l,
                    duckdb::DataChunk& scratch) {
  auto& frequent = *g.top_values->frequent;
  if (frequent.GivesUp()) {
    return StagePiece::NoneLeft;
  }
  if (auto* block = ClaimBlock(g, g.top_values->added)) {
    frequent.ListFrequent(*block, l.counter.entries);
    if (!l.counter.entries.empty()) {
      OpenBlock(g, l.counter, *block);
      AddEntries(g, l, block->counts, scratch);
    }
    return StagePiece::Done;
  }
  const auto* plain = ClaimPlainRows(g);
  if (!plain) {
    return StagePiece::NoneLeft;
  }
  if (ReadPlainRows(g, l, *plain, scratch)) {
    AddValues(g, l, scratch);
  }
  return StagePiece::Done;
}

StagePiece FindPiece(const ScanGlobalState& g, ValueCounter& c) {
  const auto* block = ClaimBlock(g, g.top_values->found);
  if (!block) {
    return StagePiece::NoneLeft;
  }
  if (block->least_added > 1) {
    auto& frequent = *g.top_values->frequent;
    frequent.ListOpen(c.open, c.texts);
    c.found.resize(c.open.size());
    OpenBlock(g, c, *block);
    c.block->FindEntries(c.texts, block->counts, block->least_added - 1,
                         c.found.data());
    frequent.AddFound(*block, c.open, c.found);
  }
  return StagePiece::Done;
}

std::vector<PlainRows> ListPlainRows(const ScanGlobalState& g) {
  std::vector<PlainRows> shared;
  for (uint32_t seg = 0; seg != g.reader.size(); ++seg) {
    const auto* column = CountedColumn(g, seg);
    const auto blocks = column ? column->DataBlocks().size() : 0;
    for (size_t block = 0; block != blocks; ++block) {
      if (!SharesRows(*column, block)) {
        continue;
      }
      const auto first = column->DataBlockFirstRow(block);
      const auto end = first + column->DataBlocks()[block].tuple_count;
      for (auto row = first; row < end; row += STANDARD_VECTOR_SIZE) {
        shared.push_back(
          {seg, row, std::min<uint64_t>(row + STANDARD_VECTOR_SIZE, end)});
      }
    }
  }
  return shared;
}

bool Chooses(const ScanGlobalState& g, uint64_t counted_rows) {
  const auto& spec = g.Bind().value_counts;
  if (spec.limit == 0) {
    return spec.minimum > 1;
  }
  const auto can_choose = [&](uint64_t rows) {
    return FrequentValues::ChosenAtOnce(spec.limit, rows / 2) != 0;
  };
  if (can_choose(STANDARD_VECTOR_SIZE)) {
    return true;
  }
  uint64_t chosen_from = 0;
  for (uint32_t seg = 0; seg != g.reader.size(); ++seg) {
    const auto* column = CountedColumn(g, seg);
    const auto blocks = column ? column->DataBlocks().size() : 0;
    for (size_t block = 0; block != blocks; ++block) {
      const auto rows = column->DataBlocks()[block].tuple_count;
      chosen_from += CountsBlock(*column, block) && can_choose(rows) ? rows : 0;
    }
  }
  return 2 * chosen_from >= counted_rows;
}

void PlanParts(TopValues& top) {
  top.block_parts = top.finds ? 0 : top.frequent->Blocks().size();
  top.parts = top.block_parts + 1 +
              top.frequent->Candidates().size() / STANDARD_VECTOR_SIZE;
}

void EndCounting(ScanGlobalState& g) {
  SDB_IF_FAILURE("top_values_cut_fails") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  auto& top = *g.top_values;
  top.cuts = top.frequent->SetThresholds();
  const bool all_added = top.frequent->Blocks().empty() && g.plain_rows.empty();
  if (top.cuts && all_added) {
    top.cuts = top.frequent->FindCandidates();
  }
  PlanParts(top);
}

void EndAdding(TopValues& top) {
  SDB_IF_FAILURE("top_values_last_add_fails") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  top.finds = top.frequent->FindCandidates();
  PlanParts(top);
}

void EndFinding() {
  SDB_IF_FAILURE("top_values_last_search_fails") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
}

duckdb::idx_t EmitCandidates(const ScanGlobalState& g,
                             std::span<CountedValue* const> candidates,
                             duckdb::DataChunk& output) {
  auto count = std::min<size_t>(candidates.size(), STANDARD_VECTOR_SIZE);
  auto* texts =
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(Values(g, output));
  auto* counts = duckdb::FlatVector::GetDataMutable<int64_t>(Counts(g, output));
  for (size_t i = 0; i != count; ++i) {
    texts[i] = candidates[i]->value;
    counts[i] = candidates[i]->count.load(std::memory_order_relaxed);
  }
  const auto nulls = g.top_values->nulls.load(std::memory_order_relaxed);
  if (nulls != 0 && count != STANDARD_VECTOR_SIZE) {
    duckdb::FlatVector::SetNull(Values(g, output), count, true);
    counts[count++] = nulls;
  }
  return count;
}

duckdb::idx_t EmitParts(const ScanGlobalState& g, ValueCounter& c,
                        duckdb::DataChunk& output) {
  auto& top = *g.top_values;
  for (;;) {
    if (const auto count = ReadEntries(g, c, c.counts, output)) {
      return count;
    }
    if (std::exchange(c.emits, false) && ++top.emitted == top.parts) {
      top.frequent.reset();
    }
    const auto part = top.next_part.fetch_add(1, std::memory_order_relaxed);
    if (part >= top.parts) {
      return 0;
    }
    c.emits = true;
    if (part < top.block_parts) {
      const auto& block = top.frequent->Blocks()[part];
      ListEntries<uint8_t>(block.counts, c.entries, 1, block.least_added - 1);
      if (!c.entries.empty()) {
        c.counts.assign(block.counts.begin(), block.counts.end());
        OpenBlock(g, c, block);
      }
      continue;
    }
    const auto candidates = top.frequent->Candidates().subspan(
      size_t{part - top.block_parts} * STANDARD_VECTOR_SIZE);
    if (const auto count = EmitCandidates(g, candidates, output)) {
      return count;
    }
  }
}

}  // namespace

duckdb::idx_t EmitValueCounts(ScanGlobalState& g, ColScanLocalState& l,
                              duckdb::DataChunk& output) {
  auto& c = l.counter;
  for (;;) {
    if (const auto count = ReadEntries(g, c, c.counts, output)) {
      return count;
    }
    g.client_context->InterruptCheck();
    switch (CountNext(g, l, output, STANDARD_VECTOR_SIZE)) {
      case Counted::Nothing:
        return 0;
      case Counted::Rows:
        return output.size();
      case Counted::Block:
        ListEntries<uint32_t>(c.counts, c.entries, 1);
        break;
    }
  }
}

bool PassPlainRows(ScanGlobalState& g, ColScanLocalState& l,
                   duckdb::DataChunk& output) {
  const auto* top = g.top_values.get();
  const bool decided = !top || (top->counted.barrier.Passed() &&
                                (!top->cuts || top->added.barrier.Passed()));
  if (!decided) {
    return false;
  }
  while (const auto* plain = ClaimPlainRows(g)) {
    if (ReadPlainRows(g, l, *plain, output)) {
      return true;
    }
  }
  return false;
}

void InitValueCounts(ScanGlobalState& g, duckdb::ClientContext& context) {
  const auto& spec = g.Bind().value_counts;
  SDB_ASSERT(!g.in_order && !g.Bind().partitions_to_scan);
  uint64_t rows = 0;
  uint64_t plain = 0;
  bool shares_rows = false;
  irs::TextBlocks counted;
  for (uint32_t seg = 0; seg != g.reader.size(); ++seg) {
    const auto* column = CountedColumn(g, seg);
    if (!column) {
      continue;
    }
    rows += g.reader[seg].Docs();
    const auto& texts = column->CountedTexts();
    plain += g.reader[seg].Docs() - texts.constant_rows;
    if (!column->Patched()) {
      counted.count += texts.count;
      counted.rows += texts.rows;
      plain -= texts.rows;
    }
    shares_rows |= column->Patched() || texts.other_rows != 0;
  }
  if (16 * plain >= rows) {
    return;
  }
  if (shares_rows) {
    g.plain_rows = ListPlainRows(g);
  }
  if (counted.count != 0 && Chooses(g, counted.rows)) {
    g.top_values = std::make_unique<TopValues>();
    g.top_values->frequent.emplace(context, spec.limit, spec.minimum, rows,
                                   counted.count, counted.rows, plain,
                                   g.workers);
  }
}

duckdb::idx_t EmitTopValues(duckdb::TableFunctionInput& input,
                            ScanGlobalState& g, ColScanLocalState& l,
                            duckdb::DataChunk& output) {
  auto& c = l.counter;
  auto& top = *g.top_values;
  const auto count = [&] { return CountPiece(g, l, output); };
  const auto end_counting = [&] { EndCounting(g); };
  if (!RunStage(input, top.counted, l.in_stage, count, end_counting)) {
    return 0;
  }
  const auto add = [&] { return AddPiece(g, l, output); };
  const auto end_adding = [&] { EndAdding(top); };
  if (top.cuts && !RunStage(input, top.added, l.in_stage, add, end_adding)) {
    return 0;
  }
  const auto find = [&] { return FindPiece(g, c); };
  if (top.finds && !RunStage(input, top.found, l.in_stage, find, EndFinding)) {
    return 0;
  }
  return EmitParts(g, c, output);
}

}  // namespace sdb::connector
