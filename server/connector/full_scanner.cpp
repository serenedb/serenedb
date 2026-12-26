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

#include "connector/full_scanner.h"

#include <absl/algorithm/container.h>

#include <cstring>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/vector/constant_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/formats/column/filter_selection.hpp>
#include <iresearch/index/docs_mask/docs_mask.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/filter/table_filter_functions.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/simd.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <limits>

namespace sdb::connector {
namespace {

constexpr size_t kNotLoaded = std::numeric_limits<size_t>::max();

}  // namespace

FullScanner::FullScanner(
  const irs::SegmentView& segment,
  std::span<const irs::ColumnstoreProjection> projections,
  std::span<const irs::ColFilterSpec> filters,
  std::span<const MultiColumnCheck> multi, duckdb::ClientContext* context,
  irs::ColFilterStateCache& states, bool share_payloads)
  : _ctx{std::make_shared<irs::ReadContext>(segment.Base().Reader())},
    _context{context} {
  _sel_data = std::make_shared<duckdb::SelectionData>(STANDARD_VECTOR_SIZE);
  _sel.Initialize(_sel_data);
  _multi.reserve(multi.size());
  for (const auto& check : multi) {
    auto& filter = _multi.emplace_back(MultiFilter{
      .filter = check.filter,
      .readers = check.readers,
      .windows = std::vector<irs::BlockWindow>(check.readers.size()),
      .loaded = std::vector<size_t>(check.readers.size(), kNotLoaded),
    });
    filter.stats.reserve(check.readers.size());
    for (const auto* reader : check.readers) {
      filter.stats.push_back(
        duckdb::BaseStatistics::CreateEmpty(reader->Type()));
    }
  }

  // `.col` filters (the score is computed, not stored -- never a bulk filter).
  _filters.Bind(segment, *_ctx, filters, *context, states);

  _bound.reserve(projections.size());
  for (const auto& projection : projections) {
    const auto* column_reader =
      segment.Column(static_cast<irs::field_id>(projection.column_id));
    if (!column_reader) {
      _absent.push_back(projection.output_slot);
      continue;
    }
    // A projected column that is also a filter column materializes as part of
    // its filter step (decode once into this slot, then Slice) -- record the
    // slot on the filter and don't scan it again below.
    if (!projection.IsExtract() &&
        _filters.AttachOutputSlot(
          static_cast<irs::field_id>(projection.column_id),
          projection.output_slot)) {
      continue;
    }
    auto& b = _bound.emplace_back();
    b.reader = column_reader;
    b.output_slot = projection.output_slot;
    if (projection.IsExtract()) {
      b.extract = std::make_unique<irs::ExtractBinding>();
      b.extract->Bind(*column_reader, *_ctx, projection.extract_path,
                      projection.extract_scan_type, context);
      continue;
    }
    const auto type_id = column_reader->Type().id();
    b.is_list_like = type_id == duckdb::LogicalTypeId::LIST ||
                     type_id == duckdb::LogicalTypeId::MAP;
    b.state = std::make_unique<irs::ColumnReader::ScanState>(
      share_payloads ? column_reader->InitScan(_ctx)
                     : column_reader->InitScan(*_ctx));
  }

  _filters.FinishBind();
}

duckdb::idx_t FullScanner::Filter(uint64_t start_row, duckdb::idx_t count,
                                  duckdb::DataChunk& output,
                                  const duckdb::SelectionVector* live,
                                  duckdb::idx_t live_count) {
  _selection = nullptr;
  if (count == 0) {
    return 0;
  }
  _scanned_end = std::max<uint64_t>(_scanned_end, start_row + count);
  SDB_IF_FAILURE("SearchIncludeFetchFault") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }

  if (live != nullptr) {
    if (live_count == 0) {
      return 0;
    }
    if (live_count == count) {
      live = nullptr;
    }
  }
  if (_filters.Empty()) {
    _selection = live;
    return live != nullptr ? live_count : count;
  }

  duckdb::idx_t survivors = live != nullptr ? live_count : count;
  _sel.Initialize(_sel_data);
  if (live != nullptr) {
    std::memcpy(_sel.data(), live->data(), survivors * sizeof(duckdb::sel_t));
  }
  survivors = _filters.FilterWindow(start_row, count, _sel, survivors, &output);
  if (survivors == 0) {
    return 0;
  }
  _filters.FinishOutputs(start_row, count, _sel, survivors, output);
  _selection = survivors == count ? nullptr : &_sel;
  return survivors;
}

void FullScanner::Project(uint64_t start_row, duckdb::idx_t count,
                          duckdb::idx_t survivors, duckdb::DataChunk& output) {
  SDB_ASSERT(survivors != 0);
  if (_selection == nullptr) {
    SDB_ASSERT(survivors == count);
    for (auto& b : _bound) {
      auto& out = output.data[b.output_slot];
      if (b.extract) {
        b.extract->MaterializeContiguous(start_row, count, out);
        continue;
      }
      if (b.is_list_like) {
        duckdb::ListVector::SetListSize(out, 0);
      }
      const auto cursor = b.reader->GatherCursor(*b.state);
      if (cursor != start_row) {
        SDB_ASSERT(cursor <= start_row);
        b.reader->Skip(*b.state, start_row - cursor);
      }
      SDB_ASSERT(
        duckdb::FlatVector::Validity(out).CheckAllValid(count, 0),
        "columnstore Scan requires an all-valid target; validity codec "
        "AND-combines into out_vec");
      b.reader->Scan(*b.state, out, count);
    }
    FillAbsent(output);
    return;
  }
  for (auto& b : _bound) {
    auto& out = output.data[b.output_slot];
    if (b.extract) {
      if (survivors == count) {
        b.extract->MaterializeContiguous(start_row, count, out);
      } else {
        b.extract->MaterializeSelected(start_row, *_selection, survivors, out);
      }
      continue;
    }
    if (b.is_list_like) {
      duckdb::ListVector::SetListSize(out, 0);
    }
    b.reader->GatherDense(*b.state, start_row, *_selection, survivors, count,
                          out);
  }
  FillAbsent(output);
}

bool FullScanner::CanSkipRepeats() {
  if (!_different.empty()) {
    return true;
  }
  const auto add = [&](const irs::ColumnReader& reader,
                       irs::ColumnReader::ScanState& state,
                       duckdb::idx_t output_slot) {
    const auto type = reader.Type().InternalType();
    if (reader.DataBlocks().empty() || reader.Patched() ||
        (!duckdb::TypeIsConstantSize(type) &&
         type != duckdb::PhysicalType::VARCHAR)) {
      return false;
    }
    _different.push_back(
      {.reader = &reader, .state = &state, .output_slot = output_slot});
    return true;
  };
  const bool can =
    !_filters.ComparesRows() &&
    absl::c_all_of(
      _filters.Cols(),
      [&](irs::ColFilterChain::Col& filter) {
        return !filter.nested &&
               (filter.output_slots.empty() ||
                add(*filter.reader, filter.scan, filter.output_slots.front()));
      }) &&
    absl::c_all_of(_bound, [&](const Binding& b) {
      return !b.extract && add(*b.reader, *b.state, b.output_slot);
    });
  if (!can) {
    _different.clear();
  }
  return can;
}

std::optional<FullScanner::DifferentRows> FullScanner::ScanDifferent(
  uint64_t start_row, uint64_t end_row, duckdb::DataChunk& output,
  absl::FunctionRef<void()> read_ahead) {
  if (start_row < _repeats_until) {
    return std::nullopt;
  }
  const bool one_column = _different.size() == 1;
  irs::ColFilterChain::Col* filter = nullptr;
  for (auto& column : _filters.Cols()) {
    if (column.verdict == duckdb::FilterPropagateResult::FILTER_ALWAYS_TRUE) {
      end_row = std::min<uint64_t>(end_row, column.checked.end);
    } else if (!filter && !column.output_slots.empty()) {
      filter = &column;
    } else {
      _repeats_until = column.checked.end;
      return std::nullopt;
    }
  }
  if (!filter) {
    read_ahead();
  }
  const auto rows =
    one_column ? ScanColumn(start_row, end_row, filter, output)
               : ScanColumns(start_row, end_row, filter, output, read_ahead);
  if (!rows) {
    return std::nullopt;
  }
  _scanned_end = std::max(_scanned_end, start_row + rows->scanned);
  for (const auto& column : _filters.Cols()) {
    for (size_t i = 1; i < column.output_slots.size(); ++i) {
      output.data[column.output_slots[i]].Reference(
        output.data[column.output_slots.front()]);
    }
  }
  FillAbsent(output);
  return rows;
}

std::optional<FullScanner::DifferentRows> FullScanner::ScanColumn(
  uint64_t start_row, uint64_t end_row, irs::ColFilterChain::Col* filter,
  duckdb::DataChunk& output) {
  const auto& column = _different.front();
  const auto& reader = *column.reader;
  auto& state = *column.state;
  auto& out = output.data[column.output_slot];
  const auto block = reader.Locate(start_row, state.window);
  if (start_row == block.begin && block.end <= end_row &&
      _whole_block != block.block) {
    _whole_block = block.block;
    _next_entry = 0;
    _entries =
      reader.Entries(state, start_row, filter ? filter->filter : nullptr,
                     filter ? filter->state : nullptr);
  }
  const bool whole = _whole_block == block.block;
  const bool has_entries = whole && _entries.different != 0;
  const auto& stats = reader.DataBlocks()[block.block].statistics;
  const auto runs = has_entries || (stats.CanHaveNull() && !whole)
                      ? irs::codecs::FrameRuns{}
                      : reader.Runs(state, start_row);
  if (!has_entries && runs.ends.empty()) {
    _repeats_until = block.end;
    return std::nullopt;
  }
  const bool null_row =
    stats.CanHaveNull() && start_row == block.begin &&
    !(has_entries && (_entries.complete || _next_entry != 0));
  const uint32_t room = STANDARD_VECTOR_SIZE - null_row;
  DifferentRows rows;
  if (has_entries) {
    rows.count = NextEntries(room, out);
    if (_next_entry == _entries.count) {
      rows.scanned = block.end - block.begin;
    }
  } else {
    rows = ReadRuns(column, runs, start_row, end_row, room, out);
  }
  if (null_row) {
    out.Flatten();
    duckdb::FlatVector::SetNull(out, rows.count++, true);
  }
  if (filter && !(has_entries && _entries.complete)) {
    rows.count = KeepPassing(*filter, rows.count, output);
  }
  return rows;
}

FullScanner::DifferentRows FullScanner::ReadRuns(
  const DifferentColumn& column, const irs::codecs::FrameRuns& runs,
  uint64_t begin, uint64_t end, uint32_t room, duckdb::Vector& output) {
  const auto shift = static_cast<uint32_t>(runs.begin - begin);
  const auto left = static_cast<uint32_t>(std::min(end, runs.end) - begin);
  const auto* ends = runs.ends.data();
  const auto* last = std::partition_point(
    ends, ends + std::min<size_t>(runs.ends.size(), room) - 1,
    [&](uint32_t run_end) { return run_end + shift < left; });
  const auto count = static_cast<duckdb::idx_t>(last - ends) + 1;
  column.reader->RunValues(*column.state, runs.first, {}, count, output);
  return {
    .scanned = std::min(*last + shift, left),
    .count = runs.values ? count : 0,
  };
}

duckdb::idx_t FullScanner::KeepPassing(irs::ColFilterChain::Col& filter,
                                       duckdb::idx_t count,
                                       duckdb::DataChunk& output) {
  duckdb::SelectionVector passed;
  auto kept = count;
  irs::FilterSelection(passed, output.data[filter.output_slots.front()],
                       *filter.state, count, kept);
  if (kept != count) {
    for (const auto& column : _different) {
      auto& out = output.data[column.output_slot];
      duckdb::FlatVector::SetSize(out, count);
      out.Slice(passed, kept);
    }
  }
  return kept;
}

duckdb::idx_t FullScanner::NextEntries(uint32_t room, duckdb::Vector& output) {
  const auto first = std::max(_entries.first, _next_entry);
  _next_entry = std::min(first + room, _entries.count);
  const auto count = _next_entry - first;
  if (_entries.dictionary) {
    output.Slice(_entries.dictionary->data, first, _next_entry);
  } else {
    const auto& column = _different.front();
    column.reader->EntryValues(*column.state, first, count, output);
  }
  return count;
}

std::optional<FullScanner::DifferentRows> FullScanner::JudgeRuns(
  irs::ColFilterChain::Col& filter, uint64_t begin, uint64_t end,
  double& passing) {
  auto& column =
    *absl::c_find_if(_different, [&](const DifferentColumn& different) {
      return different.reader == filter.reader;
    });
  const auto runs = column.reader->Runs(*column.state, begin);
  if (runs.ends.empty() || (runs.nulls && filter.state->can_throw) ||
      TooMany(runs.count, runs.end - runs.begin, passing)) {
    _repeats_until = runs.end;
    return std::nullopt;
  }
  if (!column.judged) {
    column.judged =
      std::make_unique<irs::ColumnReader::VectorScratch>(column.reader->Type());
  }
  auto& values = column.judged->Reset();
  auto rows =
    ReadRuns(column, runs, begin, end, STANDARD_VECTOR_SIZE - 1, values);
  if (runs.nulls) {
    values.Flatten();
    duckdb::FlatVector::SetNull(values, rows.count++, true);
  }
  duckdb::SelectionVector passed;
  auto kept = rows.count;
  irs::FilterSelection(passed, values, *filter.state, rows.count, kept);
  passing = static_cast<double>(kept) / rows.count;
  rows.count = kept;
  if (kept == 0) {
    Continue();
  }
  return rows;
}

bool FullScanner::TooMany(uint64_t runs, uint64_t rows, double passing) {
  const auto merging = runs * Instructions::kMergeRun;
  const auto reading =
    rows * (Instructions::kJudgeRow + passing * Instructions::kSelectRow);
  return 2 * runs > rows || merging > reading;
}

void FullScanner::Continue() {
  _stretch = std::min(2 * _stretch, kMostRows);
  _pause = STANDARD_VECTOR_SIZE;
}

void FullScanner::Pause(uint64_t begin, uint64_t end) {
  _repeats_until = std::max(end, begin + _pause);
  _pause = std::min(2 * _pause, kMostRows);
  _stretch = STANDARD_VECTOR_SIZE;
}

std::optional<FullScanner::DifferentRows> FullScanner::ScanColumns(
  uint64_t start_row, uint64_t end_row, irs::ColFilterChain::Col* filter,
  duckdb::DataChunk& output, absl::FunctionRef<void()> read_ahead) {
  if (_different.empty()) {
    return DifferentRows{.scanned = end_row - start_row, .count = 1};
  }
  if (start_row != _merged.next) {
    end_row = std::min(end_row, start_row + _stretch);
    double passing = 1;
    if (filter) {
      const auto judged = JudgeRuns(*filter, start_row, end_row, passing);
      if (!judged || judged->count == 0) {
        return judged;
      }
      read_ahead();
    }
    if (!MergeRuns(start_row, end_row, passing)) {
      return std::nullopt;
    }
  }
  const auto begin = static_cast<uint32_t>(start_row - _merged.begin);
  const auto& before = _merged.before;
  const auto fits =
    std::upper_bound(before.begin() + begin / kBits + 1, before.end(),
                     _merged.returned + STANDARD_VECTOR_SIZE) -
    before.begin() - 1;
  const auto count = before[fits] - _merged.returned;
  auto words = static_cast<uint32_t>(fits);
  while (_merged.ends[words - 1] == 0) {
    --words;
  }
  for (auto& column : _different) {
    auto& out = output.data[column.output_slot];
    if (!column.runs.values) {
      duckdb::ConstantVector::SetNull(out, duckdb::count_t(count));
      continue;
    }
    PickedBits ended{};
    const auto runs = _merged.Pick(column.ends, begin, words, ended);
    const auto last = count - 1;
    const auto inside = runs - (ended[last / kBits] >> (last % kBits) & 1);
    const bool one_value = inside == 0 && column.nulls.empty();
    const bool every_run_once = inside == last;
    column.reader->RunValues(
      *column.state, column.runs.first,
      one_value || every_run_once ? std::span<const uint64_t>{} : ended,
      one_value ? 1 : count, out);
    column.runs.first += runs;
    if (one_value) {
      out.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
    }
    if (!column.nulls.empty()) {
      PickedBits nulls{};
      _merged.Pick(column.nulls, begin, words, nulls);
      out.Flatten();
      auto& validity = duckdb::FlatVector::ValidityMutable(out);
      validity.EnsureWritable();
      for (size_t word = 0; word * kBits < count; ++word) {
        validity.GetData()[word] = ~nulls[word];
      }
    }
  }
  _merged.returned += count;
  const auto end = words * kBits - std::countl_zero(_merged.ends[words - 1]);
  _merged.next = fits + 1 == static_cast<ptrdiff_t>(before.size())
                   ? kNoRow
                   : _merged.begin + end;
  return DifferentRows{
    .scanned = end - begin,
    .count = filter ? KeepPassing(*filter, count, output) : count,
  };
}

uint32_t FullScanner::MergedRuns::Pick(std::span<const uint64_t> rows,
                                       uint32_t begin, uint32_t words,
                                       PickedBits& picked) const {
  if (rows.empty()) {
    return 0;
  }
  uint32_t bits = 0;
  uint32_t filled = 0;
  uint64_t filling = 0;
  for (auto word = begin / kBits; word != words; ++word) {
    const auto mask =
      word == begin / kBits ? ends[word] & irs::HeadMask(begin) : ends[word];
    if ((rows[word] & mask) == 0) {
      continue;
    }
    const auto found = irs::CompressBits(rows[word], mask);
    bits += std::popcount(found);
    const auto at = std::max(before[word], returned) - returned;
    const auto shift = at % kBits;
    picked[filled] = filling;
    filling = (filled == at / kBits ? filling : 0) | found << shift;
    filled = at / kBits;
    picked[filled] = filling;
    if (shift + std::popcount(mask) > kBits) {
      filling = found >> 1 >> (kBits - 1 - shift);
      ++filled;
    }
  }
  picked[filled] = filling;
  return bits;
}

bool FullScanner::MergeRuns(uint64_t begin, uint64_t end, double passing) {
  _merged.next = kNoRow;
  for (auto& column : _different) {
    auto& runs = column.runs;
    runs = column.reader->Runs(*column.state, begin);
    if (runs.ends.empty()) {
      _repeats_until = runs.end;
      return false;
    }
    if (TooMany(runs.count, runs.end - runs.begin, passing)) {
      Pause(begin, runs.end);
      return false;
    }
    end = std::min(end, runs.end);
  }
  const auto rows = static_cast<uint32_t>(end - begin);
  const auto words = irs::bitset::bits_to_words(rows);
  _merged.ends.assign(words, 0);
  for (auto& column : _different) {
    MarkRuns(column, begin, rows);
    MarkNulls(column, begin, rows);
  }
  _merged.ends.back() |= uint64_t{1} << ((rows - 1) % kBits);
  _merged.before.resize(words + 1);
  uint32_t total = 0;
  for (size_t word = 0; word != words; ++word) {
    _merged.before[word] = total;
    total += std::popcount(_merged.ends[word]);
  }
  _merged.before.back() = total;
  if (TooMany(total - 1, rows, passing)) {
    Pause(begin, end);
    return false;
  }
  _merged.begin = begin;
  _merged.returned = 0;
  Continue();
  return true;
}

void FullScanner::MarkRuns(DifferentColumn& column, uint64_t begin,
                           uint32_t rows) {
  const auto shift = static_cast<uint32_t>(column.runs.begin - begin) - 1;
  const auto run_ends = column.runs.ends;
  auto& ends = column.ends;
  ends.clear();
  if (run_ends.front() + shift >= rows) {
    return;
  }
  ends.assign(_merged.ends.size(), 0);
  constexpr size_t kMarks = 4;
  std::array<uint8_t, STANDARD_VECTOR_SIZE> marks;
  size_t run = 0;
  for (uint32_t row = 0; row < rows; row += STANDARD_VECTOR_SIZE) {
    const auto stop = std::min<uint32_t>(row + STANDARD_VECTOR_SIZE, rows);
    if (run == run_ends.size() || run_ends[run] + shift >= stop) {
      continue;
    }
    marks.fill(0);
    for (; run + kMarks <= run_ends.size() &&
           run_ends[run + kMarks - 1] + shift < stop;
         run += kMarks) {
      for (size_t i = 0; i < kMarks; ++i) {
        marks[run_ends[run + i] + shift - row] = 0xFF;
      }
    }
    for (; run < run_ends.size() && run_ends[run] + shift < stop; ++run) {
      marks[run_ends[run] + shift - row] = 0xFF;
    }
    for (uint32_t at = 0; at < stop - row; at += kBits) {
      const uint64_t bits = irs::simd::MoveMask(
        irs::simd::Load<irs::simd::I8x64>(marks.data() + at) < 0);
      ends[(row + at) / kBits] = bits;
      _merged.ends[(row + at) / kBits] |= bits;
    }
  }
}

void FullScanner::MarkNulls(DifferentColumn& column, uint64_t begin,
                            uint32_t rows) {
  auto& nulls = column.nulls;
  nulls.clear();
  if (!column.runs.nulls || !column.runs.values) {
    return;
  }
  const auto& validity = *column.reader->Validity();
  if (!column.null_state.ctx) {
    column.null_state = validity.InitScan(*_ctx);
  }
  nulls.assign(_merged.ends.size(), ~uint64_t{0});
  validity.ValidRows(column.null_state, begin, rows, nulls.data());
  uint64_t next = 0;
  for (auto word = nulls.size(); word-- != 0;) {
    const auto null = ~nulls[word];
    _merged.ends[word] |= null ^ (null >> 1 | next << 63);
    nulls[word] = null;
    next = null;
  }
}

uint64_t FullScanner::MultiDeadUntil(uint64_t row) {
  uint64_t dead_end = 0;
  for (auto& multi : _multi) {
    if (multi.live_begin <= row && row < multi.live_end) {
      continue;
    }
    auto end = std::numeric_limits<uint64_t>::max();
    const bool covered =
      absl::c_all_of(multi.readers, [&](const irs::ColumnReader* reader) {
        return row < reader->RowCount();
      });
    if (!covered) {
      continue;
    }
    for (size_t i = 0; i != multi.readers.size(); ++i) {
      const auto* reader = multi.readers[i];
      auto& window = multi.windows[i];
      window = reader->Locate(row, window);
      end = std::min<uint64_t>(end, window.end);
      if (multi.loaded[i] != window.block) {
        multi.stats[i].Copy(reader->DataBlocks()[window.block].statistics);
        multi.loaded[i] = window.block;
      }
    }
    if (irs::ZoneDead(duckdb::ExpressionFilter::CheckExpressionStatistics(
          *_context, *multi.filter->expr, multi.stats))) {
      dead_end = std::max(dead_end, end);
    } else {
      multi.live_begin = row;
      multi.live_end = end;
    }
  }
  return dead_end;
}

void FullScanner::FillAbsent(duckdb::DataChunk& output) const {
  for (const auto slot : _absent) {
    auto& out = output.data[slot];
    out.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
    duckdb::ConstantVector::SetNull(out, true);
  }
}

duckdb::idx_t FullScanner::Scan(uint64_t start_row, duckdb::idx_t count,
                                duckdb::DataChunk& output,
                                const duckdb::SelectionVector* live,
                                duckdb::idx_t live_count) {
  const auto survivors = Filter(start_row, count, output, live, live_count);
  if (survivors != 0) {
    Project(start_row, count, survivors, output);
  }
  return survivors;
}

void ScanLiveRows(duckdb::ClientContext& context,
                  const irs::SegmentView& segment, uint64_t begin, uint64_t end,
                  std::span<const irs::ColumnstoreProjection> projections,
                  irs::ColFilterStateCache& filter_states,
                  duckdb::SelectionVector& live, duckdb::DataChunk& chunk,
                  absl::FunctionRef<bool(duckdb::DataChunk&, uint64_t,
                                         std::span<const duckdb::sel_t>)>
                    visit) {
  SDB_ASSERT(begin <= end && end <= segment.Docs());
  FullScanner scanner{segment,  projections,   {},   {},
                      &context, filter_states, false};
  const bool has_mask = static_cast<bool>(segment.Deleted());
  auto mask = irs::MakeGenericDocsMask(segment.Deleted());
  for (uint64_t row = begin; row < end; row += STANDARD_VECTOR_SIZE) {
    const auto take = std::min<uint64_t>(STANDARD_VECTOR_SIZE, end - row);
    chunk.Reset();
    const auto produced = scanner.Scan(row, take, chunk);
    SDB_ASSERT(produced == take, "unfiltered scan produced fewer rows");
    chunk.SetChildCardinality(produced);
    std::span<const duckdb::sel_t> kept;
    if (has_mask) {
      const duckdb::idx_t keep = mask.FillLive(row, produced, live.data());
      if (keep == 0) {
        continue;
      }
      if (keep != produced) {
        chunk.Slice(live, keep);
        kept = {live.data(), keep};
      }
    }
    if (!visit(chunk, row, kept)) {
      return;
    }
  }
}

}  // namespace sdb::connector
