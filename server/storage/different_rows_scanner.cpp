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

#include "server/storage/different_rows_scanner.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <functional>
#include <numeric>
#include <span>
#include <utility>

#include "iresearch/formats/column/codecs/numeric/kernels.hpp"
#include "iresearch/formats/column/filter/window_rows.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"

namespace sdb::connector {
namespace {

using irs::codecs::FrameRuns;
using Column = DifferentRowsScanner::Column;

constexpr uint32_t kBits = irs::BitsRequired<uint64_t>();

constexpr uint64_t kRowsPerRun = 2;
constexpr uint64_t kWalkedPerRow = 4;
constexpr uint64_t kRowsPerChunk = STANDARD_VECTOR_SIZE * 3 / 4;
constexpr double kEveryRow = 1.5;
constexpr uint64_t kRunsPerListed = 4;

bool TooMany(uint64_t runs, uint64_t rows, double effort) {
  return kRowsPerRun * runs + rows / kWalkedPerRow > effort * rows;
}

bool TooMany(const FrameRuns& runs, double effort) {
  return TooMany(runs.first + runs.ends.size(), runs.end - runs.begin, effort);
}

DifferentRows RunsUntil(const FrameRuns& runs, uint64_t begin, uint64_t end,
                        duckdb::idx_t most) {
  const auto stop = std::min(end, runs.end) - runs.begin;
  const auto ends = runs.ends.first(std::min<size_t>(runs.ends.size(), most));
  const auto last =
    std::partition_point(ends.begin(), ends.end() - 1,
                         [&](uint32_t run_end) { return run_end < stop; });
  return {
    .scanned = runs.begin + std::min<uint64_t>(*last, stop) - begin,
    .count = static_cast<duckdb::idx_t>(last - ends.begin()) + 1,
  };
}

std::optional<DifferentRows> ReadRuns(Column& column, uint64_t begin,
                                      uint64_t end,
                                      duckdb::TableFilterState* filter,
                                      duckdb::idx_t most, duckdb::Vector& out) {
  DifferentRows rows;
  while (rows.count < most && begin + rows.scanned != end) {
    const auto row = begin + rows.scanned;
    const auto runs = column.reader->Runs(column.state, row, filter);
    if (!runs) {
      return std::nullopt;
    }
    if (runs->begin > row) {
      rows.scanned = std::min(runs->begin, end) - begin;
      continue;
    }
    const auto read = RunsUntil(*runs, row, end, most - rows.count);
    column.reader->RunValues(column.state,
                             {.first = runs->first, .count = read.count}, out,
                             rows.count);
    rows.scanned += read.scanned;
    rows.count += read.count;
  }
  return rows;
}

void ReadNulls(Column& column, uint64_t begin, uint64_t rows) {
  column.valid.clear();
  if (!column.reader->NullsApart(column.block.block)) {
    return;
  }
  const auto words = irs::math::DivCeil64(rows, kBits);
  if (!column.stats->CanHaveNoNull()) {
    column.valid.assign(words + 1, 0);
    return;
  }
  column.valid.assign(words + 1, ~uint64_t{0});
  column.reader->ValidRows(column.state, begin, rows, column.valid.data());
}

void MarkRuns(Column& column, uint64_t begin, uint32_t rows,
              std::span<uint64_t> merged) {
  const auto run_ends = column.runs.ends;
  const auto offset = static_cast<uint32_t>(begin - column.runs.begin);
  column.ends.clear();
  if (run_ends.front() > offset + rows) {
    return;
  }
  column.ends.resize(merged.size());
  uint32_t run = 0;
  for (uint32_t row = 0; row < rows; row += STANDARD_VECTOR_SIZE) {
    const auto count = std::min<uint32_t>(STANDARD_VECTOR_SIZE, rows - row);
    auto* const ended = column.ends.data() + row / kBits;
    if (run != run_ends.size() && run_ends[run] <= offset + row + count) {
      run = irs::codecs::numeric::MarkRunEnds(run_ends, run, offset + row,
                                              count, ended);
    } else {
      std::fill_n(ended, irs::math::DivCeil64(count, kBits), uint64_t{0});
    }
  }
  for (size_t word = 0; word != merged.size(); ++word) {
    merged[word] |= column.ends[word];
  }
}

void MarkNulls(const Column& column, std::span<uint64_t> merged) {
  for (size_t word = 0; word + 1 < column.valid.size(); ++word) {
    const auto valid = column.valid[word];
    const auto next = valid >> 1 | column.valid[word + 1] << (kBits - 1);
    merged[word] |= valid ^ next;
  }
}

struct PickedBits {
  bool operator[](uint32_t row) const {
    return words[row / kBits] >> row % kBits & 1;
  }

  std::array<uint64_t, STANDARD_VECTOR_SIZE / kBits + 1> words{};
  uint32_t count = 0;
};

PickedBits PickMerged(std::span<const uint64_t> bits,
                      std::span<const uint64_t> merged,
                      std::span<const uint32_t> before) {
  PickedBits picked;
  for (size_t word = 0; word != merged.size() && !bits.empty(); ++word) {
    if (bits[word] == 0) {
      continue;
    }
    const auto found = irs::CompressBits(bits[word], merged[word]);
    const auto at = before[word] - before[0];
    picked.words[at / kBits] |= found << at % kBits;
    picked.words[at / kBits + 1] |= found >> 1 >> (kBits - 1 - at % kBits);
    picked.count += std::popcount(found);
  }
  return picked;
}

std::optional<Column> OpenColumn(const irs::ColumnReader* reader,
                                 const irs::ScanColumn& output,
                                 irs::ReadContext& ctx) {
  const irs::ColumnPatch* patch = nullptr;
  if (reader->Patched()) {
    patch =
      irs::utils::downCast<irs::PatchedColumnReader>(*reader).Patch().get();
    reader = reader->PatchBase();
  }
  const auto type = reader->Type().InternalType();
  if (reader->DataBlocks().empty() || (!duckdb::TypeIsConstantSize(type) &&
                                       type != duckdb::PhysicalType::VARCHAR)) {
    return std::nullopt;
  }
  Column column{
    .reader = reader,
    .state = reader->InitScan(ctx),
    .patch = patch,
  };
  column.state.column = output;
  return column;
}

uint64_t WordAt(std::span<const uint64_t> words, uint64_t row) {
  const auto word = row / kBits;
  const auto shift = row % kBits;
  return words[word] >> shift | words[word + 1] << 1 << (kBits - 1 - shift);
}

void SetRows(std::span<uint64_t> words, uint32_t begin, uint32_t end) {
  const auto first = begin / kBits;
  const auto last = (end - 1) / kBits;
  const auto head = irs::HeadMask(begin);
  const auto tail = irs::TailMask(end);
  const bool in_one_word = first == last;
  words[first] |= in_one_word ? head & tail : head;
  words[last] |= in_one_word ? head & tail : tail;
  for (auto word = first + 1; word < last; ++word) {
    words[word] = ~uint64_t{0};
  }
}

uint32_t ListRuns(std::span<const uint64_t> ends,
                  std::span<const uint64_t> rows, std::span<uint32_t> runs) {
  auto* run = runs.data();
  uint32_t before = 0;
  for (size_t word = 0; word != rows.size(); ++word) {
    const auto ended = ends.empty() ? uint64_t{0} : ends[word];
    irs::ForEachSetBit(rows[word], [&](uint32_t row) IRS_FORCE_INLINE {
      *run++ = before + std::popcount(ended & ((uint64_t{1} << row) - 1));
    });
    before += std::popcount(ended);
  }
  return before;
}

}  // namespace

std::unique_ptr<DifferentRowsScanner> DifferentRowsScanner::Create(
  const irs::SegmentView& segment,
  std::span<const irs::ColumnstoreProjection> projections,
  irs::ReadContext& ctx,
  std::span<irs::ColumnReader::CodesPlace> unread_codes) {
  std::unique_ptr<DifferentRowsScanner> scanner{
    new DifferentRowsScanner{ctx, segment.Deleted()}};
  for (size_t i = 0; i != projections.size(); ++i) {
    const auto& projection = projections[i];
    const auto* reader =
      segment.Column(static_cast<irs::field_id>(projection.column_id));
    if (!reader) {
      continue;
    }
    auto column = projection.IsExtract()
                    ? std::nullopt
                    : OpenColumn(reader, projection.output, ctx);
    if (!column) {
      return nullptr;
    }
    column->slot = projection.output_slot;
    if (projections.size() == 1) {
      column->state.unread_codes = &unread_codes[i];
    }
    scanner->_columns.push_back(std::move(*column));
  }
  return scanner;
}

bool DifferentRowsScanner::SetFilters(uint64_t& end,
                                      std::span<Filter> filters) {
  _filtered.clear();
  _unselected.resize(filters.size());
  for (size_t i = 0; i != filters.size(); ++i) {
    const auto& filter = filters[i];
    if (filter.nested) {
      return false;
    }
    end = std::min<uint64_t>(end, filter.checked.end);
    if (filter.verdict == duckdb::FilterPropagateResult::FILTER_ALWAYS_TRUE) {
      continue;
    }
    auto column = absl::c_find_if(_columns, [&](const Column& candidate) {
      return absl::c_linear_search(filter.output_slots, candidate.slot);
    });
    auto& unselected = _unselected[i];
    if (column == _columns.end() && !unselected) {
      unselected = OpenColumn(filter.reader, filter.column, _ctx);
      if (!unselected) {
        return false;
      }
    }
    auto* filtered = column == _columns.end() ? &*unselected : &*column;
    SDB_ASSERT(!absl::c_linear_search(_filtered, filtered));
    filtered->filter = filter.column_state;
    _filtered.push_back(filtered);
  }
  return true;
}

bool DifferentRowsScanner::StopAtUpdatedRow(uint64_t begin, uint64_t& end) {
  const auto is_near = [&](const Column& column) {
    if (!column.patch) {
      return false;
    }
    auto row = begin;
    auto updated = column.patch->NextRow(row, end);
    while (updated < std::min(row + STANDARD_VECTOR_SIZE, end)) {
      row += STANDARD_VECTOR_SIZE;
      updated = column.patch->NextRow(row, end);
    }
    if (row != begin) {
      _resume_at = row;
      return true;
    }
    end = updated;
    return false;
  };
  return absl::c_none_of(_columns, is_near) &&
         absl::c_none_of(_filtered,
                         [&](auto* column) { return is_near(*column); });
}

std::optional<DifferentRows> DifferentRowsScanner::Scan(
  uint64_t begin, uint64_t end, duckdb::idx_t most, std::span<Filter> filters,
  duckdb::DataChunk& output, absl::FunctionRef<void()> read_ahead) {
  if (!SetFilters(end, filters)) {
    _resume_at = end;
    return std::nullopt;
  }
  LocateBlocks(begin, end);
  const auto blocks_end = end;
  if (!StopAtUpdatedRow(begin, end)) {
    return std::nullopt;
  }
  const auto rows = ScanBlocks(begin, end, most, output, read_ahead);
  if (!rows) {
    _resume_at =
      _read_until > begin ? _read_until : std::max(_resume_at, blocks_end);
    return std::nullopt;
  }
  _pause = 0;
  if (rows->count != 0) {
    WriteConstants(begin, rows->count, output);
  }
  return rows;
}

void DifferentRowsScanner::LocateBlocks(uint64_t begin, uint64_t& end) {
  const auto locate = [&](Column& column) {
    column.block = column.reader->Locate(begin, column.state.window);
    column.stats = &column.reader->DataBlocks()[column.block.block].statistics;
    end = std::min(end, column.block.end);
  };
  _changing.clear();
  _constant.clear();
  for (auto& column : _columns) {
    locate(column);
    const auto& block = column.reader->DataBlocks()[column.block.block];
    const bool constant =
      !column.stats->CanHaveNoNull() ||
      (!column.stats->CanHaveNull() &&
       block.codec->type == duckdb::CompressionType::COMPRESSION_CONSTANT);
    (constant ? _constant : _changing).push_back(&column);
  }
  for (auto* column : _filtered) {
    locate(*column);
  }
}

std::optional<DifferentRows> DifferentRowsScanner::ScanBlocks(
  uint64_t begin, uint64_t end, duckdb::idx_t most, duckdb::DataChunk& output,
  absl::FunctionRef<void()> read_ahead) {
  if (_filtered.empty()) {
    read_ahead();
  }
  if (_changing.empty() && _filtered.empty()) {
    return DifferentRows{
      .scanned = end - begin,
      .count = DeletedIn(begin, end) != end - begin,
    };
  }
  if (GivesValuesOnce(begin, end)) {
    return ScanColumn(*_changing.front(), begin, end, most, output);
  }
  return ScanColumns(begin, end, most, output, read_ahead);
}

bool DifferentRowsScanner::GivesValuesOnce(uint64_t begin, uint64_t end) const {
  const auto is_other = [&](auto* column) { return column != _changing[0]; };
  if (_changing.size() != 1 || absl::c_any_of(_filtered, is_other)) {
    return false;
  }
  const auto& column = *_changing.front();
  const auto& block = column.block;
  return DeletedIn(block.begin, block.end) == 0 &&
         (!column.reader->NullsApart(block.block) ||
          _whole.block == block.begin ||
          (begin == block.begin && end == block.end));
}

void DifferentRowsScanner::WriteConstants(uint64_t begin, duckdb::idx_t count,
                                          duckdb::DataChunk& output) {
  for (auto* column : _constant) {
    auto& out = output.data[column->slot];
    if (!column->stats->CanHaveNoNull()) {
      duckdb::ConstantVector::SetNull(out, duckdb::count_t(count));
      continue;
    }
    column->reader->Runs(column->state, begin);
    column->reader->RunValues(column->state, {.count = 1}, out, 0);
    out.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  }
}

std::optional<DifferentRows> DifferentRowsScanner::ScanColumn(
  Column& column, uint64_t begin, uint64_t end, duckdb::idx_t most,
  duckdb::DataChunk& output) {
  const auto& block = column.block;
  const auto& stats = *column.stats;
  auto* const filter = _filtered.empty() ? nullptr : column.filter;
  auto& out = output.data[column.slot];
  bool null_row = false;
  if (_whole.block != begin && begin == block.begin && end == block.end) {
    _whole = {
      .block = begin,
      .entries = column.reader->Entries(column.state, begin, filter),
    };
    null_row = stats.CanHaveNull() && !_whole.entries.complete;
  }
  const auto& entries = _whole.entries;
  const bool lists = _whole.block == block.begin && entries.total != 0;
  const auto room =
    std::min<duckdb::idx_t>(most, STANDARD_VECTOR_SIZE - null_row);
  DifferentRows rows;
  if (lists) {
    rows.count = std::min<duckdb::idx_t>(room, entries.count - _whole.given);
    column.reader->EntryValues(column.state, _whole.given, rows.count, out);
    _whole.given += rows.count;
    rows.scanned = _whole.given == entries.count ? block.end - begin : 0;
  } else if (!stats.CanHaveNoNull()) {
    rows.scanned = end - begin;
  } else if (const auto read =
               ReadRuns(column, begin, end, filter, room, out)) {
    rows = *read;
  } else {
    return std::nullopt;
  }
  if (null_row) {
    duckdb::FlatVector::SetNull(out, rows.count++, true);
  }
  if (filter && !(lists && entries.complete)) {
    duckdb::SelectionVector passed;
    auto kept = rows.count;
    filter->executor->FilterSelection(passed, out, rows.count, kept);
    if (kept != rows.count) {
      duckdb::FlatVector::SetSize(out, rows.count);
      out.Slice(passed, kept);
    }
    rows.count = kept;
  }
  return rows;
}

std::optional<DifferentRows> DifferentRowsScanner::ScanColumns(
  uint64_t begin, uint64_t end, duckdb::idx_t most, duckdb::DataChunk& output,
  absl::FunctionRef<void()> read_ahead) {
  if (_changing.empty()) {
    most = 1;
  }
  const bool marks = !_filtered.empty() || DeletedIn(begin, end) != 0;
  if (!marks) {
    _live.clear();
    _live_end = 0;
  }
  DifferentRows rows;
  for (auto row = begin; row != end && rows.count < most;
       row = begin + rows.scanned) {
    if (row != _rest_at || _merged_end > end) {
      if (marks && row >= _live_end && !MarkLive(row, end)) {
        break;
      }
      if (const auto live = NextLive(row); live != row) {
        rows.scanned = std::min(live, end) - begin;
        continue;
      }
      if (!_filtered.empty()) {
        read_ahead();
      }
      const auto room = most - rows.count;
      auto stop =
        std::min(end, row + STANDARD_VECTOR_SIZE + room * _rows_per_run);
      if (marks) {
        stop = EndOfLive(row, std::min(stop, _live_end));
      }
      if (!MergeRuns(row, stop)) {
        break;
      }
    }
    if (!WriteMerged(output, rows)) {
      break;
    }
  }
  if (rows.scanned == 0) {
    if (_read_until <= begin) {
      _resume_at = end + _pause;
      _pause = 2 * _pause + end - begin;
      _rows_per_run = 0;
    }
    return std::nullopt;
  }
  for (const auto* column : _changing) {
    const bool one_value = column->first_end == column->last_end;
    if (rows.count != 0 && one_value && column->valid.empty()) {
      auto& out = output.data[column->slot];
      out.BufferMutable().SetVectorSizeOnly(1);
      out.FlattenAndSetConstant();
    }
  }
  if (_changing.empty() && rows.count != 0) {
    rows.scanned = end - begin;
  }
  rows.count = DropDead(rows.count, output);
  return rows;
}

bool DifferentRowsScanner::MarkLive(uint64_t begin, uint64_t end) {
  _live.clear();
  _live_begin = begin;
  _live_end = end;
  if (DeletedIn(begin, end) != 0) {
    const auto words = irs::math::DivCeil64(end - begin, kBits);
    _live.resize(words + 1);
    _deleted->Words(begin / kBits, _live);
    for (size_t word = 0; word != words; ++word) {
      _live[word] = ~WordAt(_live, begin % kBits + word * kBits);
    }
  }
  for (auto* column : _filtered) {
    const auto rows = static_cast<uint32_t>(_live_end - begin);
    const bool few_rows =
      !_live.empty() && 4 * irs::CountBitRange(_live.data(), 0, rows) < rows;
    for (auto row = NextLive(begin); row != _live_end; row = NextLive(row)) {
      const auto judged = KeepPassing(*column, row, few_rows);
      if (judged == 0) {
        _live_end = begin;
        return false;
      }
      row += judged;
      if (column == _filtered.front()) {
        _live_end = row;
      }
    }
  }
  return true;
}

uint64_t DifferentRowsScanner::KeepPassing(Column& column, uint64_t begin,
                                           bool few_rows) {
  auto& filter = *column.filter;
  const bool nulls_apart = column.reader->NullsApart(column.block.block);
  const auto runs = column.reader->Runs(
    column.state, begin, nulls_apart ? nullptr : &filter, few_rows);
  const bool every_value_is_live = _live.empty() && !nulls_apart;
  if (!runs || TooMany(*runs, kEveryRow) ||
      (filter.can_throw && !every_value_is_live)) {
    return 0;
  }
  const auto judged =
    runs->begin > begin
      ? DifferentRows{.scanned = std::min(_live_end, runs->begin) - begin}
      : RunsUntil(*runs, begin, _live_end, STANDARD_VECTOR_SIZE - 1);
  const auto rows = static_cast<uint32_t>(judged.scanned);
  ReadNulls(column, begin, rows);
  irs::codecs::PickedRuns picked{.first = runs->first, .count = judged.count};
  const auto first = static_cast<uint32_t>(begin - _live_begin);
  if (few_rows &&
      irs::CountBitRange(_live.data(), first, first + rows) < judged.count) {
    ListLive(*runs, begin, begin + rows);
    picked.count = _picked.size();
    picked.runs = _picked;
  }
  duckdb::SelectionVector passed;
  auto kept = picked.count;
  bool nulls_pass = false;
  if (nulls_apart ||
      !column.reader->FilterRuns(column.state, picked, filter, passed, kept)) {
    auto& values = irs::ResetScratch(
      column.judged, column.state.column.Type(column.reader->Type()));
    column.reader->RunValues(column.state, picked, values, 0);
    if (nulls_apart) {
      duckdb::FlatVector::SetNull(values, kept++, true);
    }
    filter.executor->FilterSelection(passed, values, kept, kept);
    nulls_pass =
      nulls_apart && kept != 0 && passed.get_index(kept - 1) == picked.count;
    kept -= nulls_pass;
  }
  const auto words = irs::math::DivCeil64(rows, kBits);
  _passing.assign(words + 1, 0);
  if (kept != 0 && kept == picked.count) {
    SetRows(_passing, 0, rows);
  } else {
    const auto offset = static_cast<uint32_t>(begin - runs->begin);
    for (duckdb::idx_t i = 0; i != kept; ++i) {
      const auto at = passed.get_index_unsafe(i);
      const auto run = picked.runs.empty() ? at : picked.runs[at];
      const auto from = run == 0 ? 0 : runs->ends[run - 1] - offset;
      SetRows(_passing, from, std::min(rows, runs->ends[run] - offset));
    }
  }
  for (size_t word = 0; nulls_apart && word != words; ++word) {
    const auto valid = column.valid[word];
    _passing[word] =
      (_passing[word] & valid) | (nulls_pass ? ~valid : uint64_t{0});
  }
  if (_live.empty()) {
    std::swap(_live, _passing);
  } else {
    absl::c_transform(_passing, _passing.begin(), std::bit_not{});
    _passing[words - 1] &= irs::TailMask(rows);
    irs::ClearBlock(_live.data(), first, _passing.data(), words);
  }
  return rows;
}

void DifferentRowsScanner::ListLive(const FrameRuns& runs, uint64_t begin,
                                    uint64_t end) {
  _picked.clear();
  size_t run = 0;
  for (auto row = begin; row < end;
       row = NextLive(std::min(end, runs.begin + runs.ends[run]))) {
    run = irs::GallopIndex(run, runs.ends.size(), [&](size_t next) {
      return runs.begin + runs.ends[next] <= row;
    });
    _picked.push_back(static_cast<uint32_t>(run));
  }
}

uint64_t DifferentRowsScanner::NextLive(uint64_t row) const {
  if (_live.empty() || row == _live_end) {
    return row;
  }
  const auto next = irs::NextSetBit(
    _live.data(), static_cast<uint32_t>(row - _live_begin), _live.size());
  return std::min(_live_end, _live_begin + next);
}

uint64_t DifferentRowsScanner::EndOfLive(uint64_t row, uint64_t end) const {
  while (row < end && NextLive(row) < row + STANDARD_VECTOR_SIZE) {
    row += STANDARD_VECTOR_SIZE;
  }
  return std::min(row, end);
}

bool DifferentRowsScanner::MergeRuns(uint64_t begin, uint64_t end) {
  for (auto* column : _changing) {
    const auto runs = column->reader->Runs(column->state, begin);
    if (!runs || TooMany(*runs, kEveryRow)) {
      _read_until = runs && _rows_per_run != 0 ? runs->end : 0;
      return false;
    }
    column->runs = *runs;
    end = std::min(end, runs->end);
  }
  const auto rows = static_cast<uint32_t>(end - begin);
  _merged.assign(irs::math::DivCeil64(rows, kBits), 0);
  for (auto* column : _changing) {
    MarkRuns(*column, begin, rows, _merged);
    ReadNulls(*column, begin, rows);
    MarkNulls(*column, _merged);
  }
  _merged.back() |= uint64_t{1} << ((rows - 1) % kBits);
  const auto live = KeepLive(begin);
  _merged_before.resize(_merged.size() + 1);
  _merged_before.front() = 0;
  std::transform_inclusive_scan(
    _merged.begin(), _merged.end(), _merged_before.begin() + 1, std::plus{},
    [](uint64_t ends) { return static_cast<uint32_t>(std::popcount(ends)); });
  double effort = kEveryRow;
  if (!_filtered.empty()) {
    const auto chunks = irs::math::DivCeil64(rows, STANDARD_VECTOR_SIZE);
    const bool begun =
      _rows_per_run != 0 && begin != _filtered.front()->block.begin;
    effort = std::min(
      1.0, static_cast<double>(live.rows + kRowsPerChunk * chunks) / rows);
    effort = std::min(begun ? 2 * effort : effort, kEveryRow);
  }
  const auto runs = _live.empty() ? _merged_before.back() : live.runs;
  if (TooMany(runs - 1, rows, effort)) {
    return false;
  }
  _rows_per_run = rows / _merged_before.back();
  _merged_begin = begin;
  _merged_end = end;
  _rest_at = begin;
  _rest = 0;
  return true;
}

DifferentRowsScanner::Live DifferentRowsScanner::KeepLive(uint64_t begin) {
  Live live;
  _live_ends.clear();
  _lists = false;
  if (_live.empty()) {
    return live;
  }
  _live_ends.resize(_merged.size());
  uint64_t runs = 0;
  unsigned long long carry = 0;
  for (size_t word = 0; word != _merged.size(); ++word) {
    const auto left = WordAt(_live, begin - _live_begin + word * kBits);
    const auto ends = _merged[word];
    const auto carried = __builtin_addcll(left & ~ends, ~ends, carry, &carry);
    _live_ends[word] = ends & (left | carried);
    runs += std::popcount(ends);
    live.runs += std::popcount(_live_ends[word]);
    live.rows += std::popcount(left);
  }
  _lists = kRunsPerListed * live.runs < runs;
  if (_lists) {
    std::swap(_merged, _live_ends);
    _live_ends.clear();
  }
  return live;
}

bool DifferentRowsScanner::WriteMerged(duckdb::DataChunk& output,
                                       DifferentRows& rows) {
  const auto before = std::span{_merged_before}.subspan(_rest);
  const auto fits =
    std::upper_bound(before.begin() + 1, before.end(),
                     before[0] + STANDARD_VECTOR_SIZE - rows.count) -
    1;
  const auto count = *fits - before[0];
  if (count == 0) {
    return false;
  }
  const auto rest = [&](std::span<const uint64_t> bits) {
    return bits.empty() ? bits : bits.subspan(_rest);
  };
  const auto merged = rest(_merged).first(fits - before.begin());
  const bool all = *fits == before.back();
  for (auto* column : _changing) {
    auto& out = output.data[column->slot];
    auto& runs = column->runs;
    irs::codecs::PickedRuns picked{.first = runs.first, .count = count};
    PickedBits ended;
    uint32_t first = 0;
    uint32_t last = 0;
    uint32_t passed = 0;
    if (!_lists) {
      ended = PickMerged(rest(column->ends), merged, before);
      passed = ended.count;
      last = passed - ended[count - 1];
      if (last + 1 != count) {
        picked.ended = ended.words;
      }
      if (last == 0 && column->valid.empty() && rows.count == 0 && !all) {
        picked.count = 1;
      }
    } else {
      _picked.resize(count);
      passed = ListRuns(rest(column->ends), merged, _picked);
      picked.runs = _picked;
      first = _picked.front();
      last = _picked.back();
    }
    if (rows.count == 0) {
      column->first_end = runs.begin + runs.ends[first];
    }
    column->last_end = runs.begin + runs.ends[last];
    column->reader->RunValues(column->state, picked, out, rows.count);
    if (!column->valid.empty()) {
      auto valid = PickMerged(rest(column->valid), merged, before);
      duckdb::FlatVector::ValidityMutable(out).SliceInPlace(
        duckdb::ValidityMask{valid.words.data(), count}, rows.count, 0, count);
    }
    runs.first += passed;
    runs.ends = runs.ends.subspan(passed);
  }
  if (!_live_ends.empty()) {
    auto live = PickMerged(rest(_live_ends), merged, before);
    _live_rows.SliceInPlace(duckdb::ValidityMask{live.words.data(), count},
                            rows.count, 0, count);
  }
  _rest += merged.size();
  auto until = _merged_end;
  if (!all) {
    auto last = _rest - 1;
    while (_merged[last] == 0) {
      --last;
    }
    until =
      _merged_begin + (last + 1) * kBits - std::countl_zero(_merged[last]);
  }
  rows.scanned += until - _rest_at;
  rows.count += count;
  _rest_at = all ? kNone : until;
  return all;
}

duckdb::idx_t DifferentRowsScanner::DropDead(duckdb::idx_t count,
                                             duckdb::DataChunk& output) {
  if (_live_rows.CheckAllValid(count)) {
    return count;
  }
  duckdb::SelectionVector live{STANDARD_VECTOR_SIZE};
  const auto kept = live.SelectMask(_live_rows.GetData(), count);
  _live_rows.Reset();
  for (const auto* column : _changing) {
    auto& out = output.data[column->slot];
    duckdb::FlatVector::SetSize(out, count);
    out.Slice(live, kept);
  }
  return kept;
}

}  // namespace sdb::connector
