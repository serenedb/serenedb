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
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"

namespace sdb::connector {
namespace {

using irs::codecs::FrameRuns;
using Column = DifferentRowsScanner::Column;

constexpr uint32_t kBits = irs::BitsRequired<uint64_t>();
constexpr uint64_t kMostRowsPerRun = 255;
constexpr uint64_t kLongestPause = 1024 * STANDARD_VECTOR_SIZE;

struct Instructions {
  static constexpr double kJudgeRow = 4;
  static constexpr double kFetchRow = 60;
  static constexpr double kMergeRun = 21;
};

bool TooMany(uint64_t runs, uint64_t rows, double passing) {
  const auto merging = runs * Instructions::kMergeRun;
  const auto reading =
    rows * (Instructions::kJudgeRow + passing * Instructions::kFetchRow);
  return 5 * runs > 2 * rows || merging > reading;
}

bool TooMany(const FrameRuns& runs, double passing) {
  return TooMany(runs.first + runs.ends.size(), runs.end - runs.begin, passing);
}

DifferentRows ReadRuns(Column& column, const FrameRuns& runs, uint64_t begin,
                       uint64_t end, duckdb::idx_t most, duckdb::Vector& out,
                       duckdb::idx_t at) {
  const auto stop = std::min(end, runs.end) - runs.begin;
  const auto ends = runs.ends.first(std::min<size_t>(runs.ends.size(), most));
  const auto last =
    std::partition_point(ends.begin(), ends.end() - 1,
                         [&](uint32_t run_end) { return run_end < stop; });
  const auto count = static_cast<duckdb::idx_t>(last - ends.begin()) + 1;
  column.reader->Values(column.state, runs.first, {}, count, out, at);
  return {
    .scanned = runs.begin + std::min<uint64_t>(*last, stop) - begin,
    .count = count,
  };
}

uint64_t RowsOfRuns(const FrameRuns& runs, uint64_t begin,
                    const duckdb::SelectionVector& picked,
                    duckdb::idx_t count) {
  const auto first = static_cast<uint32_t>(begin - runs.begin);
  uint64_t rows = 0;
  for (duckdb::idx_t i = 0; i != count; ++i) {
    const auto run = picked.get_index(i);
    rows += runs.ends[run] - (run == 0 ? first : runs.ends[run - 1]);
  }
  return rows;
}

uint64_t ReadNulls(Column& column, irs::ReadContext& ctx, uint64_t begin,
                   uint64_t rows) {
  column.valid.clear();
  if (!column.stats->CanHaveNull() || !column.stats->CanHaveNoNull()) {
    return column.stats->CanHaveNull() ? rows : 0;
  }
  const auto& validity = *column.reader->Validity();
  if (!column.validity.ctx) {
    column.validity = validity.InitScan(ctx);
  }
  const auto words = irs::math::DivCeil64(rows, kBits);
  column.valid.assign(words + 1, ~uint64_t{0});
  validity.ValidRows(column.validity, begin, rows, column.valid.data());
  return words * kBits - irs::CountBits(column.valid.data(), words);
}

void MarkRuns(Column& column, uint64_t begin, uint32_t rows,
              std::span<uint64_t> merged) {
  const auto run_ends = column.runs.ends;
  const auto offset = static_cast<uint32_t>(begin - column.runs.begin);
  column.ends.clear();
  if (run_ends.front() > offset + rows) {
    return;
  }
  column.ends.assign(merged.size(), 0);
  uint32_t run = 0;
  for (uint32_t row = 0; row < rows && run != run_ends.size();
       row += STANDARD_VECTOR_SIZE) {
    const auto count = std::min<uint32_t>(STANDARD_VECTOR_SIZE, rows - row);
    if (run_ends[run] <= offset + row + count) {
      run = irs::codecs::numeric::MarkRunEnds(
        run_ends, run, offset + row, count, column.ends.data() + row / kBits);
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
    const auto at = before[word];
    picked.words[at / kBits] |= found << at % kBits;
    picked.words[at / kBits + 1] |= found >> 1 >> (kBits - 1 - at % kBits);
    picked.count += std::popcount(found);
  }
  return picked;
}

}  // namespace

std::unique_ptr<DifferentRowsScanner> DifferentRowsScanner::Create(
  const irs::SegmentView& segment,
  std::span<const irs::ColumnstoreProjection> projections,
  irs::ReadContext& ctx) {
  std::unique_ptr<DifferentRowsScanner> scanner{
    new DifferentRowsScanner{ctx, segment.Deleted()}};
  for (const auto& projection : projections) {
    const auto* reader =
      segment.Column(static_cast<irs::field_id>(projection.column_id));
    if (!reader) {
      continue;
    }
    const irs::ColumnPatch* patch = nullptr;
    if (reader->Patched()) {
      patch =
        irs::utils::downCast<irs::PatchedColumnReader>(*reader).Patch().get();
      reader = reader->PatchBase();
    }
    const auto type = reader->Type().InternalType();
    if (projection.IsExtract() || reader->DataBlocks().empty() ||
        (!duckdb::TypeIsConstantSize(type) &&
         type != duckdb::PhysicalType::VARCHAR)) {
      return nullptr;
    }
    auto& column = scanner->_columns.emplace_back(Column{
      .reader = reader,
      .slot = projection.output_slot,
      .state = reader->InitScan(ctx),
      .patch = patch,
    });
    column.state.column = projection.output;
    column.state.unread_codes.emplace();
  }
  return scanner;
}

bool DifferentRowsScanner::SetFilter(uint64_t& end, std::span<Filter> filters) {
  _filter = nullptr;
  for (auto& filter : filters) {
    if (filter.verdict == duckdb::FilterPropagateResult::FILTER_ALWAYS_TRUE) {
      end = std::min<uint64_t>(end, filter.checked.end);
    } else if (std::exchange(_filter, &filter)) {
      return false;
    }
  }
  if (!_filter) {
    _passing = 1;
    return true;
  }
  const auto column = absl::c_find_if(_columns, [&](const Column& candidate) {
    return absl::c_linear_search(_filter->output_slots, candidate.slot);
  });
  if (_filter->nested || column == _columns.end()) {
    return false;
  }
  _filtered = &*column;
  return true;
}

bool DifferentRowsScanner::StopAtUpdatedRow(uint64_t begin, uint64_t& end) {
  const auto vector_end = begin + STANDARD_VECTOR_SIZE;
  for (const auto& column : _columns) {
    const auto updated = column.patch ? column.patch->NextRow(begin) : end;
    if (updated < std::min(vector_end, end)) {
      _resume_at = vector_end;
      return false;
    }
    end = std::min(end, updated);
  }
  return true;
}

std::optional<DifferentRows> DifferentRowsScanner::Scan(
  uint64_t begin, uint64_t end, const MostDifferentRows& most,
  std::span<Filter> filters, duckdb::DataChunk& output,
  absl::FunctionRef<void()> read_ahead) {
  if (begin < _resume_at || !StopAtUpdatedRow(begin, end) ||
      !SetFilter(end, filters)) {
    return std::nullopt;
  }
  if (!_filter) {
    read_ahead();
  }
  if (_columns.empty()) {
    return DifferentRows{
      .scanned = end - begin,
      .count = DeletedIn(begin, end) != end - begin,
    };
  }
  if (auto* column = OnlyChangingColumn(begin, end)) {
    const auto rows = ScanColumn(*column, begin, end, most, output);
    if (rows && rows->count != 0) {
      WriteConstants(*column, begin, rows->count, output);
    }
    return rows;
  }
  return ScanColumns(begin, std::min(end, begin + most.scanned), most.count,
                     output, read_ahead);
}

DifferentRowsScanner::Column* DifferentRowsScanner::OnlyChangingColumn(
  uint64_t begin, uint64_t& end) {
  Column* changing = nullptr;
  irs::BlockWindow listed;
  auto until = end;
  for (auto& column : _columns) {
    const auto window = column.reader->Locate(begin, column.state.window);
    const auto& block = column.reader->DataBlocks()[window.block];
    column.stats = &block.statistics;
    const bool constant =
      !column.stats->CanHaveNoNull() ||
      (!column.stats->CanHaveNull() &&
       block.codec->type == duckdb::CompressionType::COMPRESSION_CONSTANT);
    if (constant && _columns.size() != 1) {
      until = std::min(until, window.end);
    } else if (!changing && (!_filter || _filtered == &column)) {
      changing = &column;
      listed = window;
    } else {
      return nullptr;
    }
  }
  if (!changing || DeletedIn(listed.begin, listed.end) != 0) {
    return nullptr;
  }
  const bool whole = begin == listed.begin && listed.end <= until;
  if (!whole && _listed_block != listed.begin &&
      changing->stats->CanHaveNull()) {
    return nullptr;
  }
  end = until;
  return changing;
}

void DifferentRowsScanner::WriteConstants(const Column& beside, uint64_t begin,
                                          duckdb::idx_t count,
                                          duckdb::DataChunk& output) {
  for (auto& column : _columns) {
    if (&column == &beside) {
      continue;
    }
    auto& out = output.data[column.slot];
    if (!column.stats->CanHaveNoNull()) {
      duckdb::ConstantVector::SetNull(out, duckdb::count_t(count));
      continue;
    }
    column.reader->Runs(column.state, begin);
    column.reader->Values(column.state, 0, {}, 1, out, 0);
    out.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  }
}

std::optional<DifferentRows> DifferentRowsScanner::ScanColumn(
  Column& column, uint64_t begin, uint64_t end, const MostDifferentRows& most,
  duckdb::DataChunk& output) {
  const auto& reader = *column.reader;
  const auto block = reader.Locate(begin, column.state.window);
  const auto& stats = *column.stats;
  auto& out = output.data[column.slot];
  bool null_row = false;
  if (_listed_block != block.begin && begin == block.begin &&
      block.end <= end) {
    _listed_block = block.begin;
    _next_entry = 0;
    _entries = reader.Entries(column.state, begin,
                              _filter ? _filter->column_state : nullptr);
    null_row = stats.CanHaveNull() && !_entries.complete;
  }
  const bool has_entries = _listed_block == block.begin && _entries.total != 0;
  const auto room =
    std::min<duckdb::idx_t>(most.count, STANDARD_VECTOR_SIZE - null_row);
  DifferentRows rows;
  if (has_entries) {
    rows.count = std::min<duckdb::idx_t>(room, _entries.count - _next_entry);
    reader.Values(column.state, _next_entry, {}, rows.count, out, 0);
    _next_entry += rows.count;
    rows.scanned = _next_entry == _entries.count ? block.end - begin : 0;
  } else if (!stats.CanHaveNoNull()) {
    rows.scanned = block.end - begin;
  } else {
    end = std::min({end, begin + most.scanned, block.end});
    while (rows.count < room && begin + rows.scanned < end) {
      const auto row = begin + rows.scanned;
      const auto runs = reader.Runs(column.state, row,
                                    _filter ? _filter->column_state : nullptr);
      if (runs.begin > row) {
        if (rows.count == 0 && !null_row) {
          return DifferentRows{.scanned = std::min(runs.begin, end) - begin};
        }
        break;
      }
      if (runs.ends.empty()) {
        _resume_at = block.end;
        return std::nullopt;
      }
      const auto read =
        ReadRuns(column, runs, row, end, room - rows.count, out, rows.count);
      rows.scanned += read.scanned;
      rows.count += read.count;
    }
  }
  if (null_row) {
    duckdb::FlatVector::SetNull(out, rows.count++, true);
  }
  if (_filter && !(has_entries && _entries.complete)) {
    rows.count = KeepPassing(rows.count, {&column, 1}, output);
  }
  return rows;
}

std::optional<DifferentRows> DifferentRowsScanner::ScanColumns(
  uint64_t begin, uint64_t end, duckdb::idx_t most, duckdb::DataChunk& output,
  absl::FunctionRef<void()> read_ahead) {
  for (auto& column : _columns) {
    const auto block = column.reader->Locate(begin, column.state.window);
    column.stats = &column.reader->DataBlocks()[block.block].statistics;
    column.ended = 0;
    column.changes = 0;
    end = std::min(end, block.end);
  }
  DifferentRows rows;
  for (auto row = begin; row != end && rows.count < most;
       row = begin + rows.scanned) {
    const auto room = most - rows.count;
    auto stop =
      std::min(end, row + STANDARD_VECTOR_SIZE + room * _rows_per_run);
    if (_filter) {
      if (row >= _judged_end && !JudgeRuns(row, end)) {
        break;
      }
      if (_passing == 0) {
        rows.scanned = std::min(end, _judged_end) - begin;
        break;
      }
      stop = std::min(stop, _judged_end);
      read_ahead();
    }
    if (!MergeRuns(row, stop) || !WriteMerged(output, rows)) {
      break;
    }
  }
  if (rows.scanned == 0) {
    return std::nullopt;
  }
  if (rows.count == 0) {
    return rows;
  }
  for (const auto& column : _columns) {
    if (column.changes == 0 && column.valid.empty()) {
      output.data[column.slot].SetVectorType(
        duckdb::VectorType::CONSTANT_VECTOR);
    }
  }
  if (_filter || !_dead_rows.empty()) {
    rows.count = KeepPassing(rows.count, _columns, output);
  }
  return rows;
}

bool DifferentRowsScanner::JudgeRuns(uint64_t begin, uint64_t end) {
  auto& column = *_filtered;
  const auto& stats = *column.stats;
  const auto runs = column.reader->Runs(
    column.state, begin, stats.CanHaveNull() ? nullptr : _filter->column_state);
  if (runs.begin > begin) {
    _judged_end = runs.begin;
    _passing = 0;
    return true;
  }
  if (runs.ends.empty()) {
    _resume_at = runs.end;
    return false;
  }
  const bool every_value_is_live =
    !stats.CanHaveNull() && DeletedIn(begin, runs.end) == 0;
  if (TooMany(runs, 1) ||
      (_filter->column_state->can_throw && !every_value_is_live)) {
    Pause(begin, runs.end);
    return false;
  }
  auto& values = irs::ResetScratch(
    column.judged, column.state.column.Type(column.reader->Type()));
  const auto read =
    ReadRuns(column, runs, begin, end, STANDARD_VECTOR_SIZE - 1, values, 0);
  _judged_end = begin + read.scanned;
  const auto nulls = ReadNulls(column, _ctx, begin, read.scanned);
  auto judged = read.count;
  if (nulls != 0) {
    duckdb::FlatVector::SetNull(values, judged++, true);
  }
  duckdb::SelectionVector passed;
  auto kept = judged;
  _filter->column_state->executor->FilterSelection(passed, values, judged,
                                                   kept);
  const bool nulls_pass =
    nulls != 0 && kept != 0 && passed.get_index(kept - 1) == read.count;
  const auto kept_runs = kept - nulls_pass;
  if (nulls_pass && kept_runs == 0 && stats.CanHaveNoNull()) {
    Pause(begin, _judged_end);
    return false;
  }
  const auto rows =
    RowsOfRuns(runs, begin, passed, kept_runs) + (nulls_pass ? nulls : 0);
  _passing = std::min(1.0, static_cast<double>(rows) / read.scanned);
  return true;
}

bool DifferentRowsScanner::MergeRuns(uint64_t begin, uint64_t end) {
  for (auto& column : _columns) {
    column.runs = column.reader->Runs(column.state, begin);
    if (column.runs.ends.empty()) {
      _resume_at = column.runs.end;
      return false;
    }
    if (TooMany(column.runs, _passing)) {
      Pause(begin, column.runs.end);
      return false;
    }
    end = std::min(end, column.runs.end);
  }
  const auto rows = static_cast<uint32_t>(end - begin);
  _merged.assign(irs::math::DivCeil64(rows, kBits), 0);
  for (auto& column : _columns) {
    MarkRuns(column, begin, rows, _merged);
    ReadNulls(column, _ctx, begin, rows);
    MarkNulls(column, _merged);
  }
  _merged.back() |= uint64_t{1} << ((rows - 1) % kBits);
  _merged_before.assign(_merged.size() + 1, 0);
  std::transform_inclusive_scan(
    _merged.begin(), _merged.end(), _merged_before.begin() + 1, std::plus{},
    [](uint64_t ends) { return static_cast<uint32_t>(std::popcount(ends)); });
  const auto runs = _merged_before.back();
  if (TooMany(runs - 1, rows, _passing)) {
    Pause(begin, end);
    return false;
  }
  _rows_per_run = std::min<uint64_t>(rows / runs, kMostRowsPerRun);
  _pause = STANDARD_VECTOR_SIZE;
  MarkLive(begin, end);
  return true;
}

void DifferentRowsScanner::MarkLive(uint64_t begin, uint64_t end) {
  _live.clear();
  if (DeletedIn(begin, end) == 0) {
    return;
  }
  _live.resize(_merged.size() + 1);
  _deleted->Words(begin / kBits, _live);
  const auto shift = begin % kBits;
  unsigned long long carry = 0;
  for (size_t word = 0; word != _merged.size(); ++word) {
    const auto live =
      ~(_live[word] >> shift | _live[word + 1] << 1 << (kBits - 1 - shift));
    const auto ends = _merged[word];
    const auto carried = __builtin_addcll(live & ~ends, ~ends, carry, &carry);
    _live[word] = (live | carried) & ends;
  }
}

bool DifferentRowsScanner::WriteMerged(duckdb::DataChunk& output,
                                       DifferentRows& rows) {
  const auto fits =
    std::upper_bound(_merged_before.begin() + 1, _merged_before.end(),
                     STANDARD_VECTOR_SIZE - rows.count) -
    1;
  const auto count = *fits;
  if (count == 0) {
    return false;
  }
  auto merged = std::span{_merged}.first(fits - _merged_before.begin());
  const bool all = merged.size() == _merged.size();
  while (merged.back() == 0) {
    merged = merged.first(merged.size() - 1);
  }
  for (auto& column : _columns) {
    auto& out = output.data[column.slot];
    if (!column.stats->CanHaveNoNull()) {
      duckdb::ConstantVector::SetNull(out, duckdb::count_t(rows.count + count));
      continue;
    }
    const auto ended = PickMerged(column.ends, merged, _merged_before);
    const auto changes = ended.count - ended[count - 1];
    const bool one_value =
      changes == 0 && column.valid.empty() && rows.count == 0 && !all;
    column.reader->Values(column.state, column.runs.first,
                          changes + 1 == count ? std::span<const uint64_t>{}
                                               : std::span{ended.words},
                          one_value ? 1 : count, out, rows.count);
    column.changes = column.ended + changes;
    column.ended += ended.count;
    if (!column.valid.empty()) {
      auto valid = PickMerged(column.valid, merged, _merged_before);
      duckdb::FlatVector::ValidityMutable(out).SliceInPlace(
        duckdb::ValidityMask{valid.words.data(), count}, rows.count, 0, count);
    }
  }
  if (!_live.empty()) {
    const auto live = PickMerged(_live, merged, _merged_before);
    for (duckdb::idx_t i = 0; live.count != count && i != count; ++i) {
      if (!live[i]) {
        _dead_rows.push_back(rows.count + i);
      }
    }
  }
  rows.scanned += merged.size() * kBits - std::countl_zero(merged.back());
  rows.count += count;
  return all;
}

void DifferentRowsScanner::Pause(uint64_t begin, uint64_t end) {
  _resume_at = std::max(end, begin + _pause);
  _pause = std::min(4 * _pause, kLongestPause);
  _rows_per_run = 0;
}

duckdb::idx_t DifferentRowsScanner::KeepPassing(duckdb::idx_t count,
                                                std::span<const Column> columns,
                                                duckdb::DataChunk& output) {
  duckdb::SelectionVector passed;
  auto kept = count;
  if (!_dead_rows.empty()) {
    passed.Initialize(count);
    kept = 0;
    auto dead = _dead_rows.begin();
    for (duckdb::idx_t row = 0; row != count; ++row) {
      if (dead != _dead_rows.end() && *dead == row) {
        ++dead;
      } else {
        passed.set_index(kept++, row);
      }
    }
    _dead_rows.clear();
  }
  if (_filter) {
    _filter->column_state->executor->FilterSelection(
      passed, output.data[_filtered->slot], count, kept);
  }
  if (kept != count) {
    for (const auto& column : columns) {
      auto& out = output.data[column.slot];
      duckdb::FlatVector::SetSize(out, count);
      out.Slice(passed, kept);
    }
  }
  return kept;
}

}  // namespace sdb::connector
