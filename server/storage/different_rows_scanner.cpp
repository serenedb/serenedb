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
#include <cstring>
#include <functional>
#include <numeric>
#include <span>
#include <utility>

#include "iresearch/formats/column/codecs/numeric/kernels.hpp"
#include "iresearch/formats/column/filter/window_rows.hpp"
#include "iresearch/utils/bits/simd.hpp"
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
constexpr size_t kVectorWords = STANDARD_VECTOR_SIZE / kBits;

constexpr uint64_t kRowsPerRun = 2;
constexpr uint64_t kWalkedPerRow = 4;
constexpr uint64_t kRowsPerChunk = STANDARD_VECTOR_SIZE * 3 / 4;
constexpr double kEveryRow = 1.5;

bool TooMany(uint64_t runs, uint64_t rows, double effort) {
  return kRowsPerRun * runs + rows / kWalkedPerRow > effort * rows;
}

bool TooMany(const FrameRuns& runs, double effort) {
  return TooMany(runs.first + runs.ends.size(), runs.end - runs.begin, effort);
}

DifferentRows ReadFrame(Column& column, const FrameRuns& runs, uint64_t begin,
                        uint64_t end, duckdb::idx_t most, duckdb::Vector& out,
                        duckdb::idx_t at) {
  const auto stop = std::min(end, runs.end) - runs.begin;
  const auto ends = runs.ends.first(std::min<size_t>(runs.ends.size(), most));
  const auto last =
    std::partition_point(ends.begin(), ends.end() - 1,
                         [&](uint32_t run_end) { return run_end < stop; });
  const auto count = static_cast<duckdb::idx_t>(last - ends.begin()) + 1;
  column.reader->RunValues(column.state, runs.first, {}, count, out, at);
  return {
    .scanned = runs.begin + std::min<uint64_t>(*last, stop) - begin,
    .count = count,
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
    const auto read =
      ReadFrame(column, *runs, row, end, most - rows.count, out, rows.count);
    rows.scanned += read.scanned;
    rows.count += read.count;
  }
  return rows;
}

uint64_t EffortOfRows(const FrameRuns& runs, uint64_t begin,
                      const duckdb::SelectionVector& picked,
                      duckdb::idx_t count) {
  uint64_t rows = 0;
  uint64_t chunks = 0;
  uint64_t next_chunk = 0;
  for (duckdb::idx_t i = 0; i != count; ++i) {
    const auto run = picked.get_index(i);
    const auto first = run == 0 ? begin : runs.begin + runs.ends[run - 1];
    const auto end = runs.begin + runs.ends[run];
    const auto chunk = std::max(next_chunk, first / STANDARD_VECTOR_SIZE);
    next_chunk = irs::math::DivCeil64(end, STANDARD_VECTOR_SIZE);
    rows += end - first;
    chunks += next_chunk - chunk;
  }
  return rows + kRowsPerChunk * chunks;
}

uint64_t ReadNulls(Column& column, uint64_t begin, uint64_t rows) {
  column.valid.clear();
  if (!column.stats->CanHaveNull()) {
    return 0;
  }
  const auto words = irs::math::DivCeil64(rows, kBits);
  if (!column.stats->CanHaveNoNull()) {
    column.valid.assign(words + 1, 0);
    return rows;
  }
  column.valid.assign(words + 1, ~uint64_t{0});
  column.reader->ValidRows(column.state, begin, rows, column.valid.data());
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
    const auto at = before[word] - before[0];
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
  irs::ReadContext& ctx,
  std::span<irs::ColumnReader::CodesPlace> unread_codes) {
  std::unique_ptr<DifferentRowsScanner> scanner{
    new DifferentRowsScanner{segment.Deleted()}};
  for (size_t i = 0; i != projections.size(); ++i) {
    const auto& projection = projections[i];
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
    column.state.unread_codes = &unread_codes[i];
    column.state.deleted = segment.Deleted();
    column.state.patch = patch;
  }
  return scanner;
}

bool DifferentRowsScanner::SetFilter(uint64_t& end, std::span<Filter> filters) {
  _filtered = nullptr;
  for (auto& filter : filters) {
    if (filter.nested) {
      return false;
    }
    end = std::min<uint64_t>(end, filter.checked.end);
    if (filter.verdict == duckdb::FilterPropagateResult::FILTER_ALWAYS_TRUE) {
      continue;
    }
    const auto column = absl::c_find_if(_columns, [&](const Column& candidate) {
      return absl::c_linear_search(filter.output_slots, candidate.slot);
    });
    if (_filtered || column == _columns.end()) {
      return false;
    }
    _filtered = &*column;
    _filtered->filter = filter.column_state;
  }
  return true;
}

bool DifferentRowsScanner::StopAtUpdatedRow(uint64_t begin, uint64_t& end) {
  for (const auto& column : _columns) {
    if (!column.patch) {
      continue;
    }
    auto row = begin;
    auto updated = column.patch->NextRow(row, end);
    while (updated < std::min(row + STANDARD_VECTOR_SIZE, end)) {
      row += STANDARD_VECTOR_SIZE;
      updated = column.patch->NextRow(row, end);
    }
    if (row != begin) {
      _resume_at = row;
      return false;
    }
    end = updated;
  }
  return true;
}

std::optional<DifferentRows> DifferentRowsScanner::Scan(
  uint64_t begin, uint64_t end, duckdb::idx_t most, std::span<Filter> filters,
  duckdb::DataChunk& output, absl::FunctionRef<void()> read_ahead) {
  if (!SetFilter(end, filters)) {
    _resume_at = end;
    return std::nullopt;
  }
  LocateBlocks(begin, end);
  if (!_filtered) {
    read_ahead();
  }
  const auto blocks_end = end;
  const bool lists = ListsBlock(begin, end);
  if (!lists && !StopAtUpdatedRow(begin, end)) {
    return std::nullopt;
  }
  const auto rows = lists
                      ? ScanColumn(*_changing.front(), begin, end, most, output)
                      : ScanBlocks(begin, end, most, output, read_ahead);
  if (!rows) {
    _resume_at = std::max(_resume_at, blocks_end);
    return std::nullopt;
  }
  _pause = 0;
  if (rows->count != 0) {
    WriteConstants(begin, rows->count, output);
  }
  return rows;
}

void DifferentRowsScanner::LocateBlocks(uint64_t begin, uint64_t& end) {
  _changing.clear();
  _constant.clear();
  for (auto& column : _columns) {
    column.block = column.reader->Locate(begin, column.state.window);
    end = std::min(end, column.block.end);
    const auto& block = column.reader->DataBlocks()[column.block.block];
    column.stats = &block.statistics;
    const bool constant =
      !column.stats->CanHaveNoNull() ||
      (!column.stats->CanHaveNull() &&
       block.codec->type == duckdb::CompressionType::COMPRESSION_CONSTANT);
    (constant && &column != _filtered ? _constant : _changing)
      .push_back(&column);
  }
}

std::optional<DifferentRows> DifferentRowsScanner::ScanBlocks(
  uint64_t begin, uint64_t end, duckdb::idx_t most, duckdb::DataChunk& output,
  absl::FunctionRef<void()> read_ahead) {
  if (_changing.empty()) {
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

bool DifferentRowsScanner::ListsBlock(uint64_t begin, uint64_t end) {
  if (_changing.size() != 1) {
    return false;
  }
  auto& column = *_changing.front();
  const auto& block = column.block;
  if (_whole.block != block.begin) {
    if (begin != block.begin || end != block.end ||
        absl::c_any_of(_constant, [&](const Column* constant) {
          return constant->patch && constant->patch->Overlaps(begin, end);
        })) {
      return false;
    }
    OpenBlock(column);
  }
  return _whole.entries.total != 0;
}

void DifferentRowsScanner::OpenBlock(Column& column) {
  constexpr uint64_t kCodesPerRow = 8;
  const auto& reader = *column.reader;
  const auto& block = column.block;
  const auto rows = block.end - block.begin;
  auto* const filter = _filtered ? column.filter : nullptr;
  const WholeBlock by_rows{
    .block = block.begin,
    .deleted = DeletedIn(block.begin, block.end),
    .updates = column.patch && column.patch->Overlaps(block.begin, block.end),
  };
  const bool changed = by_rows.deleted != 0 || by_rows.updates;
  _whole = by_rows;
  if (changed && (!(reader.HasCodes(block.block, column.state) ||
                    reader.HasRuns(block.block, column.state)) ||
                  rows > kCodesPerRow * (rows - by_rows.deleted))) {
    return;
  }
  auto& entries = _whole.entries;
  entries =
    reader.Entries(column.state, block.begin, changed ? nullptr : filter);
  _whole.updated = block.end;
  _whole.gives_null = column.stats->CanHaveNull() && !entries.complete;
  if (changed && !FindDead(column)) {
    _whole = by_rows;
  } else if (changed && filter && entries.complete && !_whole.has_dead) {
    entries = reader.Entries(column.state, block.begin, filter);
  }
}

bool DifferentRowsScanner::FindDead(Column& column) {
  const auto& entries = _whole.entries;
  const auto begin = column.block.begin;
  const auto rows = column.block.end - begin;
  const bool runs = !column.reader->HasCodes(column.block.block, column.state);
  if (entries.total == 0 || begin % kBits != 0 ||
      (runs &&
       rows < kBits * std::min<uint64_t>(entries.total, _whole.deleted))) {
    return false;
  }
  _gone.resize(irs::math::DivCeil64(rows, kBits));
  if (_deleted) {
    _deleted->Words(begin / kBits, _gone);
  } else {
    absl::c_fill(_gone, 0);
  }
  if (column.patch) {
    column.patch->MarkRows(begin, begin + rows, _gone.data());
    _whole.updated = begin;
  }
  const auto gone = irs::CountBits(_gone.data(), _gone.size());
  if (rows < gone + entries.total) {
    return false;
  }
  column.valid.clear();
  if (std::exchange(_whole.gives_null, false)) {
    ReadNulls(column, begin, rows);
    for (size_t word = 0; word != _gone.size(); ++word) {
      _whole.gives_null |= (column.valid[word] | _gone[word]) != ~uint64_t{0};
    }
  }
  const bool doubts_all = !runs && gone >= rows / STANDARD_VECTOR_SIZE;
  _alive.resize(entries.first_code + entries.total + kBits);
  std::memset(_alive.data(), !doubts_all, _alive.size());
  _whole.has_dead =
    runs ? FindDeadRuns(column) : FindDeadCodes(column, doubts_all);
  return true;
}

bool DifferentRowsScanner::FindDeadCodes(Column& column, bool doubts_all) {
  const auto rows = column.block.end - column.block.begin;
  _codes.resize(STANDARD_VECTOR_SIZE);
  for (uint64_t row = 0; row < rows && !doubts_all;
       row += STANDARD_VECTOR_SIZE) {
    const auto words = std::span{_gone}.subspan(row / kBits);
    if (irs::CountBits(words.data(),
                       std::min<size_t>(words.size(), kVectorWords)) != 0) {
      MarkEntries(column, row, true);
    }
  }
  const auto* dead = _alive.data() + _whole.entries.first_code;
  const auto* const end = dead + _whole.entries.total;
  const auto find_dead = [&] {
    dead = static_cast<const uint8_t*>(std::memchr(dead, 0, end - dead));
    return dead;
  };
  for (uint64_t row = 0; find_dead() && row < rows;
       row += STANDARD_VECTOR_SIZE) {
    MarkEntries(column, row, false);
  }
  return dead;
}

void DifferentRowsScanner::MarkEntries(Column& column, uint64_t row,
                                       bool doubts) {
  const auto begin = column.block.begin + row;
  const auto count =
    std::min<uint64_t>(column.block.end - begin, STANDARD_VECTOR_SIZE);
  const std::span codes{_codes.data(), count};
  column.reader->Codes(column.state, begin, count, codes.data());
  if (std::ranges::max(codes) >=
      _whole.entries.first_code + _whole.entries.total) [[unlikely]] {
    irs::codecs::ThrowCorrupted("column", "dictionary code is out of range");
  }
  const auto mark = [&](auto rows_of, uint8_t value) IRS_FORCE_INLINE {
    auto* const IRS_RESTRICT alive = _alive.data();
    for (uint64_t at = 0; at < count; at += kBits) {
      const auto* const IRS_RESTRICT word_codes = codes.data() + at;
      const auto picked = rows_of((row + at) / kBits) &
                          irs::LowBits(std::min<uint64_t>(count - at, kBits));
      if (picked == ~uint64_t{0}) {
        for (uint32_t bit = 0; bit != kBits; ++bit) {
          alive[word_codes[bit]] = value;
        }
      } else {
        irs::ForEachSetBit(
          picked, [&](uint32_t bit) { alive[word_codes[bit]] = value; });
      }
    }
  };
  if (doubts) {
    mark([&](size_t word) { return _gone[word]; }, 0);
  }
  mark(
    [&](size_t word) {
      return ~_gone[word] &
             (column.valid.empty() ? ~uint64_t{0} : column.valid[word]);
    },
    1);
}

bool DifferentRowsScanner::FindDeadRuns(Column& column) {
  const auto begin = column.block.begin;
  const auto rows = column.block.end - begin;
  absl::c_transform(
    column.valid, _gone, column.valid.begin(),
    [](uint64_t valid, uint64_t gone) { return valid & ~gone; });
  const auto has_live = [&](uint64_t first, uint64_t end) {
    return column.valid.empty()
             ? irs::CountBitRange(_gone.data(), first, end) != end - first
             : irs::CountBitRange(column.valid.data(), first, end) != 0;
  };
  bool dead = false;
  auto* alive = _alive.data();
  uint64_t gone = irs::NextSetBit(_gone.data(), 0, _gone.size());
  for (uint64_t frame = 0; gone < rows;) {
    const auto runs = *column.reader->Runs(column.state, begin + frame);
    for (size_t run = 0; gone < runs.end - begin; ++run) {
      run = irs::GallopIndex(run, runs.ends.size(), [&](size_t at) {
        return frame + runs.ends[at] <= gone;
      });
      const auto first = frame + (run == 0 ? 0 : runs.ends[run - 1]);
      const auto end = frame + runs.ends[run];
      alive[run] =
        (first != gone && column.valid.empty()) || has_live(first, end);
      dead |= !alive[run];
      gone =
        end == rows ? rows : irs::NextSetBit(_gone.data(), end, _gone.size());
    }
    alive += runs.ends.size();
    frame = runs.end - begin;
  }
  return dead;
}

bool DifferentRowsScanner::GivesValuesOnce(uint64_t begin, uint64_t end) const {
  const auto& column = *_changing.front();
  const auto& block = column.block;
  const bool opened = _whole.block == block.begin;
  return _changing.size() == 1 &&
         (opened ? _whole.deleted : DeletedIn(block.begin, block.end)) == 0 &&
         (!column.stats->CanHaveNull() || (opened && !_whole.updates));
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
    column->reader->RunValues(column->state, 0, {}, 1, out, 0);
    out.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  }
}

std::optional<DifferentRows> DifferentRowsScanner::ScanColumn(
  Column& column, uint64_t begin, uint64_t end, duckdb::idx_t most,
  duckdb::DataChunk& output) {
  const auto& stats = *column.stats;
  auto* const filter = _filtered ? column.filter : nullptr;
  auto& out = output.data[column.slot];
  const bool null_row = std::exchange(_whole.gives_null, false);
  const auto& entries = _whole.entries;
  const bool lists = _whole.block == column.block.begin && entries.total != 0;
  const auto room =
    std::min<duckdb::idx_t>(most, STANDARD_VECTOR_SIZE - null_row);
  bool filters = filter && !(lists && entries.complete && !_whole.has_dead);
  DifferentRows rows;
  if (lists && _whole.given == entries.count && _whole.updated != end &&
      !null_row) {
    _whole.updated = column.patch->CopyRows(column.state.column, _whole.updated,
                                            end, _deleted, out, rows.count);
    filters = filter;
  } else if (lists) {
    rows.count = std::min<duckdb::idx_t>(room, entries.count - _whole.given);
    column.reader->EntryValues(column.state, _whole.given, rows.count, out);
    if (_whole.has_dead) {
      const auto* const alive =
        _alive.data() + entries.first_code + _whole.given;
      if (std::memchr(alive, 0, rows.count)) {
        using Flags = irs::simd::Vec<uint8_t, kBits>;
        _live_rows.EnsureWritable();
        for (uint64_t at = 0; at < rows.count; at += kBits) {
          _live_rows.GetValidityEntryUnsafe(at / kBits) =
            irs::simd::MoveMask(irs::simd::Load<Flags>(alive + at) != 0) |
            ~irs::LowBits(std::min<uint64_t>(rows.count - at, kBits));
        }
        filters = true;
      }
    }
    _whole.given += rows.count;
  } else if (!stats.CanHaveNoNull()) {
    rows.scanned = end - begin;
  } else if (const auto read =
               ReadRuns(column, begin, end, filter, room, out)) {
    rows = *read;
  } else {
    return std::nullopt;
  }
  if (lists && _whole.given == entries.count && _whole.updated == end) {
    rows.scanned = end - begin;
  }
  if (null_row) {
    duckdb::FlatVector::SetNull(out, rows.count++, true);
  }
  if (filters) {
    rows.count = KeepPassing(rows.count, output);
  }
  return rows;
}

std::optional<DifferentRows> DifferentRowsScanner::ScanColumns(
  uint64_t begin, uint64_t end, duckdb::idx_t most, duckdb::DataChunk& output,
  absl::FunctionRef<void()> read_ahead) {
  for (auto* column : _changing) {
    column->ended = 0;
    column->changes = 0;
  }
  DifferentRows rows;
  for (auto row = begin; row != end && rows.count < most;
       row = begin + rows.scanned) {
    if (row == _rest_at && _merged_end <= end && _merged_for == _filtered) {
      if (!WriteMerged(output, rows)) {
        break;
      }
      continue;
    }
    const auto room = most - rows.count;
    auto stop =
      std::min(end, row + STANDARD_VECTOR_SIZE + room * _rows_per_run);
    double effort = kEveryRow;
    if (_filtered) {
      if (row >= _judged.end && !JudgeRuns(row, end)) {
        break;
      }
      effort = _judged.effort;
      if (effort == 0) {
        rows.scanned = std::min(end, _judged.end) - begin;
        break;
      }
      if (_rows_per_run != 0 && row != _filtered->block.begin) {
        effort = std::min(2 * effort, kEveryRow);
      }
      if (TooMany(1, kBits, effort)) {
        break;
      }
      stop = std::min(stop, _judged.end);
      read_ahead();
    }
    if (!MergeRuns(row, stop, effort) || !WriteMerged(output, rows)) {
      break;
    }
  }
  if (rows.scanned == 0) {
    _resume_at = end + _pause;
    _pause = 2 * _pause + end - begin;
    _rows_per_run = 0;
    return std::nullopt;
  }
  if (rows.count == 0) {
    return rows;
  }
  for (const auto* column : _changing) {
    if (column->changes == 0 && column->valid.empty()) {
      output.data[column->slot].SetVectorType(
        duckdb::VectorType::CONSTANT_VECTOR);
    }
  }
  rows.count = KeepPassing(rows.count, output);
  return rows;
}

bool DifferentRowsScanner::JudgeRuns(uint64_t begin, uint64_t end) {
  auto& column = *_filtered;
  const auto& stats = *column.stats;
  const auto runs = column.reader->Runs(
    column.state, begin, stats.CanHaveNull() ? nullptr : column.filter);
  if (!runs) {
    return false;
  }
  if (runs->begin > begin) {
    _judged = {.end = runs->begin, .effort = 0};
    return true;
  }
  const bool every_value_is_live =
    !stats.CanHaveNull() && DeletedIn(begin, runs->end) == 0;
  if (TooMany(*runs, kEveryRow) ||
      (column.filter->can_throw && !every_value_is_live)) {
    return false;
  }
  auto& values = irs::ResetScratch(
    column.judged, column.state.column.Type(column.reader->Type()));
  const auto read =
    ReadFrame(column, *runs, begin, end, STANDARD_VECTOR_SIZE - 1, values, 0);
  const auto nulls = ReadNulls(column, begin, read.scanned);
  auto judged = read.count;
  if (nulls != 0) {
    duckdb::FlatVector::SetNull(values, judged++, true);
  }
  duckdb::SelectionVector passed;
  auto kept = judged;
  column.filter->executor->FilterSelection(passed, values, judged, kept);
  const bool nulls_pass =
    nulls != 0 && kept != 0 && passed.get_index(kept - 1) == read.count;
  auto effort = EffortOfRows(*runs, begin, passed, kept - nulls_pass);
  if (nulls_pass) {
    const auto chunks =
      irs::math::DivCeil64(read.scanned, STANDARD_VECTOR_SIZE);
    effort += nulls + kRowsPerChunk * std::min(nulls, chunks);
  }
  _judged = {
    .end = begin + read.scanned,
    .effort = std::min(1.0, static_cast<double>(effort) / read.scanned),
  };
  return true;
}

bool DifferentRowsScanner::MergeRuns(uint64_t begin, uint64_t end,
                                     double effort) {
  _rest_at = kNone;
  for (auto* column : _changing) {
    const auto runs = column->reader->Runs(column->state, begin);
    if (!runs || TooMany(*runs, effort)) {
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
  _merged_before.resize(_merged.size() + 1);
  _merged_before.front() = 0;
  std::transform_inclusive_scan(
    _merged.begin(), _merged.end(), _merged_before.begin() + 1, std::plus{},
    [](uint64_t ends) { return static_cast<uint32_t>(std::popcount(ends)); });
  const auto runs = _merged_before.back();
  if (TooMany(runs - 1, rows, effort)) {
    return false;
  }
  _rows_per_run = rows / runs;
  _merged_for = _filtered;
  _merged_begin = begin;
  _merged_end = end;
  _rest_at = begin;
  _rest = 0;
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
  auto merged = rest(_merged).first(fits - before.begin());
  while (merged.back() == 0) {
    merged = merged.first(merged.size() - 1);
  }
  const auto end = _merged_begin + (_rest + merged.size()) * kBits -
                   std::countl_zero(merged.back());
  const bool all = end == _merged_end;
  for (auto* column : _changing) {
    auto& out = output.data[column->slot];
    const auto ended = PickMerged(rest(column->ends), merged, before);
    const auto changes = ended.count - ended[count - 1];
    const bool one_value =
      changes == 0 && column->valid.empty() && rows.count == 0 && !all;
    column->reader->RunValues(column->state, column->runs.first,
                              changes + 1 == count ? std::span<const uint64_t>{}
                                                   : std::span{ended.words},
                              one_value ? 1 : count, out, rows.count);
    column->changes = column->ended + changes;
    column->ended += ended.count;
    column->runs.first += ended.count;
    if (!column->valid.empty()) {
      auto valid = PickMerged(rest(column->valid), merged, before);
      duckdb::FlatVector::ValidityMutable(out).SliceInPlace(
        duckdb::ValidityMask{valid.words.data(), count}, rows.count, 0, count);
    }
  }
  if (!_live.empty()) {
    auto live = PickMerged(rest(_live), merged, before);
    _live_rows.SliceInPlace(duckdb::ValidityMask{live.words.data(), count},
                            rows.count, 0, count);
  }
  rows.scanned += end - _rest_at;
  rows.count += count;
  _rest += merged.size();
  _rest_at = all ? kNone : end;
  return all;
}

duckdb::idx_t DifferentRowsScanner::KeepPassing(duckdb::idx_t count,
                                                duckdb::DataChunk& output) {
  duckdb::SelectionVector passed;
  auto kept = count;
  if (!_live_rows.CheckAllValid(count)) {
    passed.Initialize(STANDARD_VECTOR_SIZE);
    kept = passed.SelectMask(_live_rows.GetData(), count);
    _live_rows.Reset();
  }
  if (_filtered) {
    _filtered->filter->executor->FilterSelection(
      passed, output.data[_filtered->slot], count, kept);
  }
  if (kept != count) {
    for (const auto* column : _changing) {
      auto& out = output.data[column->slot];
      duckdb::FlatVector::SetSize(out, count);
      out.Slice(passed, kept);
    }
  }
  return kept;
}

}  // namespace sdb::connector
