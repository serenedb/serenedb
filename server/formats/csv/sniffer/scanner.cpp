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

#include "server/formats/csv/sniffer/scanner.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>

#include <algorithm>
#include <bit>

#include "iresearch/utils/bits/csv_simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"

namespace duckdb {

CsvColumnCounts::CsvColumnCounts(CSVStateMachine& state_machine_p,
                                 idx_t result_size_p)
  : state_machine(state_machine_p), result_size(result_size_p) {
  column_counts.reserve(result_size);
}

idx_t CsvColumnCounts::GetMostFrequentColumnCount() const {
  if (rows_per_column_count.empty()) {
    return 1;
  }
  idx_t column_count = 0;
  idx_t current_max = 0;
  for (auto& entry : rows_per_column_count) {
    if (entry.rows > current_max ||
        (entry.rows == current_max && entry.columns > column_count)) {
      current_max = entry.rows;
      column_count = entry.columns;
    }
  }
  return column_count;
}

void CsvColumnCounts::CountRow(idx_t columns) {
  for (auto& entry : rows_per_column_count) {
    if (entry.columns == columns) {
      entry.rows++;
      return;
    }
  }
  rows_per_column_count.push_back({columns, 1});
}

CsvSniffScanner::CsvSniffScanner(
  std::shared_ptr<CSVBufferManager> buffer_manager,
  std::shared_ptr<CSVStateMachine> state_machine_p,
  std::shared_ptr<CSVErrorHandler> error_handler_p, idx_t result_size_p)
  : state_machine(std::move(state_machine_p)),
    error_handler(std::move(error_handler_p)),
    result_size(result_size_p) {
  CsvScanSource source;
  source.state_machine = state_machine;
  source.error_handler = error_handler;
  source.path = buffer_manager->GetFilePath();
  source.sniffing = true;
  const idx_t columns = state_machine->dialect_options.num_cols;
  std::vector<LogicalType> types(columns, LogicalType::VARCHAR);
  for (idx_t i = 0; i < columns; i++) {
    source.projection.emplace_back(i, i);
  }
  source.types = types;
  auto& context = buffer_manager->context;
  source.buffer_manager = std::move(buffer_manager);
  global = std::make_unique<CsvScanGlobal>(context, state_machine->options,
                                           std::move(source));
  scan = std::make_unique<CsvScan>(*global);
  scan->Start(0);
  auto& allocator = Allocator::Get(context);
  chunk.Initialize(allocator, types);
  part.Initialize(allocator, types);
}

CsvSniffScanner& CsvSniffScanner::ParseChunk() {
  chunk.Reset();
  while (chunk.size() < result_size && !scan->Done()) {
    if (chunk.size() == 0) {
      scan->Scan(chunk, result_size);
      chunk.Flatten();
      continue;
    }
    part.Reset();
    scan->Scan(part, result_size - chunk.size());
    if (part.size() > 0) {
      chunk.Append(part);
    }
  }
  ever_quoted = scan->EverQuoted();
  ever_escaped = scan->EverEscaped();
  used_unstrictness = scan->UsedUnstrictness();
  return *this;
}

bool CsvSniffSource::Next() const {
  if (last) {
    return false;
  }
  auto handle = manager.GetBuffer(starts.size() - 1);
  if (!handle) {
    last = true;
    return false;
  }
  starts.push_back(starts.back() + handle->actual_size);
  last = handle->is_last_buffer;
  return true;
}

idx_t CsvSniffSource::Locate(idx_t offset) const {
  while (offset >= starts.back()) {
    if (!Next()) {
      return DConstants::INVALID_INDEX;
    }
  }
  return NumericCast<idx_t>(absl::c_upper_bound(starts, offset) -
                            starts.begin()) -
         1;
}

idx_t CsvSniffSource::View(idx_t offset, idx_t want,
                           std::vector<RowView>& views) const {
  const idx_t index = Locate(offset);
  if (index == DConstants::INVALID_INDEX) {
    return 0;
  }
  auto handle = manager.GetBuffer(index);
  if (!handle) {
    return 0;
  }
  const idx_t within = offset - starts[index];
  const idx_t size = starts[index + 1] - offset;
  const char* data = handle->Ptr() + within;
  views.push_back(RowView{std::make_shared<CsvBufferView>(std::move(handle)),
                          data, offset, size});
  return size;
}

CsvColumnCounter::CsvColumnCounter(
  std::shared_ptr<CSVBufferManager> buffer_manager_p,
  std::shared_ptr<CSVStateMachine> state_machine_p,
  std::shared_ptr<CSVErrorHandler> error_handler_p, idx_t result_size,
  idx_t start)
  : buffer_manager(std::move(buffer_manager_p)),
    state_machine(std::move(state_machine_p)),
    error_handler(std::move(error_handler_p)),
    result(*state_machine, result_size),
    lexer(RowDialect::For(*state_machine), 1,
          state_machine->options.maximum_line_size.GetValue(), false) {
  if (start == DConstants::INVALID_INDEX) {
    done = true;
    start = 0;
  }
  source = std::make_unique<CsvSniffSource>(*buffer_manager);
  ranges = std::make_unique<RowRanges>(
    Allocator::Get(buffer_manager->context), *source, 0,
    std::numeric_limits<idx_t>::max(), DConstants::INVALID_INDEX);
  window = std::make_unique<RowWindow>(*ranges);
  window->StartViews(start);
  window->Read(start);
  lexer.Start(cursor, start, true, false);
  cursor.file_start = true;
  cursor.line_start = start;
  rows.reserve(result_size + 1);
}

idx_t CsvColumnCounter::SkipRows(CSVBufferManager& buffer_manager,
                                 const CSVStateMachine& state_machine,
                                 idx_t rows) {
  if (rows == 0) {
    return 0;
  }
  RowSkip skip(RowDialect::For(state_machine).SkippedLines(), rows);
  idx_t offset = 0;
  for (idx_t index = 0;; index++) {
    auto handle = buffer_manager.GetBuffer(index);
    if (!handle) {
      return skip.Feed(nullptr, offset, offset, true)
               ? skip.Start()
               : DConstants::INVALID_INDEX;
    }
    if (skip.Feed(handle->Ptr(), offset, offset + handle->actual_size,
                  handle->is_last_buffer)) {
      return skip.Start();
    }
    offset += handle->actual_size;
    if (handle->is_last_buffer) {
      return DConstants::INVALID_INDEX;
    }
  }
}

std::unique_ptr<CsvSniffScanner> CsvColumnCounter::SniffScanner() const {
  return std::make_unique<CsvSniffScanner>(buffer_manager, state_machine,
                                           error_handler, result.result_size);
}

bool CsvColumnCounter::AtEnd() const {
  const auto end = source->End();
  return end.IsValid() && window->read_to >= end.GetIndex();
}

bool CsvColumnCounter::NextBoundary(idx_t& boundary) const {
  const auto& starts = source->Starts();
  if (next_boundary + 1 >= starts.size()) {
    return false;
  }
  boundary = starts[next_boundary];
  return true;
}

idx_t CsvColumnCounter::CountedTo() const {
  const auto& starts = source->Starts();
  if (starts.size() < 2 || window->read_to > starts[1]) {
    return DConstants::INVALID_INDEX;
  }
  return std::min(cursor.pos + CSV_BLOCK_BYTES + lexer.Lookahead(), starts[1]);
}

void CsvColumnCounter::CountLike(const CsvColumnCounter& other) {
  result.column_counts.assign(
    other.result.column_counts.begin(),
    other.result.column_counts.begin() + other.result.result_position);
  result.rows_per_column_count = other.result.rows_per_column_count;
  result.result_position = other.result.result_position;
  result.error = other.result.error;
  cursor = other.cursor;
  window->Share(*other.window);
  next_boundary = other.next_boundary;
  done = other.done;
  finished = other.finished;
  ever_quoted = other.ever_quoted;
  ever_escaped = other.ever_escaped;
  used_unstrictness = other.used_unstrictness;
}

CsvCandidateBytes::CsvCandidateBytes(
  CSVBufferManager& buffer_manager,
  std::span<const std::unique_ptr<CsvColumnCounter>> counters)
  : first(buffer_manager.GetBuffer(0)) {
  for (auto& counter : counters) {
    auto& dialect = counter->Dialect();
    if (dialect.delimiter_size == 1) {
      tracked.set(static_cast<uint8_t>(dialect.delimiter));
    }
    tracked.set(static_cast<uint8_t>(dialect.quote));
    tracked.set(static_cast<uint8_t>(dialect.escape));
    tracked.set(static_cast<uint8_t>(dialect.comment));
    if (dialect.strict && dialect.escape == dialect.quote) {
      doubling.set(static_cast<uint8_t>(dialect.quote));
    }
  }
  tracked.reset(0);
  doubling.reset(0);
  D_ASSERT(first);
  Covers(std::min<idx_t>(first->actual_size, START_BYTES));
  std::vector<RowDialect> counting;
  counting.reserve(counters.size());
  for (idx_t i = 0; i < counters.size(); i++) {
    counting.push_back(Counting(counters[i]->Dialect()));
    counters[i]->group = i;
    for (idx_t j = 0; j < i; j++) {
      if (counting[j] == counting[i]) {
        counters[i]->group = counters[j]->group;
        break;
      }
    }
  }
  next_group = counters.size();
}

bool CsvCandidateBytes::Covers(idx_t end) {
  if (end == DConstants::INVALID_INDEX) {
    return false;
  }
  D_ASSERT(end <= first->actual_size);
  if (end <= covered) {
    return true;
  }
  MarkCandidateBytes(first->Ptr(), covered, end, tracked, doubling, present,
                     requoted);
  covered = end;
  return true;
}

void MarkCandidateBytes(const char* data, idx_t begin, idx_t end,
                        const std::bitset<256>& tracked,
                        const std::bitset<256>& doubling,
                        std::bitset<256>& present, std::bitset<256>& requoted) {
  char missing[256];
  idx_t missing_count = 0;
  char doubled[256];
  idx_t doubled_count = 0;
  for (idx_t byte = 1; byte < 256; byte++) {
    if (tracked[byte] && !present[byte]) {
      missing[missing_count++] = static_cast<char>(byte);
    }
    if (doubling[byte] && !requoted[byte]) {
      doubled[doubled_count++] = static_cast<char>(byte);
    }
  }
  for (idx_t block = begin;
       block < end && (missing_count > 0 || doubled_count > 0);
       block += CSV_BLOCK_BYTES) {
    const idx_t available = std::min<idx_t>(end - block, CSV_BLOCK_BYTES);
    const auto vector = LoadBlock(data + block, available);
    const uint64_t valid = irs::LowBits(available);
    for (idx_t i = 0; i < missing_count;) {
      if (vector.Equal(missing[i]) & valid) {
        present.set(static_cast<uint8_t>(missing[i]));
        missing[i] = missing[--missing_count];
      } else {
        i++;
      }
    }
    for (idx_t i = 0; i < doubled_count;) {
      bool found = false;
      for (uint64_t bits = vector.Equal(doubled[i]) & valid; bits && !found;
           bits &= bits - 1) {
        idx_t next = block + static_cast<idx_t>(std::countr_zero(bits)) + 1;
        while (next < end && data[next] == ' ') {
          next++;
        }
        found = next == end || data[next] == doubled[i];
      }
      if (found) {
        requoted.set(static_cast<uint8_t>(doubled[i]));
        doubled[i] = doubled[--doubled_count];
      } else {
        i++;
      }
    }
  }
}

RowDialect CountingDialect(const RowDialect& dialect,
                           const std::bitset<256>& present,
                           const std::bitset<256>& requoted) {
  const auto absent = [&](char byte) {
    return byte == '\0' || !present[static_cast<uint8_t>(byte)];
  };
  auto result = dialect;
  if (result.delimiter_size == 1 && absent(result.delimiter)) {
    result.delimiter = '\0';
  }
  if (result.strict && absent(result.comment)) {
    result.comment = '\0';
  }
  const bool quote_absent = absent(result.quote);
  if (quote_absent) {
    result.quote = '\0';
    result.quoting = RowQuoting::NONE;
    result.reopen = false;
    result.quoted_spaces = false;
  }
  if (absent(result.escape)) {
    result.escape = '\0';
    result.backslash = false;
    if (quote_absent) {
      result.escape_in_quotes = false;
      result.unquoted_escape = false;
    }
  }
  if (result.strict && result.quote && result.escape == result.quote &&
      !requoted[static_cast<uint8_t>(result.quote)]) {
    result.escape = '\0';
    result.reopen = false;
  }
  return result;
}

std::string CsvColumnCounter::LineText(idx_t begin, idx_t end) const {
  std::string line;
  const auto& bytes = *window->bytes;
  const char* data = bytes.data;
  const idx_t base = bytes.offset;
  const idx_t from = std::max(begin, base);
  const idx_t to = std::min(end, window->read_to);
  if (from < to) {
    idx_t position = from;
    const char first = data[position - base];
    if (position == begin && (first == '\n' || first == '\r')) {
      position++;
    }
    line.append(data + (position - base), to - position);
  }
  CsvSanitize(line);
  return line;
}

bool CsvColumnCounter::LineTooLong(idx_t begin, idx_t end) {
  auto& options = state_machine->options;
  if (end - begin <= options.maximum_line_size.GetValue()) {
    return false;
  }
  auto line = LineText(begin, end);
  auto error = CSVError::LineSizeError(options, LinesPerBoundary(), line, begin,
                                       options.file_path);
  error_handler->Error(error);
  result.error = true;
  return true;
}

bool CsvColumnCounter::AddRows(idx_t first) {
  idx_t boundary;
  for (idx_t i = first; i < rows.size(); i++) {
    auto& row = rows[i];
    while (NextBoundary(boundary) && boundary < row.end) {
      next_boundary++;
      if (row.begin < boundary && LineTooLong(row.begin, boundary)) {
        return false;
      }
    }
    if (IsEndMarker(row)) {
      finished = true;
      return false;
    }
    AddRow(row);
  }
  while (NextBoundary(boundary) && boundary <= cursor.pos) {
    next_boundary++;
    if (cursor.line_start < boundary &&
        LineTooLong(cursor.line_start, boundary)) {
      return false;
    }
  }
  return true;
}

bool CsvColumnCounter::IsEndMarker(const RowCount& row) const {
  if (!lexer.Dialect().backslash || row.columns != 1 ||
      row.end == DConstants::INVALID_INDEX) {
    return false;
  }
  const auto& bytes = *window->bytes;
  const std::string_view line{bytes.data + (row.begin - bytes.offset),
                              row.end - row.begin};
  return absl::StripTrailingAsciiWhitespace(line) == "\\.";
}

void CsvColumnCounter::AddRow(const RowCount& row) {
  if (row.end != DConstants::INVALID_INDEX) {
    LineTooLong(row.begin, row.end);
  }
  auto& count = result.column_counts.emplace_back();
  count.number_of_columns = row.columns;
  count.empty_lines = row.empty_lines;
  count.is_comment = (row.flags & ROW_COUNT_COMMENT) != 0;
  count.is_mid_comment = (row.flags & ROW_COUNT_MID_COMMENT) != 0;
  count.last_value_always_empty = true;
  result.CountRow(row.columns);
  if (!(row.flags & ROW_COUNT_EMPTY_LAST)) {
    for (idx_t index = result.result_position + 1; index-- > 0;) {
      if (!result.column_counts[index].last_value_always_empty) {
        break;
      }
      result.column_counts[index].last_value_always_empty = false;
    }
  }
  result.result_position++;
}

CsvColumnCounts& CsvColumnCounter::ParseChunk() {
  result.result_position = 0;
  result.column_counts.clear();
  if (done || FinishedFile()) {
    return result;
  }
  rows.clear();
  RowShapes shapes{rows, result.result_size};
  const idx_t need = CSV_BLOCK_BYTES + lexer.Lookahead();
  while (rows.size() < result.result_size && !cursor.invalid) {
    const idx_t window_end = window->read_to;
    const bool at_end = AtEnd();
    if (window_end - cursor.pos < need && !at_end) {
      if (result.error && window_end == window->PartsEnd()) {
        break;
      }
      window->Read(
        std::min(std::min(cursor.pos, cursor.line_start), window_end));
      continue;
    }
    D_ASSERT(cursor.ok);
    const idx_t first = rows.size();
    const auto& bytes = *window->bytes;
    lexer.CountRows(cursor, bytes.data, bytes.offset, window_end, at_end,
                    shapes);
    if (!AddRows(first)) {
      break;
    }
    if (at_end && cursor.pos >= window_end && !cursor.invalid &&
        rows.size() < result.result_size) {
      const idx_t before = rows.size();
      lexer.FinishCount(cursor, rows);
      AddRows(before);
      finished = true;
      result.error = result.error || cursor.unterminated;
      break;
    }
  }
  if (cursor.invalid) {
    result.result_position = 0;
    result.column_counts.clear();
    result.error = true;
  }
  ever_quoted = cursor.ever_quoted;
  ever_escaped = cursor.ever_escaped;
  used_unstrictness = cursor.unstrict;
  return result;
}

}  // namespace duckdb
