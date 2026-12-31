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

#pragma once

#include <bitset>
#include <exception>
#include <optional>
#include <span>

#include "server/formats/csv/scan.hpp"

namespace duckdb {

struct CsvColumnCounts {
  idx_t MostFrequentColumns() const;
  bool LastValueAlwaysEmpty(idx_t row) const { return row >= filled_rows; }

  std::vector<RowCount> rows;
  idx_t filled_rows = 0;
  bool error = false;
};

struct CsvSampleShape {
  bool acceptable = false;
  bool rows_consistent = false;
  bool valid_comments = false;
  idx_t num_cols = 1;
  idx_t dirty_notes = 0;
  idx_t dirty_notes_minus_comments = 0;
  idx_t empty_lines = 0;
  idx_t consistent_rows = 0;
  idx_t padding_count = 0;
  idx_t comment_rows = 0;
  idx_t ignored_rows = 0;
};

class CsvSniffScanner {
 public:
  CsvSniffScanner(std::shared_ptr<CSVBufferManager> buffer_manager,
                  std::shared_ptr<CSVStateMachine> state_machine,
                  std::shared_ptr<CSVErrorHandler> error_handler,
                  CsvSniffMode mode = CsvSniffMode::DETECT);

  CsvSniffScanner& ParseChunk(idx_t rows = CSVReaderOptions::sniff_size);
  bool PlainRows() const { return scan->PlainRows(); }
  bool HintsAtOtherDialect() const { return scan->HintsAtOtherDialect(); }
  DataChunk& ToChunk() { return chunk; }
  void SniffColumns(std::vector<CsvSniffColumn> columns,
                    const ValueParseContext& context) {
    scan->SniffColumns(std::move(columns), context);
  }
  bool SniffPassed(idx_t column) const { return scan->SniffPassed(column); }
  bool FinishedFile() const { return scan->Done(); }
  bool UsedUnstrictness() const { return scan->UsedUnstrictness(); }
  CSVStateMachine& GetStateMachine() const { return *state_machine; }

 public:
  std::shared_ptr<CSVStateMachine> state_machine;
  std::shared_ptr<CSVErrorHandler> error_handler;

 private:
  std::unique_ptr<CsvScanGlobal> global;
  std::unique_ptr<CsvScan> scan;
  DataChunk chunk;
};

class CsvSniffSource final : public RowSource {
 public:
  explicit CsvSniffSource(CSVBufferManager& manager_p)
    : manager(manager_p), starts{0} {}

  idx_t Read(char* data, idx_t count, idx_t offset) const override {
    return ReadViews(data, count, offset);
  }
  bool Viewable() const override { return true; }
  idx_t View(idx_t offset, idx_t want,
             std::vector<RowView>& views) const override;
  optional_idx End() const override {
    return last ? optional_idx(starts.back()) : optional_idx();
  }
  const std::vector<idx_t>& Starts() const { return starts; }

 private:
  bool Next() const;
  idx_t Locate(idx_t offset) const;

  CSVBufferManager& manager;
  mutable std::vector<idx_t> starts;
  mutable bool last = false;
};

class CsvColumnCounter {
 public:
  CsvColumnCounter(CSVBufferManager& buffer_manager,
                   const CSVReaderOptions& options, const RowDialect& dialect,
                   std::shared_ptr<CSVErrorHandler> error_handler,
                   idx_t max_rows, idx_t start = 0);
  CsvColumnCounter(const CsvColumnCounter& other, const RowDialect& dialect);

  const CsvColumnCounts& ParseChunk();
  const CsvColumnCounts& GetResult() const { return result; }
  bool FinishedFile() const {
    return finished || window.PartsEnd() == window.PartsBegin();
  }
  bool EverQuoted() const { return cursor.ever_quoted; }
  bool EverEscaped() const { return cursor.ever_escaped; }
  const RowDialect& Dialect() const { return lexer.Dialect(); }
  idx_t CountedTo() const;

  static idx_t SkipRows(CSVBufferManager& buffer_manager,
                        const RowDialect& dialect, idx_t rows);

 public:
  std::shared_ptr<CSVErrorHandler> error_handler;
  std::exception_ptr failure;
  std::optional<CsvSampleShape> shape;

 private:
  bool AtEnd() const;
  bool NextBoundary(idx_t& boundary) const;
  bool CheckRows(idx_t first);
  bool IsEndMarker(const RowCount& row) const;
  std::string LineText(idx_t begin, idx_t end) const;
  bool LineTooLong(idx_t begin, idx_t end);

 private:
  const CSVReaderOptions& options;
  const idx_t max_rows;
  bool done = false;
  bool finished = false;
  CsvColumnCounts result;
  RowLexer lexer;
  RowCursor cursor;
  CsvSniffSource source;
  RowRanges ranges;
  RowWindow window;
  idx_t next_boundary = 1;
};

struct CsvDialectCandidate {
  CSVStateMachineOptions options;
  RowDialect dialect;
  std::shared_ptr<CsvColumnCounter> counter;
  std::shared_ptr<CSVStateMachine> state_machine;
};

RowDialect CountingDialect(const RowDialect& dialect,
                           const std::bitset<256>& present,
                           const std::bitset<256>& requoted);
void MarkCandidateBytes(const char* data, idx_t begin, idx_t end,
                        const std::bitset<256>& tracked,
                        const std::bitset<256>& doubling,
                        std::bitset<256>& present, std::bitset<256>& requoted);

class CsvCandidateBytes {
 public:
  static constexpr idx_t START_BYTES = 1 << 20;

  CsvCandidateBytes(CSVBufferManager& buffer_manager,
                    std::span<const CsvDialectCandidate> candidates);

  bool Covers(idx_t end);
  RowDialect Counting(const RowDialect& dialect) const {
    return CountingDialect(dialect, present, requoted);
  }
  bool SmallFile() const {
    return first->is_last_buffer && first->actual_size <= START_BYTES;
  }

 private:
  std::shared_ptr<CSVBufferHandle> first;
  std::bitset<256> tracked;
  std::bitset<256> present;
  std::bitset<256> doubling;
  std::bitset<256> requoted;
  idx_t covered = 0;
};

}  // namespace duckdb
