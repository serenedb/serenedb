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
#include <span>

#include "server/formats/csv/scan.hpp"

namespace duckdb {

struct CsvColumnCount {
  idx_t number_of_columns = 0;
  bool last_value_always_empty = true;
  bool is_comment = false;
  bool is_mid_comment = false;
  idx_t empty_lines = 0;
};

struct CsvRowsWithColumns {
  idx_t columns;
  idx_t rows;
};

class CsvColumnCounts {
 public:
  CsvColumnCounts(CSVStateMachine& state_machine, idx_t result_size);

  CsvColumnCount& operator[](idx_t index) { return column_counts[index]; }
  idx_t GetMostFrequentColumnCount() const;
  void CountRow(idx_t columns);

 public:
  CSVStateMachine& state_machine;
  std::vector<CsvColumnCount> column_counts;
  std::vector<CsvRowsWithColumns> rows_per_column_count;
  const idx_t result_size;
  idx_t result_position = 0;
  bool error = false;
};

class CsvSniffScanner {
 public:
  CsvSniffScanner(std::shared_ptr<CSVBufferManager> buffer_manager,
                  std::shared_ptr<CSVStateMachine> state_machine,
                  std::shared_ptr<CSVErrorHandler> error_handler,
                  idx_t result_size);

  CsvSniffScanner& ParseChunk();
  DataChunk& ToChunk() { return chunk; }
  void SniffColumns(std::vector<CsvSniffColumn> columns,
                    const ValueParseContext& context) {
    scan->SniffColumns(std::move(columns), context);
  }
  bool SniffPassed(idx_t column) const { return scan->SniffPassed(column); }
  bool FinishedFile() const { return scan->Done(); }
  CSVStateMachine& GetStateMachine() const { return *state_machine; }

 public:
  std::shared_ptr<CSVStateMachine> state_machine;
  std::shared_ptr<CSVErrorHandler> error_handler;
  bool ever_quoted = false;
  bool ever_escaped = false;
  bool used_unstrictness = false;

 private:
  const idx_t result_size;
  std::unique_ptr<CsvScanGlobal> global;
  std::unique_ptr<CsvScan> scan;
  DataChunk chunk;
  DataChunk part;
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
  CsvColumnCounter(std::shared_ptr<CSVBufferManager> buffer_manager,
                   std::shared_ptr<CSVStateMachine> state_machine,
                   std::shared_ptr<CSVErrorHandler> error_handler,
                   idx_t result_size, idx_t start = 0);

  CsvColumnCounts& ParseChunk();
  CsvColumnCounts& GetResult() { return result; }
  CSVStateMachine& GetStateMachine() const { return *state_machine; }
  std::unique_ptr<CsvSniffScanner> SniffScanner() const;
  bool FinishedFile() const {
    return finished || window->PartsEnd() == window->PartsBegin();
  }
  const RowDialect& Dialect() const { return lexer.Dialect(); }
  idx_t CountedTo() const;
  void CountLike(const CsvColumnCounter& other);

  static idx_t SkipRows(CSVBufferManager& buffer_manager,
                        const CSVStateMachine& state_machine, idx_t rows);

 public:
  std::shared_ptr<CSVBufferManager> buffer_manager;
  std::shared_ptr<CSVStateMachine> state_machine;
  std::shared_ptr<CSVErrorHandler> error_handler;
  idx_t group = 0;
  bool ever_quoted = false;
  bool ever_escaped = false;
  bool used_unstrictness = false;

 private:
  bool AtEnd() const;
  bool NextBoundary(idx_t& boundary) const;
  bool AddRows(idx_t first);
  void AddRow(const RowCount& row);
  bool IsEndMarker(const RowCount& row) const;
  std::string LineText(idx_t begin, idx_t end) const;
  bool LineTooLong(idx_t begin, idx_t end);

 private:
  bool done = false;
  bool finished = false;
  CsvColumnCounts result;
  RowLexer lexer;
  RowCursor cursor;
  std::vector<RowCount> rows;
  std::unique_ptr<CsvSniffSource> source;
  std::unique_ptr<RowRanges> ranges;
  std::unique_ptr<RowWindow> window;
  idx_t next_boundary = 1;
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

  CsvCandidateBytes(
    CSVBufferManager& buffer_manager,
    std::span<const std::unique_ptr<CsvColumnCounter>> counters);

  bool Covers(idx_t end);
  RowDialect Counting(const RowDialect& dialect) const {
    return CountingDialect(dialect, present, requoted);
  }
  idx_t NewGroup() { return next_group++; }

 private:
  std::shared_ptr<CSVBufferHandle> first;
  std::bitset<256> tracked;
  std::bitset<256> present;
  std::bitset<256> doubling;
  std::bitset<256> requoted;
  idx_t covered = 0;
  idx_t next_group = 0;
};

}  // namespace duckdb
