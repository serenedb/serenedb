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

#include <absl/synchronization/mutex.h>

#include <optional>
#include <span>

#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/buffer.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/formats/csv/fields.hpp"
#include "server/formats/csv/reader/buffer.hpp"
#include "server/formats/csv/reader/error.hpp"
#include "server/formats/csv/reader/file_scanner.hpp"
#include "server/formats/pushed_filters.hpp"
#include "server/formats/raw_predicates.hpp"
#include "server/formats/rows/input.hpp"
#include "server/formats/rows/ranges.hpp"
#include "server/formats/values/codecs.hpp"
#include "server/formats/values/parsers.hpp"
#include "server/function/scalar/date/strftime_format.hpp"
#include "server/planner/filter/set.hpp"
#include "server/planner/filter/state.hpp"

namespace duckdb {

bool CsvDecodesDirectly(const LogicalType& type);
string_t CsvRemoveEscape(const char* value, idx_t size, char escape, char quote,
                         bool strict_mode, Vector& vector);
void CsvSanitize(std::string& text);

using CsvBufferView = HeldRowBuffer<std::shared_ptr<CSVBufferHandle>>;

enum class CsvSniffDecode : uint8_t {
  STRINGS,
  CHECK,
  SKIP,
};

enum class CsvSniffMode : uint8_t {
  DETECT,
  COMPARE,
  MATCH_PLAIN_ROWS,
};

struct CsvSniffColumn {
  CsvSniffDecode decode = CsvSniffDecode::STRINGS;
  LogicalType type;
  bool long_years = false;
  bool checking = false;
};

struct CsvScanColumn {
  idx_t file_column;
  idx_t output_column;
  LogicalType type;
  LogicalType parse_type;
  bool validate_utf8;
  bool force_not_null;
  CsvNullMatcher nulls;
};

struct CsvRowError {
  CSVErrorType type;
  bool has_value = false;
  bool line_value = false;
  bool line_error = false;
  bool from_lexer = false;
  int errcode = 0;
  idx_t column;
  idx_t position;
  std::string message;
  std::string detail;
  std::string hint;
  std::string value;
};

struct CsvScanSource {
  std::shared_ptr<CSVStateMachine> state_machine;
  std::shared_ptr<CSVBufferManager> buffer_manager;
  std::shared_ptr<CSVErrorHandler> error_handler;
  std::vector<std::pair<idx_t, idx_t>> projection;
  std::vector<LogicalType> types;
  std::vector<std::string> names;
  std::string path;
  idx_t file_row_number = DConstants::INVALID_INDEX;
  optional_ptr<std::atomic<idx_t>> bytes_read;
  optional_ptr<TableFilterSet> filters;
  std::optional<CsvSniffMode> sniffing;
  bool placeholder = false;
};

struct LeanSource {
  const uint32_t* begins;
  idx_t begin_stride;
  idx_t begin_bias;
  const uint32_t* ends;
  idx_t stride;
  const char* data;
  const char* limit;
  const char* valid_end = nullptr;
  idx_t shift;
  char quote;
  char escape_probe;
  char unquoted_escape;
  bool quotes;
  bool doubled;
  bool padded;
  bool pad_empty;
  bool spaced;
  bool retry_flagged = false;
  bool copy_quoted = false;
  bool reject_nul = false;
  bool copy_text = false;
  const CsvNullMatcher* nulls;
  const CopyFieldRules* defaults = nullptr;
  const std::vector<bool>* selected;
  const sel_t* rows = nullptr;
  idx_t first;
  idx_t open_end = DConstants::INVALID_INDEX;
};

struct CsvScanFilter {
  idx_t output_column;
  std::reference_wrapper<const TableFilter> filter;
  idx_t column = DConstants::INVALID_INDEX;
  std::vector<RawPredicate> raw;
  std::shared_ptr<RawContains> contains;
};

struct CsvPosition {
  idx_t offset = 0;
  idx_t lines = 0;
};

class CsvScanGlobal {
 public:
  CsvScanGlobal(ClientContext& context, const CSVReaderOptions& options,
                CsvScanSource source);
  CsvScanGlobal(ClientContext& context, CSVFileScan& file,
                optional_ptr<TableFilterSet> filters);

  idx_t MaxThreads() const;
  bool Claim(idx_t& range) { return ranges->Claim(range); }
  bool FinishRange(idx_t range, idx_t lines);
  bool AllFinished() const { return ranges->AllFinished(); }
  std::shared_ptr<CSVBufferHandle> Buffer(idx_t buffer) const {
    return source.buffer_manager->GetBuffer(buffer);
  }
  const StrpTimeFormat& TimestampFormat(const LogicalType& type) const {
    return type.id() == LogicalTypeId::TIMESTAMP ? timestamp_format
                                                 : stated_timestamp_format;
  }

 public:
  ClientContext& context;
  const CSVReaderOptions& options;
  CsvScanSource source;
  CsvGrammar grammar;
  std::unique_ptr<RowLexer> lean;
  std::unique_ptr<RowInput> input;
  std::shared_ptr<RowSource> whole;
  std::unique_ptr<RowRanges> ranges;
  idx_t num_columns = 0;
  bool count_only = false;
  bool lean_batches = false;
  bool late_materialization = false;
  bool empty_is_null = false;
  bool ignore_errors = false;
  bool print_line = true;
  bool skip_bom = false;
  bool postgres_fields = false;
  bool copy_end_marker = false;
  bool copy_tail_fails = false;
  char decimal_separator = '.';
  std::vector<CsvScanColumn> columns;
  std::vector<CsvScanFilter> filters;
  std::vector<bool> filtered;
  StrpTimeFormat date_format;
  StrpTimeFormat timestamp_format;
  StrpTimeFormat stated_timestamp_format;
  CsvNullMatcher extra_nulls;
  idx_t skip_rows = 0;
  idx_t start = 0;
  idx_t start_lines = 0;
  optional_ptr<const CopyFromRules> copy;
  CopyFieldRules rules;
  std::atomic<idx_t> copy_marker_range{DConstants::INVALID_INDEX};
  std::atomic<idx_t> copy_data_range{0};

 private:
  CsvPosition SkipRows(const RowSource& rows, idx_t size,
                       const RowDialect& dialect, idx_t count,
                       CsvPosition from) const;
  CsvPosition FindStart(idx_t size, const RowSource& rows);
  NewLineIdentifier CopyInputLineEnds(const RowSource& rows) const;
  void MatchHeader(RowSource& rows, CsvPosition header) const;
};

struct CsvLookupRun {
  idx_t first;
  std::shared_ptr<RowBytes> bytes;
  idx_t anchor;
};

class CsvScan {
 public:
  explicit CsvScan(CsvScanGlobal& global);
  void UseFilterOrder(optional_ptr<AdaptiveFilter> order) {
    pushed_filters.UseOrder(order);
  }
  bool Park(TableFunctionInput& input) {
    return reserved && !started && global.ranges->Park(range, input);
  }
  ~CsvScan();

  void Start(idx_t range);
  bool Scan(DataChunk& output, idx_t max_rows = STANDARD_VECTOR_SIZE,
            optional_ptr<TableFunctionInput> function_input = nullptr);
  idx_t Lookup(std::span<const int64_t> offsets, std::span<idx_t> result_rows,
               DataChunk& output);
  bool Done() const { return done; }
  bool UsedUnstrictness() const {
    return used_unstrictness || cursor.unstrict || cursor.extras_dropped;
  }
  bool AtEnd() const { return reader.Finished() && reader.Ready() == 0; }
  bool PlainRows() const { return plain_rows; }
  bool HintsAtOtherDialect() const { return other_dialect; }
  void SniffColumns(std::vector<CsvSniffColumn> columns,
                    const ValueParseContext& context);
  bool SniffPassed(idx_t column) const {
    return sniff_columns[column].decode == CsvSniffDecode::CHECK &&
           sniff_columns[column].checking;
  }

  static bool NeedsFlushCast(const CsvScanColumn& column);
  static bool EvaluatesOnFieldBytes(const Expression& expr);

 private:
  void Prepare();
  void ReserveParseRows(idx_t rows);
  bool ScanRange(DataChunk& output, idx_t max_rows,
                 optional_ptr<TableFunctionInput> function_input);
  bool ScanLean(DataChunk& output, idx_t max_rows);
  void DecodeLean(idx_t count, DataChunk& output);
  void DecodeLookupRuns(idx_t count, RowCursor merged, DataChunk& output);
  void DecodeLeanBatch(idx_t first, idx_t count, DataChunk& output);
  void FinishLeanChunk(idx_t count, DataChunk& output);
  void ReportAndCast(idx_t first, idx_t count, idx_t cast_count, bool late,
                     DataChunk& output);
  void DecodeLeanColumn(idx_t column, idx_t first, idx_t count,
                        DataChunk& output, bool selected_only, idx_t valid_to,
                        const std::shared_ptr<RowBytes>& window, bool hold);
  LeanSource LeanSourceFor(const CsvScanColumn& column, idx_t first,
                           bool selected_only, const RowBytes& window) const;
  bool MatchesPlainRows() const {
    return source.sniffing == CsvSniffMode::MATCH_PLAIN_ROWS;
  }
  bool FindOtherDialect(idx_t first, idx_t count) const;
  bool ColumnParses(idx_t column, idx_t first, idx_t count) const;
  bool SniffDecodes(idx_t column, idx_t first, idx_t count, bool utf8_valid,
                    DataChunk& output);
  void SniffStrings(idx_t column, idx_t end, DataChunk& output);
  void FinishSniffChunk(idx_t count, idx_t max_rows, DataChunk& output);
  idx_t OpenFieldEnd() const {
    return cursor.open_quote ? bytes->size : DConstants::INVALID_INDEX;
  }
  bool LeanRawFilter(idx_t count);
  void LeanRowNumbers(idx_t count, DataChunk& output);
  void LeanRetry(const CsvScanColumn& column, Vector& vector, idx_t valid_to);
  CsvField LeanField(const CsvScanColumn& column, idx_t row) const;
  CsvRow LeanRow(idx_t row) const;
  bool LeanNullExtra(idx_t begin, idx_t end, uint32_t end_bits) const;
  CSVErrorType EventType(const RowEvent& event) const;
  CsvRowError EventError(const RowEvent& event) const;
  void LeanRowErrors(idx_t row, const RowAnomaly* anomaly,
                     std::vector<RowEvent>::const_iterator& event,
                     bool unfinished, bool long_row,
                     std::span<CsvRowError> values,
                     std::vector<CsvRowError>& errors);
  idx_t LeanLinesAt(idx_t position);
  void LeanReport(idx_t first, idx_t count);
  void ClearRowState(idx_t first, idx_t count);
  Vector& Target(idx_t column, DataChunk& output);
  idx_t Filter(idx_t count, DataChunk& output);
  idx_t FilterLazily(idx_t count, DataChunk& output, idx_t valid_to);
  idx_t SourceRow(idx_t row) const {
    return survivors ? survivors->get_index(row) : row;
  }
  bool DecodeValue(const CsvScanColumn& column, const CsvField& field,
                   Vector& vector, idx_t row, idx_t valid_to,
                   CsvRowError& error);
  bool DecodeCopyValue(const CsvScanColumn& column, idx_t row, Vector& vector,
                       idx_t target, idx_t valid_to, CsvRowError& error);
  idx_t ValidTo(idx_t from, idx_t to) const;
  ValueParseContext ParseContext(const LogicalType& type, const char* limit);
  CsvRowError CastFailure(const CsvScanColumn& column, idx_t position,
                          std::string_view value) const;
  bool TakeNull(const CsvScanColumn& column, Vector& vector, idx_t row,
                idx_t position, CsvRowError& error) const;
  bool TakeCopyDefault(const CsvScanColumn& column, Vector& vector,
                       idx_t target, idx_t position, CsvRowError& error);
  bool ParseField(const CsvScanColumn& column, const char* value, idx_t size,
                  bool owned, bool known_valid, idx_t position, Vector& vector,
                  idx_t row, CsvRowError& error);
  idx_t FieldBegin(idx_t file_column, idx_t row) const;
  std::string_view RawField(idx_t file_column, idx_t row) const;
  idx_t CopyEndMarker(idx_t first, idx_t count, idx_t& tail);
  void ReportCopyTail(idx_t row);
  void ApplyCopyDefaults(DataChunk& output,
                         idx_t only = DConstants::INVALID_INDEX);
  CSVError CopyRowError(const CsvRow& row, const CsvRowError& error);
  void ReportRow(idx_t row_idx, const CsvRow& row,
                 std::vector<CsvRowError>& errors);
  void Report(idx_t row, CSVError& error, bool force);
  void FlushCasts(idx_t from, idx_t count, DataChunk& output, bool late,
                  bool filter_pass, idx_t only = DConstants::INVALID_INDEX);
  void FlushCast(idx_t column, idx_t from, idx_t count, DataChunk& output);
  std::string LineText(const CsvRow& row, bool& first_nl) const;

 private:
  CsvScanGlobal& global;
  CsvScanSource& source;
  const CSVReaderOptions& options;
  const CsvGrammar& grammar;
  RowRangeReader reader;
  std::shared_ptr<RowBytes>& bytes;
  RowCursor& cursor;
  RowFields& fields;
  idx_t base = 0;
  bool done = true;
  bool started = false;
  bool reserved = false;
  bool cutting = false;
  bool counting = false;
  bool chunk_open = false;
  bool used_unstrictness = false;
  bool plain_rows = true;
  bool other_dialect = false;
  bool lean_errors = false;
  bool rows_failed = false;
  bool kept_sliced = false;
  bool prepared = false;
  bool fused_casts = false;
  bool decoded_text_shared = false;
  bool copy_ended = false;
  bool copy_tail_reported = false;
  idx_t lean_rows = DConstants::INVALID_INDEX;
  idx_t chunk_rows = 0;
  idx_t chunk_decoded = 0;
  const RowBytes* held = nullptr;
  idx_t range = 0;
  std::span<const int64_t> lookup_offsets;
  std::unique_ptr<RowLookup> row_lookup;
  std::vector<idx_t> lookup_rows;
  std::vector<CsvLookupRun> lookup_runs;
  std::vector<std::vector<CsvRowError>> value_errors;
  std::vector<bool> failed;
  std::vector<bool> selected;
  std::vector<idx_t> retry;
  PushedFilters pushed_filters;
  SelectionVector filter_selection;
  SelectionVector filter_candidates;
  SelectionVector keep;
  optional_ptr<const SelectionVector> survivors;
  std::vector<CsvRowError> row_errors;
  idx_t parse_rows = 0;
  DataChunk parse_chunk;
  DataChunk scratch_chunk;
  std::vector<std::unique_ptr<ValueDecoder>> type_decoders;
  std::vector<optional_ptr<ValueDecoder>> decoders;
  std::vector<idx_t> parse_slots;
  idx_t parse_slot_count = 0;
  idx_t shared_parse_slot = DConstants::INVALID_INDEX;
  std::vector<std::vector<idx_t>> copy_defaulted;
  std::vector<std::unique_ptr<ExpressionExecutor>> copy_defaults;
  std::string copy_buffer;
  std::string number_buffer;
  std::vector<CsvSniffColumn> sniff_columns;
  ValueParseContext sniff_context{};
  std::optional<TimestampTzReader> zoned;
  std::vector<std::pair<idx_t, std::shared_ptr<RowBytes>>> sniff_batches;
};

}  // namespace duckdb
