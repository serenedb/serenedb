//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/csv_scan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/mutex.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/vector_buffer.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_buffer.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_error.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_file_scanner.hpp"
#include "iresearch/formats/pushed_filters.hpp"
#include "iresearch/formats/raw_predicates.hpp"
#include "iresearch/formats/row_input.hpp"
#include "iresearch/formats/row_ranges.hpp"
#include "iresearch/formats/value_codecs.hpp"
#include "iresearch/formats/value_parsers.hpp"
#include "iresearch/function/scalar/strftime_format.hpp"
#include "iresearch/planner/table_filter_set.hpp"
#include "iresearch/planner/table_filter_state.hpp"

#include <span>

namespace duckdb {

struct CopyFormatOptions;

bool CsvDecodesDirectly(const LogicalType &type, bool icu_loaded);
string_t CsvRemoveEscape(const char *value, idx_t size, char escape, char quote, bool strict_mode, Vector &vector);
void CsvSanitize(string &text);

using CsvBufferView = HeldRowBuffer<shared_ptr<CSVBufferHandle>>;

enum class CsvSniffDecode : uint8_t { STRINGS, CHECK, SKIP };

struct CsvSniffColumn {
	CsvSniffDecode decode = CsvSniffDecode::STRINGS;
	LogicalType type;
};

struct CsvNullMatcher {
	CsvNullMatcher() = default;
	CsvNullMatcher(vector<string> strings_p, bool quoted_p)
	    : strings(std::move(strings_p)), quoted(quoted_p), empty_only(strings.size() == 1 && strings[0].empty()),
	      empty_always(empty_only && quoted) {
	}

	bool Match(const char *value, idx_t size, bool quoted_field) const {
		if (empty_always) {
			return size == 0;
		}
		if (quoted_field && !quoted) {
			return false;
		}
		if (empty_only) {
			return size == 0;
		}
		for (auto &null_string : strings) {
			if (size == null_string.size() && memcmp(null_string.data(), value, size) == 0) {
				return true;
			}
		}
		return false;
	}

	vector<string> strings;
	bool quoted = true;
	bool empty_only = false;
	bool empty_always = false;
};

struct CsvScanColumn {
	idx_t file_column;
	idx_t output_column;
	LogicalType type;
	LogicalType parse_type;
	bool validate_utf8;
	bool force_not_null;
	bool quoted_null = true;
	bool match_null = true;
	CsvNullMatcher nulls;
};

struct CsvRowError {
	CSVErrorType type;
	idx_t column;
	idx_t position;
	string message;
	string sqlstate;
	string detail;
	string hint;
	string value;
	bool has_value = false;
	bool line_value = false;
	bool line_error = false;
	bool from_lexer = false;
};

struct CsvScanSource {
	shared_ptr<CSVStateMachine> state_machine;
	shared_ptr<CSVBufferManager> buffer_manager;
	shared_ptr<CSVErrorHandler> error_handler;
	vector<std::pair<idx_t, idx_t>> projection;
	vector<LogicalType> types;
	vector<string> names;
	string path;
	idx_t file_row_number = DConstants::INVALID_INDEX;
	optional_ptr<atomic<idx_t>> bytes_read;
	optional_ptr<TableFilterSet> filters;
	bool sniffing = false;
	bool placeholder = false;
};

struct LeanSource {
	const uint32_t *begins;
	idx_t begin_stride;
	idx_t begin_bias;
	const uint32_t *ends;
	idx_t stride;
	const char *data;
	const char *limit;
	const char *valid_end = nullptr;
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
	const string *copy_null = nullptr;
	const CsvNullMatcher *nulls;
	const CopyFormatOptions *copy_options = nullptr;
	const vector<bool> *selected;
	const sel_t *rows = nullptr;
	idx_t first;
	idx_t open_end = DConstants::INVALID_INDEX;
};

struct CsvScanFilter {
	idx_t output_column;
	reference<const TableFilter> filter;
	idx_t column = DConstants::INVALID_INDEX;
	vector<RawPredicate> raw;
	shared_ptr<RawContains> contains;
};

class CsvScanGlobal {
public:
	CsvScanGlobal(ClientContext &context, const CSVReaderOptions &options, CsvScanSource source);
	CsvScanGlobal(ClientContext &context, CSVFileScan &file, optional_ptr<TableFilterSet> filters);

	idx_t MaxThreads() const;
	bool Claim(idx_t &range) {
		return ranges->Claim(range);
	}
	bool FinishRange(idx_t range, idx_t lines);
	bool AllFinished() const {
		return ranges->AllFinished();
	}
	shared_ptr<CSVBufferHandle> Buffer(idx_t buffer) const {
		return source.buffer_manager->GetBuffer(buffer);
	}

public:
	ClientContext &context;
	const CSVReaderOptions &options;
	CsvScanSource source;
	CsvGrammar grammar;
	unique_ptr<RowLexer> lean;
	unique_ptr<RowInput> input;
	shared_ptr<RowSource> whole;
	unique_ptr<RowRanges> ranges;
	idx_t num_columns = 0;
	bool count_only = false;
	bool lean_batches = false;
	vector<CsvScanColumn> columns;
	vector<CsvScanFilter> filters;
	vector<bool> filtered;
	bool late_materialization = false;
	StrpTimeFormat date_format;
	StrpTimeFormat timestamp_format;
	char decimal_separator = '.';
	CsvNullMatcher extra_nulls;
	bool empty_is_null = false;
	bool ignore_errors = false;
	bool print_line = true;
	idx_t skip_rows = 0;
	bool skip_bom = false;
	idx_t start = 0;
	idx_t start_lines = 0;
	optional_ptr<const CopyFromRules> copy;
	shared_ptr<const CopyFromRules> text_rules;
	bool protocol = false;
	bool copy_end_marker = false;
	bool copy_tail_fails = false;
	atomic<idx_t> copy_marker_range {DConstants::INVALID_INDEX};
	atomic<idx_t> copy_data_range {0};

private:
	void FindStart(idx_t size, const RowSource &rows);
	NewLineIdentifier CopyInputLineEnds(const RowSource &rows) const;
	void MatchCopyHeader(RowSource &rows) const;
};

struct CsvLookupRun {
	idx_t first;
	shared_ptr<RowBytes> bytes;
	idx_t anchor;
};

class CsvScan {
public:
	explicit CsvScan(CsvScanGlobal &global);
	void UseFilterOrder(optional_ptr<AdaptiveFilter> order) {
		pushed_filters.UseOrder(order);
	}
	bool Park(TableFunctionInput &input) {
		return reserved && !started && global.ranges->Park(range, input);
	}
	~CsvScan();

	void Start(idx_t range);
	bool Scan(DataChunk &output, idx_t max_rows = STANDARD_VECTOR_SIZE);
	idx_t Lookup(std::span<const int64_t> offsets, std::span<idx_t> result_rows, DataChunk &output);
	bool Done() const {
		return done;
	}
	bool UsedUnstrictness() const {
		return used_unstrictness || cursor.unstrict || cursor.extras_dropped;
	}
	bool EverQuoted() const {
		return cursor.ever_quoted;
	}
	bool EverEscaped() const {
		return cursor.ever_escaped;
	}
	void SniffColumns(vector<CsvSniffColumn> columns, const ValueParseContext &context);
	bool SniffPassed(idx_t column) const {
		return sniff_columns[column].decode == CsvSniffDecode::CHECK && sniff_checking[column];
	}

	static bool NeedsFlushCast(const CsvScanColumn &column);
	static bool EvaluatesOnFieldBytes(const Expression &expr);

private:
	void Prepare();
	void ReserveParseRows(idx_t rows);
	bool ScanRange(DataChunk &output, idx_t max_rows);
	bool ScanLean(DataChunk &output, idx_t max_rows);
	void DecodeLean(idx_t count, DataChunk &output);
	void DecodeLookupRuns(idx_t count, RowCursor merged, DataChunk &output);
	void DecodeLeanBatch(idx_t first, idx_t count, DataChunk &output);
	void FinishLeanChunk(idx_t count, DataChunk &output);
	void ReportAndCast(idx_t first, idx_t count, idx_t cast_count, bool late, DataChunk &output);
	void DecodeLeanColumn(idx_t column, idx_t first, idx_t count, DataChunk &output, bool selected_only, idx_t valid_to,
	                      const shared_ptr<RowBytes> &window, bool hold);
	LeanSource LeanSourceFor(const CsvScanColumn &column, idx_t first, bool selected_only,
	                         const RowBytes &window) const;
	bool SniffDecodes(idx_t column, idx_t first, idx_t count, bool utf8_valid, DataChunk &output);
	void SniffStrings(idx_t column, idx_t end, DataChunk &output);
	void FinishSniffChunk(idx_t count, idx_t max_rows, DataChunk &output);
	idx_t OpenFieldEnd() const {
		return cursor.open_quote ? bytes->size : DConstants::INVALID_INDEX;
	}
	bool LeanRawFilter(idx_t count);
	void LeanRowNumbers(idx_t count, DataChunk &output);
	void LeanRetry(const CsvScanColumn &column, Vector &vector, idx_t valid_to);
	CsvField LeanField(const CsvScanColumn &column, idx_t row) const;
	CsvRow LeanRow(idx_t row) const;
	bool LeanNullExtra(idx_t begin, idx_t end, uint32_t end_bits) const;
	CSVErrorType EventType(const RowEvent &event) const;
	CsvRowError EventError(const RowEvent &event) const;
	void LeanRowErrors(idx_t row, const RowAnomaly *anomaly, vector<RowEvent>::const_iterator &event, bool unfinished,
	                   bool long_row, vector<CsvRowError> &values, vector<CsvRowError> &errors);
	idx_t LeanLinesAt(idx_t position);
	void LeanReport(idx_t first, idx_t count);
	void ClearRowState(idx_t first, idx_t count);
	Vector &Target(idx_t column, DataChunk &output);
	idx_t Filter(idx_t count, DataChunk &output);
	idx_t FilterLazily(idx_t count, DataChunk &output, idx_t valid_to);
	idx_t SourceRow(idx_t row) const {
		return survivors ? survivors->get_index(row) : row;
	}
	bool DecodeValue(const CsvScanColumn &column, const CsvField &field, Vector &vector, idx_t row, idx_t valid_to,
	                 CsvRowError &error);
	bool DecodeCopyValue(const CsvScanColumn &column, idx_t row, Vector &vector, idx_t target, idx_t valid_to,
	                     CsvRowError &error);
	idx_t ValidTo(idx_t from, idx_t to) const;
	bool ParseField(const CsvScanColumn &column, const char *value, idx_t size, bool owned, bool known_valid,
	                idx_t position, Vector &vector, idx_t row, CsvRowError &error);
	idx_t FieldBegin(idx_t file_column, idx_t row) const;
	std::string_view RawField(idx_t file_column, idx_t row) const;
	idx_t CopyEndMarker(idx_t first, idx_t count, idx_t &tail);
	void ReportCopyTail(idx_t row);
	void ApplyCopyDefaults(DataChunk &output, idx_t only = DConstants::INVALID_INDEX);
	CSVError CopyRowError(const CsvRow &row, const CsvRowError &error);
	void ReportRow(idx_t row_idx, const CsvRow &row, vector<CsvRowError> &errors);
	void Report(idx_t row, CSVError &error, bool force);
	void FlushCasts(idx_t from, idx_t count, DataChunk &output, bool late, bool filter_pass,
	                idx_t only = DConstants::INVALID_INDEX);
	void FlushCast(idx_t column, idx_t from, idx_t count, DataChunk &output);
	string LineText(const CsvRow &row, bool &first_nl) const;

private:
	CsvScanGlobal &global;
	CsvScanSource &source;
	const CSVReaderOptions &options;
	const CsvGrammar &grammar;
	RowRangeReader reader;
	shared_ptr<RowBytes> &bytes;
	RowCursor &cursor;
	RowFields &fields;
	idx_t base = 0;
	bool done = true;
	bool started = false;
	bool reserved = false;
	idx_t lean_rows = DConstants::INVALID_INDEX;
	bool counting = false;
	bool chunk_open = false;
	idx_t chunk_rows = 0;
	idx_t chunk_decoded = 0;
	const RowBytes *held = nullptr;
	bool used_unstrictness = false;
	idx_t range = 0;
	std::span<const int64_t> lookup_offsets;
	unique_ptr<RowLookup> row_lookup;
	vector<idx_t> lookup_rows;
	vector<CsvLookupRun> lookup_runs;
	vector<vector<CsvRowError>> value_errors;
	vector<bool> failed;
	vector<bool> selected;
	vector<idx_t> retry;
	bool lean_errors = false;
	bool rows_failed = false;
	PushedFilters pushed_filters;
	SelectionVector filter_selection;
	SelectionVector filter_candidates;
	SelectionVector keep;
	optional_ptr<const SelectionVector> survivors;
	bool kept_sliced = false;
	vector<CsvRowError> row_errors;
	bool prepared = false;
	idx_t parse_rows = 0;
	DataChunk parse_chunk;
	DataChunk scratch_chunk;
	vector<unique_ptr<ValueDecoder>> type_decoders;
	vector<optional_ptr<ValueDecoder>> decoders;
	vector<idx_t> parse_slots;
	idx_t parse_slot_count = 0;
	idx_t shared_parse_slot = DConstants::INVALID_INDEX;
	bool fused_casts = false;
	bool decoded_text_shared = false;
	vector<vector<idx_t>> copy_defaulted;
	vector<unique_ptr<ExpressionExecutor>> copy_defaults;
	string copy_buffer;
	string number_buffer;
	bool copy_ended = false;
	bool copy_tail_reported = false;
	vector<CsvSniffColumn> sniff_columns;
	ValueParseContext sniff_context {};
	vector<bool> sniff_checking;
	vector<unique_ptr<Vector>> sniff_scratch;
	vector<std::pair<idx_t, shared_ptr<RowBytes>>> sniff_batches;
};

} // namespace duckdb
