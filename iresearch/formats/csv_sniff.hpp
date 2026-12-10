//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/csv_sniff.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/bitset.hpp"
#include "iresearch/formats/csv_scan.hpp"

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
	CsvColumnCounts(CSVStateMachine &state_machine, idx_t result_size);

	CsvColumnCount &operator[](idx_t index) {
		return column_counts[index];
	}
	idx_t GetMostFrequentColumnCount() const;
	void CountRow(idx_t columns);

public:
	CSVStateMachine &state_machine;
	vector<CsvColumnCount> column_counts;
	vector<CsvRowsWithColumns> rows_per_column_count;
	const idx_t result_size;
	idx_t result_position = 0;
	bool error = false;
};

class CsvSniffScanner {
public:
	CsvSniffScanner(shared_ptr<CSVBufferManager> buffer_manager, shared_ptr<CSVStateMachine> state_machine,
	                shared_ptr<CSVErrorHandler> error_handler, idx_t result_size);

	CsvSniffScanner &ParseChunk();
	DataChunk &ToChunk() {
		return chunk;
	}
	void SniffColumns(vector<CsvSniffColumn> columns, const ValueParseContext &context) {
		scan->SniffColumns(std::move(columns), context);
	}
	bool SniffPassed(idx_t column) const {
		return scan->SniffPassed(column);
	}
	bool FinishedFile() const {
		return scan->Done();
	}
	CSVStateMachine &GetStateMachine() const {
		return *state_machine;
	}

public:
	shared_ptr<CSVStateMachine> state_machine;
	shared_ptr<CSVErrorHandler> error_handler;
	bool ever_quoted = false;
	bool ever_escaped = false;
	bool used_unstrictness = false;

private:
	const idx_t result_size;
	unique_ptr<CsvScanGlobal> global;
	unique_ptr<CsvScan> scan;
	DataChunk chunk;
	DataChunk part;
};

class CsvSniffSource final : public RowSource {
public:
	explicit CsvSniffSource(CSVBufferManager &manager);

	idx_t Read(char *data, idx_t count, idx_t offset) const override;
	bool Viewable() const override {
		return true;
	}
	idx_t View(idx_t offset, idx_t want, vector<RowView> &views) const override;
	optional_idx End() const override;
	const vector<idx_t> &Starts() const {
		return starts;
	}

private:
	bool Next() const;
	idx_t Locate(idx_t offset) const;

	CSVBufferManager &manager;
	mutable vector<idx_t> starts;
	mutable bool last = false;
};

class CsvColumnCounter {
public:
	CsvColumnCounter(shared_ptr<CSVBufferManager> buffer_manager, shared_ptr<CSVStateMachine> state_machine,
	                 shared_ptr<CSVErrorHandler> error_handler, idx_t result_size, idx_t start = 0);

	CsvColumnCounts &ParseChunk();
	CsvColumnCounts &GetResult() {
		return result;
	}
	CSVStateMachine &GetStateMachine() const {
		return *state_machine;
	}
	unique_ptr<CsvSniffScanner> SniffScanner() const;
	bool FinishedFile() const;
	const RowDialect &Dialect() const {
		return lexer.Dialect();
	}
	idx_t CountedTo() const;
	void CountLike(const CsvColumnCounter &other);

	static idx_t SkipRows(CSVBufferManager &buffer_manager, const CSVStateMachine &state_machine, idx_t rows);

public:
	shared_ptr<CSVBufferManager> buffer_manager;
	shared_ptr<CSVStateMachine> state_machine;
	shared_ptr<CSVErrorHandler> error_handler;
	bool ever_quoted = false;
	bool ever_escaped = false;
	bool used_unstrictness = false;
	idx_t group = 0;

private:
	bool AtEnd() const;
	bool NextBoundary(idx_t &boundary) const;
	bool AddRows(idx_t first);
	void AddRow(const RowCount &row);
	string LineText(idx_t begin, idx_t end) const;
	bool LineTooLong(idx_t begin, idx_t end);

private:
	CsvColumnCounts result;
	RowLexer lexer;
	RowCursor cursor;
	vector<RowCount> rows;
	unique_ptr<CsvSniffSource> source;
	unique_ptr<RowRanges> ranges;
	unique_ptr<RowWindow> window;
	idx_t next_boundary = 1;
	bool done = false;
	bool finished = false;
};

RowDialect CountingDialect(const RowDialect &dialect, const bitset<256> &present, const bitset<256> &requoted);
void MarkCandidateBytes(const char *data, idx_t begin, idx_t end, const bitset<256> &tracked,
                        const bitset<256> &doubling, bitset<256> &present, bitset<256> &requoted);

class CsvCandidateBytes {
public:
	static constexpr idx_t START_BYTES = 1 << 20;

	CsvCandidateBytes(CSVBufferManager &buffer_manager, const vector<unique_ptr<CsvColumnCounter>> &counters);

	bool Covers(idx_t end);
	RowDialect Counting(const RowDialect &dialect) const {
		return CountingDialect(dialect, present, requoted);
	}
	idx_t NewGroup() {
		return next_group++;
	}

private:
	shared_ptr<CSVBufferHandle> first;
	bitset<256> tracked;
	bitset<256> present;
	bitset<256> doubling;
	bitset<256> requoted;
	idx_t covered = 0;
	idx_t next_group = 0;
};

} // namespace duckdb
