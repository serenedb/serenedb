//===----------------------------------------------------------------------===//
//                         DuckDB - arrow
//
// file_scanner/arrow_file_scan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/arrow/ipc/stream_factory.hpp"
#include "iresearch/arrow/ipc/stream_reader/ipc_file_stream_reader.hpp"

#include "iresearch/common/multi_file/table_function_multi_file.hpp"
#include "iresearch/common/mutex.hpp"
#include "iresearch/function/table/arrow.hpp"
#include "iresearch/parallel/async_result.hpp"

namespace duckdb {
namespace ext_arrow {

struct ArrowFileLocalState;

class ArrowFile {
public:
	ArrowFile(ClientContext &context, const OpenFileInfo &file);

	shared_ptr<FileIPCStreamFactory> factory;
	ArrowSchemaWrapper schema_root;
	ArrowTableSchema arrow_table;
	Utf8Validation utf8_validation = Utf8Validation::STRICT_UTF8;

	void InitializeScan(const TableFunctionInitInput &input);
	bool Claim(ArrowFileLocalState &lstate);
	void PrepareScan(ClientContext &context, ArrowFileLocalState &lstate);
	AsyncResult ScheduleIO(ArrowFileLocalState &lstate);
	void Scan(ClientContext &context, ArrowFileLocalState &lstate, optional_ptr<AdaptiveFilter> filter_order,
	          DataChunk &chunk);
	void Lookup(ClientContext &context, ArrowFileLocalState &lstate, optional_ptr<AdaptiveFilter> filter_order,
	            std::span<const int64_t> rows, std::span<idx_t> survivors, DataChunk &chunk);
	double Progress() const;

	const vector<string> &GetNames() const {
		return names;
	}
	const vector<LogicalType> &GetTypes() const {
		return types;
	}
	const string &GetFileName() const {
		return path;
	}
	idx_t EstimatedRowCount() const;
	idx_t ClaimCount() const;
	bool HasFooter() const;

private:
	struct SharedBatch {
		mutex lock;
		shared_ptr<ArrowArrayWrapper> batch;
		idx_t taken = 0;
	};

	struct BlockRange {
		idx_t begin;
		idx_t end;
		idx_t part = 0;
		idx_t parts = 1;
		shared_ptr<SharedBatch> shared;
	};

	void PlanClaims(IPCFileStreamReader &reader, idx_t min_claim_bytes, idx_t threads);
	void ReadBatchPart(ArrowFileLocalState &lstate, ArrowArray &out);
	bool StreamClaims() const {
		return stream_claims && !file_row_number.IsValid();
	}
	void InitializeScanData(ArrowFileLocalState &lstate, shared_ptr<ArrowScanFactory> producer);
	static void ProjectColumns(const ArrowFileLocalState &lstate, IPCFileStreamReader &reader);
	void OpenBlockReader(ArrowFileLocalState &lstate, bool read_columns);
	void LoadIndex(IPCFileStreamReader &reader);
	void StartScan(ClientContext &context, ArrowFileLocalState &lstate);
	static void FinishClaim(ArrowFileLocalState &lstate);
	const vector<idx_t> &BatchStarts();
	void PrepareLookup(ClientContext &context, ArrowFileLocalState &lstate, const DataChunk &chunk);
	idx_t LookupBatch(ArrowFileLocalState &lstate, shared_ptr<ArrowArrayWrapper> batch, idx_t batch_start,
	                  std::span<const int64_t> rows, idx_t begin, idx_t end, std::span<idx_t> survivors,
	                  DataChunk &chunk, idx_t found);
	class BlockScanFactory;

	string path;
	vector<string> names;
	vector<LogicalType> types;
	vector<ColumnIndex> column_indexes;
	optional_ptr<TableFilterSet> filters;
	optional_ptr<const unordered_map<ProjectionIndex, BaseFileReaderExpression>> expression_map;
	optional_idx file_row_number;
	shared_ptr<ArrowIpcDictionaries> dictionaries;
	mutex dictionary_lock;
	vector<ArrowIpcBlock> blocks;
	vector<ArrowIpcBlock> dictionary_blocks;
	vector<idx_t> block_lengths;
	AllocatedData footer_window;
	bool indexed_stream = false;
	bool stream_claims = false;
	bool stream_done = false;
	atomic<bool> taken {false};
	idx_t stream_threads = 1;
	vector<BlockRange> claims;
	bool count_without_bodies = false;
	vector<idx_t> batch_starts;
	mutex batch_starts_lock;
	idx_t file_size = 0;
	shared_ptr<atomic<idx_t>> progress_offset = make_shared_ptr<atomic<idx_t>>(0);
	atomic<idx_t> next_claim {0};
	mutex claim_lock;
};

struct ArrowFileLocalState : public LocalTableFunctionState {
	unique_ptr<IPCFileStreamReader> block_reader;
	bool block_reader_open = false;
	idx_t claim_index = 0;
	bool prepared = false;
	IPCFileStreamReader::StreamMessages stream_messages;
	optional_ptr<IPCFileStreamReader> count_reader;
	unique_ptr<IPCFileStreamReader> count_owned_reader;
	idx_t count_rows_left = 0;
	bool scan_started = false;
	unique_ptr<ArrowScanFunctionData> local_arrow_function_data;
	unique_ptr<TableFunctionInitInput> init_input;
	TableFunctionFileInitInput file_input;
	unique_ptr<GlobalTableFunctionState> local_arrow_global_state;
	unique_ptr<LocalTableFunctionState> local_arrow_local_state;
	unique_ptr<TableFunctionInput> table_function_input;
	vector<ArrowIpcBlock> lookup_blocks;
	vector<idx_t> lookup_ends;
	SelectionVector lookup_rows;
	DataChunk lookup_chunk;
	unique_ptr<IPCFileStreamReader> lookup_reader;
	shared_ptr<ArrowArrayWrapper> lookup_batch;
	idx_t lookup_batch_start = 0;
	idx_t lookup_batch_end = 0;
};

TableFunction ReadArrowSingleFileFunction();
TableFunctionMultiFileSettings ReadArrowMultiFileSettings();

} // namespace ext_arrow
} // namespace duckdb
