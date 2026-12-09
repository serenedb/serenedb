//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/scan_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/reference_map.hpp"
#include "iresearch/common/unordered_set.hpp"
#include "iresearch/storage/buffer/buffer_handle.hpp"
#include "iresearch/storage/storage_lock.hpp"
#include "iresearch/storage/table/row_group_reorderer.hpp"
#include "iresearch/common/random_engine.hpp"
#include "iresearch/storage/table/segment_lock.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/parallel/lookup_tasks.hpp"
#include "iresearch/parser/parsed_data/sample_options.hpp"
#include "iresearch/common/enums/scan_options.hpp"
#include "iresearch/storage/storage_index.hpp"
#include "iresearch/planner/table_filter_state.hpp"

namespace duckdb {
class AdaptiveFilter;
class AsyncTask;
class ColumnSegment;
class LocalTableStorage;
class CollectionScanState;
class Index;
class RowGroup;
class RowGroupCollection;
class UpdateSegment;
class TableScanState;
class ColumnSegment;
class ColumnSegmentTree;
class ValiditySegment;
class TableFilterSet;
class ColumnData;
class DuckTransaction;
class RowGroupSegmentTree;
class TableFilter;
struct AdaptiveFilterState;
struct TableScanOptions;
struct ScanSamplingInfo;
struct TableFilterState;
template <class T>
struct SegmentNode;

struct SegmentScanState {
	virtual ~SegmentScanState() {
	}

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

struct IndexScanState {
	virtual ~IndexScanState() {
	}

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

typedef unordered_map<block_id_t, BufferHandle> buffer_handle_set_t;

struct PushedDownExpressionState {
public:
	explicit PushedDownExpressionState(ClientContext &context) : executor(context) {
	}

public:
	//! The executor to execute the expression
	ExpressionExecutor executor;
	//! The pushed down expression to execute
	unique_ptr<Expression> expression;
	//! The target chunk to store the result of the execution
	DataChunk target;
	DataChunk input;
};

struct ColumnScanState {
	explicit ColumnScanState(optional_ptr<CollectionScanState> parent_p) : parent(parent_p) {
	}

	optional_ptr<CollectionScanState> parent;
	//! The query context for this scan
	QueryContext context;
	//! The column segment that is currently being scanned
	optional_ptr<SegmentNode<ColumnSegment>> current;
	//! Column segment tree
	ColumnSegmentTree *segment_tree = nullptr;
	//! The current row offset in the column
	idx_t offset_in_column = 0;
	//! The internal row index (i.e. the position of the SegmentScanState)
	idx_t internal_index = 0;
	//! Storage index of the current column that's being scanned
	StorageIndex storage_index;
	//! Segment scan state
	unique_ptr<SegmentScanState> scan_state;
	//! Child states of the vector
	unsafe_vector<ColumnScanState> child_states;
	//! Whether or not InitializeState has been called for this segment
	bool initialized = false;
	//! If this segment has already been checked for skipping purposes
	bool segment_checked = false;
	//! We initialize one SegmentScanState per segment, however, if scanning a DataChunk requires us to scan over more
	//! than one Segment, we need to keep the scan states of the previous segments around
	vector<unique_ptr<SegmentScanState>> previous_states;
	//! The last read offset in the child state (used for LIST columns only)
	idx_t last_offset = 0;
	//! Whether or not we should scan a specific child column
	vector<bool> scan_child_column;
	//! Contains TableScan level config for scanning
	optional_ptr<TableScanOptions> scan_options;
	//! (optionally) the expression state for any pushed down expression(s)
	unique_ptr<PushedDownExpressionState> expression_state;
	//! Whether or not updates should be allowed
	UpdateScanType update_scan_type = UpdateScanType::STANDARD;

public:
	void PushDownCast(const LogicalType &original_type, const LogicalType &cast_type);

public:
	void Initialize(const QueryContext &context_p, const LogicalType &type, const StorageIndex &column_id,
	                optional_ptr<TableScanOptions> options);
	void Initialize(const QueryContext &context_p, const LogicalType &type, optional_ptr<TableScanOptions> options);
	//! Move the scan state forward by "count" rows (including all child states)
	void Next(idx_t count);
	//! Move ONLY this state forward by "count" rows (i.e. not the child states)
	void NextInternal(idx_t count);
	//! Returns the current row position in the segment
	idx_t GetPositionInSegment() const;
};

enum class FetchType {
	//! Verify if each row is valid for the transaction prior to fetching
	TRANSACTIONAL_FETCH,
	// Force fetch the row, regardless of it if is valid for the transaction or not
	FORCE_FETCH
};

struct ColumnFetchState {
	FetchType fetch_type = FetchType::TRANSACTIONAL_FETCH;
	//! The query context for this fetch
	QueryContext context;
	//! The set of pinned block handles for this set of fetches
	buffer_handle_set_t handles;
	//! Any child states of the fetch
	vector<unique_ptr<ColumnFetchState>> child_states;
	//! The current row group we are fetching from
	optional_ptr<SegmentNode<RowGroup>> row_group;
	//! Per segment fetched from, what its compression decoded that later fetches from it reuse, or a scan of it
	reference_map_t<ColumnSegment, unique_ptr<SegmentScanState>> segment_states;

	BufferHandle &GetOrInsertHandle(ColumnSegment &segment);

	template <class T, class CREATE>
	T &GetOrCreateSegmentState(ColumnSegment &segment, CREATE &&create) {
		auto &state = segment_states[segment];
		if (!state) {
			state = create();
		}
		return state->template Cast<T>();
	}
};

struct ScanFilter {
	ScanFilter(ClientContext &context, ProjectionIndex index, const vector<StorageIndex> &column_ids,
	           TableFilter &filter);

	ProjectionIndex scan_column_index;
	StorageIndex table_column_index;
	TableFilter &filter;
	bool always_true;
	unique_ptr<TableFilterState> filter_state;

	bool IsAlwaysTrue() const {
		return always_true;
	}
};

class ScanFilterInfo {
public:
	~ScanFilterInfo();

	void Initialize(ClientContext &context, TableFilterSet &filters, const vector<StorageIndex> &column_ids);

	const vector<ScanFilter> &GetFilterList() const {
		return filter_list;
	}
	optional_ptr<const TableFilterSet> GetTableFilters() const {
		return table_filters.get();
	}
	optional_ptr<const vector<StorageIndex>> GetColumnIds() const {
		return column_ids;
	}

	optional_ptr<AdaptiveFilter> GetAdaptiveFilter();
	AdaptiveFilterState BeginFilter() const;
	void EndFilter(AdaptiveFilterState state);

	//! Whether or not there is any filter we need to execute
	bool HasFilters() const;

	//! Whether or not there is a filter we need to execute for this column currently
	bool ColumnHasFilters(idx_t col_idx);

	//! Resets any SetFilterAlwaysTrue flags
	void CheckAllFilters();
	//! Labels the filters for this specific column as always true
	//! We do not need to execute them anymore until CheckAllFilters is called
	void SetFilterAlwaysTrue(idx_t filter_idx);

private:
	//! The table filters (if any)
	optional_ptr<TableFilterSet> table_filters;
	//! Maps scan projection indexes to storage column indexes
	optional_ptr<const vector<StorageIndex>> column_ids;
	//! Adaptive filter info (if any)
	unique_ptr<AdaptiveFilter> adaptive_filter;
	//! The set of filters
	vector<ScanFilter> filter_list;
	//! Whether or not the column has a filter active right now
	unsafe_vector<bool> column_has_filter;
	//! Whether or not the column has a filter active at all
	unsafe_vector<bool> base_column_has_filter;
	//! The amount of filters that are always true currently
	idx_t always_true_filters = 0;
};

enum class VectorPrepareState : uint8_t {
	//! No vector is currently prepared for processing
	NONE,
	//! A vector is prepared for processing
	PREPARED,
	//! A vector is prepared and its I/O has been registered
	IO_REGISTERED
};

//! Eligibility state of one vector, computed by RowGroup::PrepareScan and consumed by ProcessPreparedScan
struct PreparedScanVector {
	PreparedScanVector();

	//! The prepare state of the current vector
	VectorPrepareState prepare_state = VectorPrepareState::NONE;
	//! The number of rows in the prepared vector
	idx_t max_count = 0;
	//! The number of rows visible to the transaction (held in CollectionScanState::valid_sel)
	idx_t visible_count = 0;
	//! Whether the prepared vector has a system sample selection
	bool has_sample_selection = false;
	//! The number of sampled rows (held in sample_sel)
	idx_t sample_count = 0;
	//! The system sample selection
	SelectionVector sample_sel;

	void Reset();
};

class CollectionScanState {
public:
	explicit CollectionScanState(TableScanState &parent_p);
	//! The query context for this scan
	QueryContext context;
	//! The vector index within the row_group
	idx_t vector_index;
	//! The maximum row within the row group
	idx_t max_row_group_row;
	//! Child column scans
	unsafe_vector<ColumnScanState> column_scans;
	//! Row group segment tree we are scanning
	shared_ptr<RowGroupSegmentTree> row_groups;
	//! The total maximum row index
	idx_t max_row;
	//! The current batch index
	idx_t batch_index;
	//! The row_number base for the current batch (number of committed rows before this batch)
	//! Only set when the row_number virtual column is being scanned
	optional_idx row_number_base;
	//! The valid selection
	SelectionVector valid_sel;
	//! The currently prepared vector (see RowGroup::PrepareScan)
	PreparedScanVector prepared_vector;
	//! Whether scan I/O for the current row group assignment has been registered
	bool assignment_io_registered = false;
	//! Whether the column scans of the current assignment still have to be initialized
	bool column_scans_pending = false;

	RandomEngine random;

	//! The amount of tuples considered by a scan, before applying filters
	idx_t rows_scanned = 0;

	//! Optional ascending-sorted requested row ids [pk_lookups_it, pk_lookups_end). When set the scan
	//! is a rowid lookup: it skips whole row groups / vectors holding none of these ids (advancing
	//! pk_lookups_it), keeps only rows whose id is requested, and still applies the pushed table filters.
	//! A requested id whose row is absent (deleted) or filtered out yields no result row; surviving rows
	//! are exposed positionally via valid_sel / lookup_base (see below). Null begin = disabled.
	const row_t *pk_lookups_it = nullptr;
	const row_t *pk_lookups_end = nullptr;
	//! Rowid-lookup output (non-compacted). When pk_lookups is set the scan reads each requested vector in
	//! place -- no compaction -- and leaves the surviving (present + filter-passing) row slots in
	//! valid_sel[0, lookup_count); lookup_base is the absolute row id of slot 0. The caller maps each
	//! survivor slot to a row id (lookup_base + slot) -> pk and scatters, so no rowid column or per-row
	//! mapping array is needed.
	idx_t lookup_count = 0;
	idx_t lookup_base = 0;

	//! Optional state for custom row group ordering
	unique_ptr<RowGroupReorderer> reorderer;

public:
	void Initialize(const QueryContext &context_p, const vector<LogicalType> &types);
	void ResetForReuse();
	const vector<StorageIndex> &GetColumnIds();
	ScanFilterInfo &GetFilterInfo();
	ScanSamplingInfo &GetSamplingInfo();
	TableScanOptions &GetOptions();
	optional_ptr<SegmentNode<RowGroup>> GetRowGroup() const;
	void SetRowGroup(optional_ptr<SegmentNode<RowGroup>> row_group);
	bool IsPinned(const RowGroup &row_group) const;
	optional_ptr<SegmentNode<RowGroup>> GetNextRowGroup(SegmentNode<RowGroup> &row_group) const;
	optional_ptr<SegmentNode<RowGroup>> GetNextRowGroup(SegmentLock &l, SegmentNode<RowGroup> &row_group) const;
	optional_ptr<SegmentNode<RowGroup>> GetRootSegment() const;
	//! Rowid lookup: position at the next row group holding a requested id, skipping filter-pruned ones.
	//! Returns false (and clears row_group) when no requested id remains in [.., max_row).
	bool InitializeLookupRowGroup();
	bool Scan(DuckTransaction &transaction, DataChunk &result);
	bool Scan(ScanOptions options, DataChunk &result, optional_ptr<SegmentLock> l = nullptr);
	bool Scan(DataChunk &result, TableScanType type, optional_ptr<SegmentLock> l = nullptr);
	//! Prepares the next eligible vector, collecting its I/O tasks, or the remaining assignment's when registering it
	bool PrepareScanIO(DuckTransaction &transaction, vector<unique_ptr<AsyncTask>> &tasks,
	                   bool register_assignment = false);
	//! Rows of the assignment left to scan from the current vector onwards
	idx_t RemainingAssignmentRows() const;
	//! Initializes the column scans a claim deferred
	void InitializeColumnScans();
	//! Processes the vector prepared by PrepareScanIO
	void ProcessPreparedScan(DuckTransaction &transaction, DataChunk &result);

private:
	//! Registers the remaining assignment's scan I/O, returning the async tasks that execute it
	vector<unique_ptr<AsyncTask>> RegisterAssignmentIO();

private:
	//! The segment node is the traversal cursor, while the shared pointer pins its replaceable payload
	optional_ptr<SegmentNode<RowGroup>> row_group;
	shared_ptr<RowGroup> pinned_row_group;
	TableScanState &parent;
};

struct ScanSamplingInfo {
	//! Whether or not to do a system sample during scanning
	bool do_system_sample = false;
	//! The sampling rate to use (for percentage-based sampling)
	double sample_rate;
	//! The seeded phase used for row-count based systematic sampling
	double sample_phase = 0;
	//! Whether the sampling is row-count based or percentage-based
	bool is_percentage = false;
	//! Target number of rows to sample (for row-count based sampling)
	idx_t target_sample_rows = 0;
	idx_t first_row = 0;

	//! The sampling of a TABLESAMPLE pushed into a scan that reads about estimated_row_count rows
	static ScanSamplingInfo FromOptions(const SampleOptions &options, idx_t estimated_row_count);
	void SetRowCount(idx_t row_count);
	//! Whether a percentage-based sample keeps the next vector
	bool KeepsVector(RandomEngine &random) const {
		return random.NextRandom() <= sample_rate;
	}
	//! Whether a row-count based sample keeps the row at row_idx; a rate of 1 keeps every row, which callers skip
	bool KeepsRow(idx_t row_idx) const;
	bool KeepsAnyRow(idx_t start_row, idx_t count) const;
	//! Select the rows a row-count based sample keeps of the count rows from start_row on - returns how many
	idx_t SelectRows(idx_t start_row, idx_t count, SelectionVector &sel) const;
};

struct TableScanOptions {
	//! Fetch rows one-at-a-time instead of using the regular scans.
	bool force_fetch_row = false;
};

class TableScanState {
public:
	TableScanState();
	~TableScanState();

	//! The underlying table scan state
	CollectionScanState table_state;
	//! Transaction-local scan state
	CollectionScanState local_state;
	//! Options for scanning
	TableScanOptions options;
	//! Filter info
	ScanFilterInfo filters;
	//! Sampling info
	ScanSamplingInfo sampling_info;

public:
	void Initialize(vector<StorageIndex> column_ids, optional_ptr<ClientContext> context = nullptr,
	                optional_ptr<TableFilterSet> table_filters = nullptr,
	                optional_ptr<SampleOptions> table_sampling = nullptr, idx_t estimated_table_row_count = 0);
	void ResetForReuse();

	const vector<StorageIndex> &GetColumnIds();

	ScanFilterInfo &GetFilterInfo();

	ScanSamplingInfo &GetSamplingInfo();
	//! Initializes the column scans a claim deferred, for whichever collection holds the assignment
	void InitializeColumnScans();
	//! Rows scanned from persistent and transaction-local storage
	idx_t RowsScanned() const;

private:
	//! The column identifiers of the scan
	vector<StorageIndex> column_ids;
};

struct ParallelCollectionScanState {
	ParallelCollectionScanState();
	void AssignRowGroup(optional_ptr<SegmentNode<RowGroup>> row_group);
	optional_ptr<SegmentNode<RowGroup>> GetRootSegment(RowGroupSegmentTree &row_groups) const;
	optional_ptr<SegmentNode<RowGroup>> GetNextRowGroup(RowGroupSegmentTree &row_groups,
	                                                    SegmentNode<RowGroup> &row_group) const;

	//! The row group collection we are scanning
	RowGroupCollection *collection;
	shared_ptr<RowGroupSegmentTree> row_groups;
	optional_ptr<SegmentNode<RowGroup>> current_row_group;
	idx_t vector_index;
	idx_t max_row;
	idx_t batch_index;
	atomic<idx_t> processed_rows;
	//! Rows of assignments that were skipped entirely (e.g. by zonemaps) without being handed out
	atomic<idx_t> skipped_rows;
	optional_idx row_number_base;
	mutex lock;

	//! Optional state for custom row group ordering
	unique_ptr<RowGroupReorderer> reorderer;
	//! Subset of partition indices to scan, if null, scan all
	optional_ptr<const unordered_set<idx_t>> partitions_to_scan;

	//! Whether this row group should be scanned
	bool ShouldScanPartition(SegmentNode<RowGroup> &row_group) const {
		return !partitions_to_scan || partitions_to_scan->count(row_group.GetIndex()) > 0;
	}
};

struct ParallelTableScanState {
	//! Parallel scan state for the table
	ParallelCollectionScanState scan_state;
	//! Parallel scan state for the transaction-local state
	ParallelCollectionScanState local_state;
};

//! Caller-owned state of DataTable::LookupRows, kept across calls
struct TableLookupState : LookupTaskOutput {
	unique_ptr<TableScanState> scan;
	DataChunk scratch;
	vector<unique_ptr<TableLookupState>> workers;
};

struct PrefetchState {
	~PrefetchState();

	void AddBlock(shared_ptr<BlockHandle> block);

	vector<shared_ptr<BlockHandle>> blocks;
};

class CreateIndexScanState : public TableScanState {
public:
	shared_ptr<RowGroupSegmentTree> row_groups;
	vector<unique_ptr<StorageLockKey>> locks;
	unique_lock<mutex> append_lock;
	SegmentLock segment_lock;
};

} // namespace duckdb
