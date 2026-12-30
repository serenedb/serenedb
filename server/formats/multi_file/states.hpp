////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>
#include <absl/synchronization/mutex.h>

#include <span>

#include "iresearch/io/files/file_list.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/catalog/table_column.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/scan/row_group_order_options.hpp"
#include "server/formats/multi_file/base_file_reader.hpp"
#include "server/formats/multi_file/data.hpp"
#include "server/formats/multi_file/options.hpp"
#include "server/formats/multi_file/scan_read_ahead.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {

struct MultiFileReader;
class TableFunctionMultiFileWrapper;

//! The bind data for the multi-file reader, obtained through
//! MultiFileReader::BindReader
struct MultiFileReaderBindData {
  //! The (global) column id of the filename column (if any)
  optional_idx filename_idx;
  //! The (global) column id of the file_row_number column (if any) - it is read
  //! from the row number virtual column
  optional_idx file_row_number_idx;
  //! The set of hive partitioning indexes (if any)
  std::vector<HivePartitioningIndex> hive_partitioning_indexes;
  //! (optional) The schema set by the multi file reader
  std::vector<MultiFileColumnDefinition> schema;
  //! The method used to map local -> global columns
  MultiFileColumnMappingMode mapping = MultiFileColumnMappingMode::BY_NAME;

  const HivePartitioningIndex* FindHivePartition(idx_t column) const {
    return irs::FindBy(hive_partitioning_indexes, &HivePartitioningIndex::index,
                       column);
  }

  //! Whether the values of a column come from the path of the file
  bool IsPathColumn(idx_t column) const {
    return FindHivePartition(column) || filename_idx == column;
  }
};

//! Global state for MultiFileReads
struct MultiFileReaderGlobalState {
  MultiFileReaderGlobalState(std::vector<LogicalType> extra_columns_p,
                             optional_ptr<const MultiFileList> file_list_p,
                             bool supports_local_extra_columns_p = false)
    : extra_columns(std::move(extra_columns_p)),
      file_list(file_list_p),
      supports_local_extra_columns(supports_local_extra_columns_p) {}
  virtual ~MultiFileReaderGlobalState() = default;

  //! extra columns that will be produced during scanning
  const std::vector<LogicalType> extra_columns;
  // the file list driving the current scan
  const optional_ptr<const MultiFileList> file_list;
  //! Whether individual readers can add extra columns during InitializeReader
  const bool supports_local_extra_columns;

  //! Indicates that the MultiFileReader has added columns to be scanned that
  //! are not in the projection
  bool RequiresExtraColumns() const {
    return !extra_columns.empty() || supports_local_extra_columns;
  }
};

struct MultiFileBindData : public TableFunctionData {
  ~MultiFileBindData() override;

  std::unique_ptr<TableFunctionData> bind_data;
  std::shared_ptr<MultiFileList> file_list;
  std::unique_ptr<MultiFileReader> multi_file_reader;
  std::unique_ptr<TableFunctionMultiFileWrapper> interface;
  std::vector<MultiFileColumnDefinition> columns;
  MultiFileReaderBindData reader_bind;
  MultiFileOptions file_options;
  std::vector<LogicalType> types;
  std::vector<Identifier> names;
  virtual_column_map_t virtual_columns;
  //! Table column names - set when using COPY tbl FROM file.parquet
  std::vector<std::string> table_columns;
  std::shared_ptr<BaseFileReader> initial_reader;
  std::weak_ptr<BaseFileReader> statistics_reader;
  // The union readers are created (when the union_by_name option is on) during
  // binding
  irs::TrackedVector<std::shared_ptr<BaseUnionData>> union_readers;
  irs::TrackedVector<std::weak_ptr<BaseUnionData>> statistics_union_readers;
  //! (Optional) The order the partitions (row groups) of the files are read in
  //! - see set_scan_order
  std::shared_ptr<const RowGroupOrderOptions> scan_order;
  //! (Optional) The only partitions that are read, as indexes into what
  //! get_partition_stats lists - see set_partitions_to_scan
  std::shared_ptr<const irs::TrackedVector<idx_t>> partitions_to_scan;

  //! Whether the scan reads a planned set of partitions, or the partitions in a
  //! planned order - see PlanPartitions
  bool PlansPartitions() const { return scan_order || partitions_to_scan; }

  void Initialize(std::shared_ptr<BaseFileReader> reader) {
    initial_reader = std::move(reader);
  }
  void Initialize(ClientContext&, BaseUnionData& union_data) {
    Initialize(std::move(union_data.reader));
  }
  bool SupportStatementCache() const override { return false; }

  std::unique_ptr<FunctionData> Copy() const override;
};

//! Per-file data for the multi file reader
struct MultiFileReaderData {
  // Create data for an unopened file
  explicit MultiFileReaderData(OpenFileInfo file_to_be_opened_p)
    : reader(nullptr),
      file_state(MultiFileFileState::UNOPENED),
      file_to_be_opened(std::move(file_to_be_opened_p)) {}
  // Create data for an existing reader
  explicit MultiFileReaderData(std::shared_ptr<BaseFileReader> reader_p)
    : reader(std::move(reader_p)), file_state(MultiFileFileState::OPEN) {}
  // Create data for an existing reader
  explicit MultiFileReaderData(std::shared_ptr<BaseUnionData> union_data_p) {
    if (union_data_p->reader) {
      reader = std::move(union_data_p->reader);
      file_state = MultiFileFileState::OPEN;
    } else {
      union_data = std::move(union_data_p);
      file_state = MultiFileFileState::UNOPENED;
    }
  }

  //! Currently opened reader for the file
  std::shared_ptr<BaseFileReader> reader;
  //! The file reader after we have started all scans to the file
  std::weak_ptr<BaseFileReader> closed_reader;
  //! Flag to indicate the file is being opened
  MultiFileFileState file_state;
  //! Mutexes to wait for the file when it is being opened
  absl::Mutex file_mutex;
  //! Options for opening the file
  std::shared_ptr<BaseUnionData> union_data;
  //! The constants that should be applied at the various positions
  MultiFileConstantMap constant_map;
  //! The set of expressions that should be evaluated to obtain the final result
  std::vector<std::unique_ptr<Expression>> expressions;
  std::unique_ptr<Expression> remaining_filter;
  //! Extra columns required by FinalizeChunk for this file, appended after any
  //! global extra columns Is only allowed to be populated when
  //! MultiFileReaderGlobalState::supports_local_extra_columns is set
  std::vector<LogicalType> extra_columns;
  irs::TrackedVector<idx_t> planned_partitions;
  std::optional<ScanSamplingInfo> planned_sampling;

  std::vector<LogicalType> GetExtraColumns(
    const MultiFileReaderGlobalState& global_state) const {
    auto result = global_state.extra_columns;
    result.append_range(extra_columns);
    return result;
  }

  //! (only set when file_state is UNOPENED) the file to be opened
  OpenFileInfo file_to_be_opened;
};

struct MultiFileGlobalState : public GlobalTableFunctionState {
  explicit MultiFileGlobalState(MultiFileList& file_list_p)
    : file_list(file_list_p) {}
  explicit MultiFileGlobalState(
    std::unique_ptr<MultiFileList> owned_file_list_p)
    : file_list(*owned_file_list_p),
      owned_file_list(std::move(owned_file_list_p)) {}
  ~MultiFileGlobalState() override;

  static bool ClaimsInOrder(ClientContext& context);

  //! The file list to scan
  MultiFileList& file_list;
  //! The scan over the file_list
  MultiFileListScanData file_list_scan;
  //! Owned multi file list - if filters have been dynamically pushed into the
  //! reader
  std::unique_ptr<MultiFileList> owned_file_list;
  //! Reader state
  std::unique_ptr<MultiFileReaderGlobalState> multi_file_reader_state;
  //! Lock
  mutable absl::Mutex lock;
  //! Signal to other threads that a file failed to open, letting every thread
  //! abort. Atomic because a cancelled file open settles it while the
  //! scheduling thread may hold the lock.
  std::atomic<bool> error_opening_file{false};
  bool one_row_files = false;
  bool shares_mapping = false;
  //! Whether the scan reads planned partitions
  //! (MultiFileBindData::PlansPartitions) - every file is then opened upfront,
  //! and claims follow planned_files
  bool planned = false;
  bool claims_in_order = true;
  std::atomic<idx_t> claim_budget{DConstants::INVALID_INDEX};
  std::atomic<idx_t> files_wanted{DConstants::INVALID_INDEX};
  std::atomic<idx_t> files_taken{0};
  mutable std::atomic<bool> shows_progress{false};
  idx_t files_done = 0;
  idx_t run_files = 1;
  std::unique_ptr<HeldMemory> held_memory;
  //! Signalled when an async file open settles, waking the threads waiting for
  //! the front file
  absl::CondVar async_open_settled;

  //! Index of file currently up for scanning
  std::atomic<idx_t> file_index;
  //! Number of files that were actually opened by the scan
  std::atomic<idx_t> files_opened = 0;
  //! Index of the lowest file we know we have completely read
  mutable idx_t completed_file_index = 0;
  //! The current set of readers
  irs::TrackedVector<std::unique_ptr<MultiFileReaderData>> readers;
  //! The file every claim of a planned scan reads from, in claim order - the
  //! reader of that file hands out its partitions in the planned order itself
  irs::TrackedVector<idx_t> planned_files;
  //! The next entry of planned_files to claim
  idx_t planned_claim = 0;
  //! The claims each file has left - a file is finished once it has none
  irs::TrackedVector<idx_t> planned_claims_left;

  idx_t batch_index = 0;
  idx_t first_unopened = 0;

  idx_t max_threads = 1;
  std::vector<idx_t> projection_ids;
  std::vector<LogicalType> scanned_types;
  std::vector<ColumnIndex> column_indexes;
  optional_ptr<TableFilterSet> filters;
  //! The TABLESAMPLE pushed into the scan - each reader applies it to its file
  optional_ptr<SampleOptions> sample_options;

  std::unique_ptr<GlobalTableFunctionState> global_state;

  std::unique_ptr<ScanReadAhead> read_ahead;
  ScanStatePool<LocalTableFunctionState> state_pool;

  optional_ptr<const PhysicalOperator> op;

  idx_t MaxThreads() const override { return max_threads; }
};

//! Lifecycle of the job a scanning thread currently holds
enum class MultiFileJobState : uint8_t {
  NONE,      //! no job claimed
  SCHEDULE,  //! I/O still needs scheduling
  WAIT_IO,   //! parked until the job's scheduled I/O completes
  DECODE,    //! job ready to decode
};

//! Outcome of decoding the current scan job
enum class MultiFileDecodeResult : uint8_t {
  CONTINUE,          //! keep looping
  RETURN_TO_CALLER,  //! return from the scan (a chunk was emitted, or the
                     //! operator parked on async I/O)
  JOB_FINISHED,      //! job is done
};

//! Outcome of claiming the next scan job from the current file
enum class MultiFileClaimResult : uint8_t {
  CLAIMED,  //! the current file's next unit of work (e.g. a parquet row group)
  EXHAUSTED,  //! the scan is exhausted
};

enum class FileClaim : uint8_t {
  CLAIMED,
  DONE,
  RETRY,
};

//! A single, independently schedulable unit of scan work (e.g. one Parquet row
//! group of one file)
struct MultiFileScanJobState {
  //! The reader producing this job
  std::shared_ptr<BaseFileReader> reader;
  //! Per-file data for the reader
  optional_ptr<MultiFileReaderData> reader_data;
  //! Index of the file this job belongs to
  idx_t file_index = DConstants::INVALID_INDEX;
  std::unique_ptr<MultiFileReaderData> own_data;
  irs::TrackedVector<OpenFileInfo> run;
  idx_t run_begin = 0;
  idx_t run_position = 0;
  irs::TrackedVector<std::shared_ptr<BaseFileReader>> retired;
  //! The scan state the job's I/O and decoding operate on, declared last so it
  //! is destroyed before the reader
  std::unique_ptr<LocalTableFunctionState> scan_state;
};

struct MultiFileDecodeState {
  explicit MultiFileDecodeState(ClientContext& context)
    : executor(context), filter_executor(context) {}

  bool scans_into_output = false;
  //! The chunk written to by the reader, handed to FinalizeChunk to transform
  //! to the global schema
  DataChunk scan_chunk;
  //! The file index that scan_chunk is initialized for.
  idx_t scan_chunk_file_index = DConstants::INVALID_INDEX;
  //! The executor to transform scan_chunk into the final result with
  //! FinalizeChunk
  ExpressionExecutor executor;
  ExpressionExecutor filter_executor;
};

struct MultiFileLocalState : public LocalTableFunctionState,
                             public MultiFileDecodeState {
 public:
  explicit MultiFileLocalState(ClientContext& context)
    : MultiFileDecodeState(context) {}

 public:
  //! The job currently being scanned by this thread
  std::unique_ptr<ScanReadAheadJobWrapper<MultiFileScanJobState>> job;
  //! Job's state
  MultiFileJobState job_state = MultiFileJobState::NONE;
  //! Set when the previous Scan() returned BLOCKED, so the next Scan()
  //! preserves the partial chunk
  bool resuming_blocked_scan = false;
  //! Number of rows scanned by this thread (for profiling)
  idx_t rows_scanned = 0;
  idx_t rows_before_job = 0;
  std::unique_ptr<LocalTableFunctionState> spare_state;
};

struct MultiFileLookupWorkspace : public MultiFileDecodeState {
  MultiFileLookupWorkspace(ClientContext& context,
                           std::span<const LogicalType> output_types)
    : MultiFileDecodeState(context) {
    file_output.Initialize(context, output_types);
  }

  DataChunk file_output;
  irs::TrackedVector<idx_t> survivors;
};

struct MultiFileLookupGroup {
  idx_t file_index;
  idx_t begin;
  idx_t end;
};

struct MultiFileLookupRow {
  idx_t file;
  int64_t row;
  idx_t position;
};

struct MultiFileLookupLocalState : public LocalTableFunctionState {
  irs::containers::FlatHashMap<idx_t, std::unique_ptr<LocalTableFunctionState>>
    scan_states;
  std::vector<std::unique_ptr<MultiFileLookupWorkspace>> workspaces;
  irs::ordering::SortBuffer<MultiFileLookupRow> sorting;
  std::span<const MultiFileLookupRow> order;
  irs::TrackedVector<int64_t> rows;
  irs::TrackedVector<MultiFileLookupGroup> groups;
};

}  // namespace duckdb
