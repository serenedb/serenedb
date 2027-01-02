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

#include <absl/synchronization/mutex.h>

#include <span>

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/formats/copy/from.hpp"
#include "server/formats/multi_file/adaptive_filter_cache.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/multi_file/scan_read_ahead.hpp"
#include "server/function/copy_function.hpp"
#include "server/parser/tableref/table_function.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// How a single-file table function takes part in a multi-file scan
//===--------------------------------------------------------------------===//
//! What the multi-file scan tells the bind of the single-file function that
//! reads one of its files - see TableFunctionBindInput::multi_file_input
class TableFunctionMultiFileLocalState;

struct TableFunctionFileBindInput {
  //! The file to read, with the options it is opened with (e.g. its size or
  //! encryption key) - the path the bind receives as its input does not carry
  //! those
  optional_ptr<const OpenFileInfo> file;
  //! (Optional) The schema this bind is expected to produce, when the schema of
  //! the scan was already determined - the bind should read the file using this
  //! schema instead of determining a schema of its own
  optional_ptr<const std::vector<Identifier>> expected_names;
  optional_ptr<const std::vector<LogicalType>> expected_types;
  //! (Optional) The bind data that determined the schema above, when it came
  //! from another bind of this same function. This lets the bind read the file
  //! exactly the way the schema was determined, rather than deriving that from
  //! the names and types alone
  optional_ptr<const FunctionData> expected_bind_data;
  //! The options of the scan. They tell the bind how its file is combined with
  //! the other files of the scan - e.g. whether their columns are unified by
  //! name, in which case a type that could not be determined should be reported
  //! as SQLNULL so the other files can determine it
  optional_ptr<const MultiFileOptions> multi_file_options;
  //! Whether the scan reads several files. Options that describe the schema
  //! then describe the scan rather than this one file, so the bind should not
  //! hold this file to them exactly
  bool multi_file_scan = false;
  //! Whether the file is only bound to determine the schema of the scan - it is
  //! not read with the resulting bind data, so the bind should not keep
  //! resources around for scanning it
  bool schema_only = false;
  //! (Optional) The bind data an earlier bind of this same file produced, when
  //! it was bound before to determine the schema of the scan. The bind can take
  //! whatever it read from the file from there again
  optional_ptr<const FunctionData> file_bind_data;
  std::shared_ptr<const CopyFromRules> copy_rules;

  bool HasExpectedSchema() const { return expected_names && expected_types; }
  //! The multi-file input of a bind - an empty one when the function is not
  //! bound as part of a multi-file scan
  static const TableFunctionFileBindInput& Get(
    const TableFunctionBindInput& input) {
    static const TableFunctionFileBindInput EMPTY;
    return input.multi_file_input ? *input.multi_file_input : EMPTY;
  }
  //! The file a single-file function reads - the file of the multi-file scan
  //! when it is part of one, the path it was given otherwise
  static OpenFileInfo GetFile(ClientContext& context,
                              const TableFunctionBindInput& input);
  static Utf8Validation GetUtf8Validation(const TableFunctionBindInput& input);
};

//! What the multi-file scan tells the initialization of the single-file
//! function that reads one of its files - see
//! TableFunctionInitInput::multi_file_input
struct TableFunctionFileInitInput {
  //! (Optional) The types the columns must be produced as, when they differ
  //! from the types the function bound to. Only set for functions that declare
  //! "supports_cast_map" - the function converts to these types while reading,
  //! rather than having the conversion applied to its output
  optional_ptr<const irs::containers::FlatHashMap<column_t, LogicalType>>
    cast_map;
  //! (Optional) The index each of the filters has in the scan - a function that
  //! keeps state per filter across the files of a scan (like an adaptive filter
  //! order) identifies them by these
  optional_ptr<const std::vector<MultiFileGlobalIndex>> filter_global_indices;
  //! (Optional) Expressions the function must evaluate on the columns of its
  //! file before the filters are applied - used when a filter could not be
  //! expressed in the types the file stores
  optional_ptr<const irs::containers::FlatHashMap<ProjectionIndex,
                                                  BaseFileReaderExpression>>
    expression_map;
  //! (Optional) The rows that were deleted from this file, which the function
  //! must not produce. The scan keeps ownership of the filter - it outlives the
  //! scan the function initializes. It is used (and updated) while the file is
  //! read, so it is not part of what makes this input const
  mutable optional_ptr<DeleteFilter> deletion_filter;
  //! (Optional) The virtual columns among the column indexes, as a map of the
  //! index they are projected in to the virtual column id wanted there. A
  //! virtual column gets an index of its own, past the columns the function
  //! bound
  optional_ptr<const irs::containers::FlatHashMap<column_t, column_t>>
    virtual_columns;
  //! The file this function reads, its index within the scan, and the files the
  //! scan reads in total. TableFunctionInitInput::op is the operator all those
  //! files are read for
  optional_ptr<const OpenFileInfo> file;
  optional_idx file_index;
  optional_ptr<const MultiFileList> files;
  //! (Optional) The only partitions of the file the function reads - indexes
  //! into what its get_partition_stats lists
  //! - in the order it reads them in. Only set for functions whose settings
  //! declare "scans_partitions"
  optional_ptr<const std::vector<idx_t>> partitions;
  optional_ptr<const ScanSamplingInfo> sampling;

  //! The multi-file input of an initialization - an empty one when the function
  //! is not read as part of a multi-file scan
  static const TableFunctionFileInitInput& Get(
    const TableFunctionInitInput& input) {
    static const TableFunctionFileInitInput EMPTY;
    return input.multi_file_input ? *input.multi_file_input : EMPTY;
  }

  column_t VirtualColumn(column_t column_id) const {
    if (IsVirtualColumn(column_id)) {
      return column_id;
    }
    if (virtual_columns) {
      auto entry = virtual_columns->find(column_id);
      if (entry != virtual_columns->end()) {
        return entry->second;
      }
    }
    return DConstants::INVALID_INDEX;
  }
};

//! Input for combining the schemas of several files that were bound
//! individually into one schema
struct TableFunctionCombineSchemaInput {
  TableFunctionCombineSchemaInput(
    std::span<const std::reference_wrapper<const FunctionData>> bind_data_p,
    bool union_by_name_p, bool has_every_file_p)
    : bind_data(bind_data_p),
      union_by_name(union_by_name_p),
      has_every_file(has_every_file_p) {}

  //! The bind data of each of the files whose schemas are being combined - in
  //! file order
  std::span<const std::reference_wrapper<const FunctionData>> bind_data;
  //! Whether the schemas are combined because of union_by_name - the files are
  //! then expected to have different columns, which are unified by name.
  //! Otherwise the files are expected to have the same columns, and the schemas
  //! are combined to determine the schema of the scan more accurately
  bool union_by_name;
  //! Whether the scan is known to read no other files than these
  bool has_every_file;
};

//! Claims the next batch for the given local state - returns false when there
//! is nothing left to scan. A function that implements this is scanned one
//! batch at a time, rather than being run until it returns an empty chunk. This
//! lets the scan tell the batches apart, so that batches scanned in parallel
//! can be put back in order
using table_function_claim_batch_t = bool (*)(ClientContext& context,
                                              TableFunctionInput& input);
//! Called when a local state will not scan any more batches - lets the function
//! release the resources of the batch it scanned last. The counterpart of
//! table_function_claim_batch_t
using table_function_finish_batch_t = void (*)(ClientContext& context,
                                               TableFunctionInput& input);
//! Whether the scan of this function can be driven by read-ahead - batches are
//! then claimed and have their I/O scheduled ahead of being scanned. Only
//! meaningful together with table_function_claim_batch_t Bind data can be
//! absent when the schema is supplied without opening a file, e.g. by a table
//! format.
using table_function_supports_read_ahead_t =
  bool (*)(optional_ptr<const FunctionData> bind_data);
//! Schedules the I/O needed by the batch a local state has claimed, so it can
//! be loaded before it is scanned
using table_function_schedule_io_t = AsyncResult (*)(ClientContext& context,
                                                     TableFunctionInput& input);
//! Called on the read-ahead pool once the scan of this function has been
//! initialized, before any batch is claimed. Lets the function pre-open the
//! resources its scan needs, so that claiming a batch does no I/O
using table_function_prepare_read_ahead_t = void (*)(ClientContext& context,
                                                     TableFunctionInput& input);
using table_function_held_bytes_t = idx_t (*)(ClientContext& context,
                                              TableFunctionInput& input);
using table_function_reopen_t = void (*)(ClientContext& context,
                                         TableFunctionInput& input);
using table_function_prepare_batch_t = void (*)(ClientContext& context,
                                                TableFunctionInput& input);
//! Combines the schemas of several individually bound files into one. The names
//! and types are pre-filled with the schemas of the files combined by name -
//! the function can replace or adjust them. Returns the bind data describing
//! the combined schema, which is then handed to the bind of every file that is
//! read - or nullptr when the files must be bound individually and reconciled
//! with the combined schema
using table_function_combine_schema_t = std::unique_ptr<FunctionData> (*)(
  ClientContext& context, TableFunctionCombineSchemaInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names);
//! The columns of the file a function reads, with their nested structure and
//! identifiers. The files of a scan are mapped onto one another with these, so
//! reporting only names and types is not enough
using table_function_get_file_columns_t =
  std::vector<MultiFileColumnDefinition> (*)(ClientContext& context,
                                             const FunctionData& bind_data);

//! The options of a wrapped single-file table function - the named parameters
//! that are forwarded to it as-is
class TableFunctionFileReaderOptions {
 public:
  named_argument_map_t named_parameters;
  //! The schema the files are expected to produce - set by COPY, which takes
  //! its columns from the target table
  std::vector<Identifier> expected_names;
  std::vector<LogicalType> expected_types;
  //! The bind data that determined the schema above, if it came from binding a
  //! file of this same scan
  std::shared_ptr<FunctionData> schema_bind_data;
  //! Whether the scan reads several files
  bool multi_file_scan = false;
  std::shared_ptr<const CopyFromRules> copy_rules;
};

//! What the bind of a wrapped single-file table function reports about the file
//! it binds, beyond its names and types
struct TableFunctionFileBindInfo {
  //! The columns of the file, one per bound column, e.g. to attach the field
  //! ids of the columns and their nested fields. Left empty, the columns are
  //! derived from the bound names and types
  std::vector<MultiFileColumnDefinition> columns;
  //! The key-value metadata of the file, exposed as the metadata of the reader
  //! of the file
  InsertionOrderPreservingMap<Value> metadata;
};

//! Bind data of a multi-file function that wraps a single-file table function
struct TableFunctionMultiFileData : public TableFunctionData {
  TableFunctionFileReaderOptions options;
  //! The per-file cardinality estimate, kept when the readers used to combine
  //! the schemas are released
  optional_idx cardinality;

  //! Whether the schema every file is read with is known upfront - because it
  //! was combined from several files, taken from the file the schema was
  //! determined on, or given by COPY from the target table
  bool HasExpectedSchema() const { return !options.expected_names.empty(); }

  static const FunctionData* FileBindData(const MultiFileBindData& bind_data);

  std::unique_ptr<FunctionData> Copy() const override {
    auto result = std::make_unique<TableFunctionMultiFileData>();
    result->options = options;
    result->cardinality = cardinality;
    return std::move(result);
  }
};

//! Settings of a multi-file wrapper - how the wrapped single-file function is
//! exposed as a multi-file function
struct TableFunctionMultiFileSettings {
  //! How the file paths passed to the function are globbed
  FileGlobInput glob_input = FileGlobOptions::DISALLOW_EMPTY;
  MultiFileReader::MultiFileParameters parameters =
    MultiFileReader::MultiFileParameters::ALL;
  //! Whether the schemas of the sampled files are combined into a union of
  //! their columns - files are then allowed to be missing columns of the
  //! combined schema
  bool sampled_schema_is_union = true;
  //! How the files are referred to in error messages (e.g. "Parquet", "JSON") -
  //! defaults to the function name
  std::string reader_type;
  //! How many files are sampled by default to determine the schema
  idx_t maximum_sample_files = 1;
  //! The named parameter of the wrapped function that sets how many files are
  //! sampled (if it has one)
  Identifier sample_files_parameter;

  //! How the wrapped function takes part in the scan - all optional, see the
  //! typedefs above
  table_function_claim_batch_t claim_batch = nullptr;
  table_function_prepare_batch_t prepare_batch = nullptr;
  table_function_finish_batch_t finish_batch = nullptr;
  table_function_supports_read_ahead_t supports_read_ahead = nullptr;
  table_function_schedule_io_t schedule_io = nullptr;
  table_function_prepare_read_ahead_t prepare_read_ahead = nullptr;
  table_function_combine_schema_t combine_schema = nullptr;
  table_function_get_file_columns_t get_file_columns = nullptr;
  table_function_t lookup = nullptr;
  table_function_supports_read_ahead_t supports_lookup = nullptr;
  bool row_storage = false;
  bool lookup_is_io = false;
  //! Whether one local state may be used to scan several files in turn - the
  //! scan then keeps the state it created rather than making a new one per
  //! file, so that what the function learns while reading a file (like the
  //! order its filters are best applied in) carries over to the next
  bool reuses_local_state = false;
  //! Whether the function can produce columns as a different type than it bound
  //! them - see TableFunctionFileInitInput::cast_map. The function then reports
  //! the schema of its own file, and still produces the types of the scan
  bool supports_cast_map = false;
  bool supports_expression_map = false;
  //! Whether the function reads the partitions it is given in
  //! TableFunctionFileInitInput::partitions, in that order - together with the
  //! per-partition get_partition_stats of the function, this lets the scan
  //! order its partitions (set_scan_order) and read only some of them
  //! (set_partitions_to_scan)
  bool scans_partitions = false;
  std::vector<std::string> row_id_names;
  idx_t read_ahead_job_bytes = ScanReadAhead::ROW_GROUP_JOB_BYTES;
  optional_idx whole_file_column;
  table_function_held_bytes_t held_bytes = nullptr;
  table_function_reopen_t reopen = nullptr;
};

//! The function info of a multi-file wrapper - holds the single-file function
//! that is wrapped
struct TableFunctionMultiFileInfo : public TableFunctionInfo {
  TableFunctionMultiFileInfo(TableFunction function_p,
                             TableFunctionMultiFileSettings settings_p)
    : function(std::move(function_p)),
      settings(std::move(settings_p)),
      bound(function) {}

  const TableFunction function;
  const TableFunctionMultiFileSettings settings;
  mutable BoundTableFunction bound;
  const TableFunctionRef ref;
};

class ColumnNameIndex {
 public:
  template<typename NAMES>
  optional_idx Find(const NAMES& names, const Identifier& name) {
    absl::MutexLock guard(lock);
    if (indexes.empty()) {
      indexes.reserve(names.size());
      for (idx_t i = 0; i < names.size(); i++) {
        indexes.try_emplace(names[i], i);
      }
    }
    const auto entry = indexes.find(name);
    return entry == indexes.end() ? optional_idx()
                                  : optional_idx(entry->second);
  }

 private:
  absl::Mutex lock;
  identifier_map_t<idx_t> indexes;
};

//! Union data of a wrapped single-file table function
class TableFunctionUnionData : public BaseUnionData {
 public:
  explicit TableFunctionUnionData(OpenFileInfo file)
    : BaseUnionData(std::move(file)) {}

  optional_idx cardinality;
  //! The bind data of the wrapped function for this file. It is used to combine
  //! the schemas of several files, and kept afterwards so that the bind that
  //! reads the file can reuse what this one read from it
  std::shared_ptr<FunctionData> bind_data;
  //! The statistics callback of the wrapped function, which reads the
  //! statistics of this file from its bind data
  table_statistics_t statistics = nullptr;
  ColumnNameIndex name_index;

  optional_idx TryGetCardinalityEstimate() const override {
    return cardinality;
  }
  std::unique_ptr<BaseStatistics> GetStatistics(
    ClientContext& context, const Identifier& name) override;
};

//! Reads a single file by binding and executing the wrapped table function over
//! that file
class TableFunctionFileReader : public BaseFileReader {
 public:
  TableFunctionFileReader(
    std::shared_ptr<const TableFunctionMultiFileInfo> info_p,
    OpenFileInfo file_p)
    : BaseFileReader(std::move(file_p)),
      info(std::move(info_p)),
      function(info->function),
      settings(info->settings),
      file_is_assigned(false),
      exhausted(false) {}

 public:
  std::string GetReaderType() const override { return settings.reader_type; }
  bool UseCastMap() const override;
  bool UseExpressionMap() const override {
    return settings.supports_expression_map;
  }
  std::shared_ptr<BaseUnionData> GetUnionData(idx_t file_idx) override;
  std::unique_ptr<BaseStatistics> GetStatistics(
    ClientContext& context, const Identifier& name) override;
  std::unique_ptr<BaseStatistics> GetVirtualColumnStatistics(
    ClientContext& context, column_t virtual_column_id) override;
  void AddVirtualColumn(column_t virtual_column_id) override;
  void PrepareReader(ClientContext& context,
                     GlobalTableFunctionState& gstate) override;
  void PrepareReadAhead(ClientContext& context,
                        GlobalTableFunctionState& gstate) override;
  idx_t HeldBytes(ClientContext& context);
  void FinishFile(ClientContext& context,
                  GlobalTableFunctionState& gstate) override;
  bool NeedsLocalState(const LocalTableFunctionState& lstate) const override;
  bool CanScanIntoOutput() const override { return true; }
  void PrepareLocalState(ClientContext& context,
                         LocalTableFunctionState& lstate) override;
  bool TryInitializeScan(ClientContext& context,
                         GlobalTableFunctionState& gstate,
                         LocalTableFunctionState& lstate) override;
  void PrepareScan(ClientContext& context, GlobalTableFunctionState& gstate,
                   LocalTableFunctionState& lstate) override;
  AsyncResult ScheduleIO(ClientContext& context,
                         GlobalTableFunctionState& gstate,
                         LocalTableFunctionState& lstate) override;
  AsyncResult Scan(ClientContext& context, GlobalTableFunctionState& gstate,
                   LocalTableFunctionState& lstate, DataChunk& chunk,
                   optional_ptr<const InterruptState> interrupt_state) override;
  void Lookup(ClientContext& context, GlobalTableFunctionState& gstate,
              LocalTableFunctionState& lstate, std::span<const int64_t> rows,
              std::span<idx_t> survivors, DataChunk& chunk) override;
  double GetProgressInFile(ClientContext& context) override;
  InsertionOrderPreservingMap<Value> GetMetadata() const override {
    return metadata;
  }
  bool ListPartitions(ClientContext& context,
                      std::vector<PartitionStatistics>& result) override;
  void SetPartitionsToScan(std::vector<idx_t> partitions,
                           std::optional<ScanSamplingInfo> sampling) override;

  //! Release the resources the given local state holds for the batch it scanned
  //! last
  void FinishBatch(ClientContext& context,
                   LocalTableFunctionState& local_state);
  //! Bind the wrapped table function over this file - this sets up the columns
  //! of the reader. When the schema of the scan is known upfront, the file is
  //! bound against that schema When schema_only is set the file is bound only
  //! to determine the schema of the scan and is not read with the resulting
  //! bind data. file_bind_data is what an earlier bind of this same file
  //! produced, if there was one
  void BindFunction(ClientContext& context,
                    const TableFunctionFileReaderOptions& options,
                    const MultiFileOptions& file_options,
                    bool schema_only = false,
                    optional_ptr<const FunctionData> file_bind_data = nullptr);
  void Reopen(ClientContext& context, OpenFileInfo next, idx_t file_idx);
  void ReadCardinality(ClientContext& context);
  //! The cardinality of this file (if the wrapped function can provide one)
  optional_idx GetCardinality() const { return cardinality; }
  //! The number of threads the wrapped function can use to scan this file
  optional_idx MaxThreads(ClientContext& context,
                          GlobalTableFunctionState& gstate);
  //! Collect what the wrapped function counted for this file since it was last
  //! asked into the state of the scan
  void CollectMetrics(ClientContext& context, GlobalTableFunctionState& gstate);

 public:
  const std::shared_ptr<const TableFunctionMultiFileInfo> info;
  //! The wrapped single-file table function
  const TableFunction& function;
  //! The bind data of the wrapped function for this file
  std::shared_ptr<FunctionData> bind_data;
  //! The names/types the wrapped function bound to for this file
  std::vector<Identifier> names;
  std::vector<LogicalType> types;
  ColumnNameIndex name_index;
  //! The cardinality estimate of the wrapped function for this file (if it has
  //! one)
  optional_idx cardinality;
  //! The virtual columns that are read, as a map of the index they are
  //! projected in to their virtual column id
  irs::containers::FlatHashMap<column_t, column_t> virtual_columns;
  //! The key-value metadata the wrapped function reported for this file
  InsertionOrderPreservingMap<Value> metadata;
  //! The operator this file is scanned for, and the files that scan reads
  optional_ptr<const PhysicalOperator> scan_op;
  optional_ptr<const MultiFileList> scan_files;

 public:
  //! The state of the wrapped function for this file, if it has been
  //! initialized
  optional_ptr<GlobalTableFunctionState> GetFunctionState() {
    return global_state.get();
  }
  //! The wrapped single-file function
  const TableFunction& GetFunction() const { return function; }

 private:
  //! Take the operator and file count of the scan this file is read for from
  //! its state
  void SetScanState(GlobalTableFunctionState& gstate);
  void PrepareInitInput();
  //! Initialize the global state of the wrapped function (if it has not been
  //! initialized yet)
  void InitializeFunctionState(ClientContext& context);
  void InitLocalState(ClientContext& context,
                      TableFunctionMultiFileLocalState& lstate);
  void StartFile(ClientContext& context,
                 TableFunctionMultiFileLocalState& lstate);
  TableFunctionInput FunctionInput(
    TableFunctionMultiFileLocalState& lstate) const;

 private:
  //! How the wrapped function takes part in the scan
  const TableFunctionMultiFileSettings& settings;
  //! Guards the initialization of the global state below
  absl::Mutex lock;
  //! The global state of the wrapped function - shared by all threads scanning
  //! this file
  std::unique_ptr<GlobalTableFunctionState> global_state;
  TableFunctionFileInitInput file_input;
  std::unique_ptr<TableFunctionInitInput> init_input;
  //! (Optional) The only partitions of the file that are read, in this order -
  //! see SetPartitionsToScan
  std::unique_ptr<std::vector<idx_t>> partitions;
  std::optional<ScanSamplingInfo> sampling;
  //! The number of row groups to scan of this file that has been collected into
  //! the state of the scan
  idx_t collected_file_total = 0;
  //! Set when the wrapped function has no local state - only a single thread
  //! can scan the file in that case
  std::atomic<bool> file_is_assigned;
  //! Set when the wrapped function has emitted its last chunk for this file
  std::atomic<bool> exhausted;
  std::atomic<bool> prepared{false};
};

//! Turns a table function reading a single file into a multi-file table
//! function. The wrapped function must accept a single VARCHAR file path as its
//! only positional parameter - all of its named parameters are forwarded to it,
//! and all multi-file options (union_by_name, hive partitioning, filename, ...)
//! are provided by the multi-file framework on top of it.
class TableFunctionMultiFileWrapper {
 public:
  explicit TableFunctionMultiFileWrapper(
    std::shared_ptr<const TableFunctionMultiFileInfo> info_p)
    : info(std::move(info_p)),
      function(info->function),
      settings(info->settings) {}

 public:
  //! Wrap a single-file table function into a multi-file table function.
  //! The wrapped function and the settings are kept in the result's
  //! "function_info", where the default bind reads them. A format whose
  //! function is bound through a TableFunction other than this one - because a
  //! caller copies it and puts info of its own in that slot, as Iceberg does
  //! with the parquet scan - passes a "bind" of its own here instead, built on
  //! MultiFileBindWith. No info is then stored, leaving the slot free.
  static TableFunction CreateFunction(
    TableFunction single_file_function, Identifier name,
    TableFunctionMultiFileSettings settings = TableFunctionMultiFileSettings(),
    table_function_bind_t bind = nullptr);
  //! Wrap a single-file table function into a multi-file table function set
  //! (VARCHAR and LIST(VARCHAR) variants)
  static TableFunctionSet CreateFunctionSet(
    TableFunction single_file_function, Identifier name,
    TableFunctionMultiFileSettings settings = TableFunctionMultiFileSettings(),
    table_function_bind_t bind = nullptr);

  static void CollectMetrics(ClientContext& context,
                             MultiFileGlobalState& gstate,
                             OperatorMetrics& metrics);

  static std::unique_ptr<FunctionData> MultiFileBind(
    ClientContext& context, TableFunctionBindInput& input,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names);
  //! Bind a multi-file scan over the given single-file function. Use this to
  //! build a "bind" of your own when the function may be bound through a
  //! TableFunction that is not the one this wrapper created - the wrapped
  //! function is then taken from here rather than from the function being bound
  static std::unique_ptr<FunctionData> MultiFileBindWith(
    ClientContext& context, TableFunctionBindInput& input,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names,
    TableFunction single_file_function,
    TableFunctionMultiFileSettings settings);
  template<typename FORMAT>
  static std::unique_ptr<FunctionData> MultiFileBindFormat(
    ClientContext& context, TableFunctionBindInput& input,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
    return MultiFileBindWith(context, input, return_types, names,
                             FORMAT::GetSingleFileFunction(),
                             FORMAT::GetMultiFileSettings());
  }

  //! Binds a COPY ... FROM over the wrapped function - assign this to
  //! CopyFunction::copy_from_bind, together with the wrapped multi-file
  //! function as CopyFunction::copy_from_function
  static std::unique_ptr<FunctionData> MultiFileBindCopy(
    ClientContext& context, CopyFromFunctionBindInput& input,
    std::vector<Identifier>& expected_names,
    std::vector<LogicalType>& expected_types);

  //! Binds a COPY ... FROM over the given single-file function. Use this to
  //! build a "copy_from_bind" of your own when the multi-file function carries
  //! no info of ours - the counterpart of MultiFileBindWith
  static std::unique_ptr<FunctionData> MultiFileBindCopyWith(
    ClientContext& context, CopyFromFunctionBindInput& input,
    std::vector<Identifier>& expected_names,
    std::vector<LogicalType>& expected_types,
    TableFunction single_file_function, TableFunctionMultiFileSettings settings,
    std::span<const BlockCodec> block_codecs);
  template<typename FORMAT>
  static std::unique_ptr<FunctionData> MultiFileBindCopyFormat(
    ClientContext& context, CopyFromFunctionBindInput& input,
    std::vector<Identifier>& expected_names,
    std::vector<LogicalType>& expected_types) {
    return MultiFileBindCopyWith(context, input, expected_names, expected_types,
                                 FORMAT::GetSingleFileFunction(),
                                 FORMAT::GetMultiFileSettings(),
                                 FORMAT::BLOCK_CODECS);
  }

  static void ListReadOptions(CopyOptionsInput& input);

  static std::unique_ptr<FunctionData> MultiFileBindCopyRules(
    ClientContext& context, CopyFromFunctionBindInput& input,
    std::vector<Identifier>& expected_names,
    std::vector<LogicalType>& expected_types,
    std::shared_ptr<const CopyFromRules> rules);

  //! The row groups of a scan that reads a single file, as the wrapped function
  //! describes them - the files of a scan over several files have not been
  //! opened at this point, so their row groups are unknown
  static std::vector<PartitionStatistics> GetPartitionStats(
    ClientContext& context, GetPartitionStatsInput& input);

  static void SetColumnType(MultiFileBindData& bind_data, idx_t column,
                            const LogicalType& type);

 public:
  void InitializeFileOptions(MultiFileOptions& file_options) const;
  bool ParseCopyOption(const Identifier& key, const std::vector<Value>& values,
                       TableFunctionFileReaderOptions& options) const;
  bool ParseOption(const Identifier& key, const Value& val,
                   MultiFileOptions& file_options,
                   TableFunctionFileReaderOptions& options) const;
  void FinalizeCopyBind(TableFunctionFileReaderOptions& options,
                        const std::vector<Identifier>& expected_names,
                        const std::vector<LogicalType>& expected_types) const;
  std::unique_ptr<TableFunctionData> InitializeBindData(
    std::unique_ptr<TableFunctionFileReaderOptions> options) const;
  optional_idx MaxThreads(ClientContext& context,
                          const MultiFileBindData& bind_data,
                          const MultiFileGlobalState& global_state,
                          FileExpandResult expand_result);
  void BindReader(ClientContext& context,
                  std::vector<LogicalType>& return_types,
                  std::vector<Identifier>& names, MultiFileBindData& bind_data);
  void CombineSchemas(
    ClientContext& context,
    std::span<const std::shared_ptr<BaseUnionData>> union_data,
    const MultiFileOptions& file_options,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names);
  void FinalizeBindData(MultiFileBindData& multi_file_data);
  void GetVirtualColumns(ClientContext& context, MultiFileBindData& bind_data,
                         virtual_column_map_t& result);
  std::unique_ptr<GlobalTableFunctionState> InitializeGlobalState(
    ClientContext& context, MultiFileBindData& bind_data,
    MultiFileGlobalState& global_state);
  std::unique_ptr<LocalTableFunctionState> InitializeLocalState(
    ClientContext& context, GlobalTableFunctionState& global_state);
  void FinishReading(ClientContext& context,
                     GlobalTableFunctionState& global_state,
                     LocalTableFunctionState& local_state);
  bool SupportsReadAhead(const MultiFileBindData& bind_data) const;
  TaskSchedulerType LookupPool(ClientContext& context,
                               const MultiFileBindData& bind_data) const;
  bool SupportsLookup(const MultiFileBindData& bind_data,
                      TableFunctionLookupInfo& info) const;
  std::shared_ptr<BaseFileReader> CreateReader(
    ClientContext& context, GlobalTableFunctionState& gstate,
    BaseUnionData& union_data, const MultiFileBindData& bind_data);
  std::shared_ptr<BaseFileReader> CreateReader(
    ClientContext& context, GlobalTableFunctionState& gstate,
    const OpenFileInfo& file, idx_t file_idx,
    const MultiFileBindData& bind_data);
  std::shared_ptr<BaseFileReader> CreateReader(
    ClientContext& context, const OpenFileInfo& file,
    const TableFunctionFileReaderOptions& options,
    const MultiFileOptions& file_options) const;
  std::unique_ptr<NodeStatistics> GetCardinality(
    ClientContext& context, const MultiFileBindData& bind_data,
    idx_t file_count);
  std::unique_ptr<TableFunctionMultiFileWrapper> Copy() const;

  //! The name and type of the option of that name or alias that a function
  //! declares - a keyword-only parameter or an option its "**kwargs" declares -
  //! or empty if it declares none
  static std::optional<std::pair<Identifier, LogicalType>> GetDeclaredOption(
    const TableFunction& function, const Identifier& key);
  static Value CopyOptionValue(const Identifier& key, const LogicalType& type,
                               const std::vector<Value>& values);

 private:
  //! Parse a named parameter of the wrapped function - returns false if the
  //! function has no such parameter
  bool ParseNamedParameter(const Identifier& key, const Value& val,
                           TableFunctionFileReaderOptions& options) const;
  //! Release the per-file bind data that is only needed while combining schemas
  static void ReleaseBindData(
    std::span<const std::shared_ptr<BaseUnionData>> union_data);

 public:
  const std::shared_ptr<const TableFunctionMultiFileInfo> info;
  //! The single-file table function that is wrapped
  const TableFunction& function;
  //! How the wrapped function is exposed as a multi-file function
  const TableFunctionMultiFileSettings& settings;
  //! The schema obtained by combining the schemas of the files, and the bind
  //! data describing it (if any). "schema_combined" distinguishes "no combining
  //! happened" from "combining produced an empty schema"
  bool schema_combined = false;
  std::vector<Identifier> combined_names;
  std::vector<LogicalType> combined_types;
  std::shared_ptr<FunctionData> combined_bind_data;
  std::shared_ptr<const CopyFromRules> copy_rules;
};

}  // namespace duckdb
