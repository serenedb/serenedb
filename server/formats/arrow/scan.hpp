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
#include <utility>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/utils/system/thread.hpp"
#include "server/formats/arrow/table_schema.hpp"
#include "server/formats/arrow/wrapper.hpp"
#include "server/formats/pushed_filters.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {

struct ArrowInterval {
  int32_t months;
  int32_t days;
  int64_t nanoseconds;

  bool operator==(const ArrowInterval& rhs) const = default;
};

//! Produces Arrow schemas and streams for a single scan invocation.
//! Implementations retain any external objects needed by the produced streams.
struct ArrowScanFactory : public TableFunctionInfo {
  virtual void GetSchema(ArrowSchema& schema) = 0;
  //! 'columns' are those of the file that are read, in the order of the output.
  //! All of them if there are none
  virtual std::unique_ptr<ArrowArrayStreamWrapper> ProduceStream(
    std::span<const idx_t> columns) = 0;
};

struct ArrowScanFunctionData : public TableFunctionData {
 public:
  explicit ArrowScanFunctionData(std::shared_ptr<ArrowScanFactory> factory_p)
    : lines_read(0), factory(std::move(factory_p)) {}

  std::vector<LogicalType> all_types;
  std::atomic<idx_t> lines_read;
  ArrowSchemaWrapper schema_root;
  idx_t rows_per_thread{0};
  std::shared_ptr<ArrowScanFactory> factory;
  //! Arrow table data
  ArrowTableSchema arrow_table;
  //! Whether projection pushdown is enabled on the scan
  bool projection_pushdown_enabled = true;
  bool evaluate_filters = false;
};

struct ArrowRunEndEncodingState {
 public:
  ArrowRunEndEncodingState() {}

 public:
  std::unique_ptr<Vector> run_ends;
  std::unique_ptr<Vector> values;

 public:
  void Reset() {
    run_ends.reset();
    values.reset();
  }
};

struct ArrowScanLocalState;
struct ArrowArrayScanState {
 public:
  // Hold ownership over the Arrow Arrays owned by DuckDB to allow for zero-copy
  std::shared_ptr<ArrowArrayWrapper> owned_data;
  irs::containers::NodeHashMap<idx_t, ArrowArrayScanState> children;
  // Optionally holds the pointer that was used to create the cached dictionary
  optional_ptr<ArrowArray> arrow_dictionary = nullptr;
  // Cache the (optional) dictionary of this array
  std::unique_ptr<Vector> dictionary;
  optional_ptr<ArrowArray> gathered_dictionary = nullptr;
  idx_t gathered_rows = 0;
  //! Run-end-encoding state
  ArrowRunEndEncodingState run_end_encoding;
  Utf8Validation utf8_validation = Utf8Validation::STRICT_UTF8;

 public:
  ArrowArrayScanState& GetChild(idx_t child_idx);
  void AddDictionary(std::unique_ptr<Vector> dictionary_p,
                     ArrowArray* arrow_dict);
  bool HasDictionary() const { return dictionary != nullptr; }
  bool CacheOutdated(ArrowArray* dictionary) const;
  Vector& GetDictionary();
  ArrowRunEndEncodingState& RunEndEncoding() { return run_end_encoding; }

 public:
  void Reset() {
    // Note: dictionary is not reset
    // the dictionary should be the same for every array scanned of this column
    run_end_encoding.Reset();
    for (auto& child : children) {
      child.second.Reset();
    }
    owned_data.reset();
  }
};

struct ArrowScanExpression {
  std::unique_ptr<ExpressionExecutor> executor;
  DataChunk input;
};

struct ArrowScanLocalState : public LocalTableFunctionState {
 public:
  std::shared_ptr<ArrowArrayWrapper> chunk =
    std::make_shared<ArrowArrayWrapper>();
  idx_t chunk_offset = 0;
  idx_t batch_index = 0;
  idx_t row_number = 0;
  std::vector<column_t> column_ids;
  irs::containers::NodeHashMap<idx_t, ArrowArrayScanState> array_states;
  TableFilterSet* filters = nullptr;
  //! The DataChunk containing all read columns (even filter columns that are
  //! immediately removed)
  DataChunk all_columns;
  std::vector<idx_t> arrow_columns;
  PushedFilters scan_filters;
  std::vector<bool> filtered_columns;
  irs::containers::NodeHashMap<idx_t, ArrowScanExpression> column_expressions;
  std::vector<SelectionVector> filter_rows;
  Utf8Validation utf8_validation = Utf8Validation::STRICT_UTF8;

 public:
  void Reset() {
    chunk_offset = 0;
    for (auto& col : array_states) {
      col.second.Reset();
    }
  }
  ArrowArrayScanState& GetState(idx_t child_idx) {
    const auto [state, added] = array_states.try_emplace(child_idx);
    if (added) {
      state->second.utf8_validation = utf8_validation;
    }
    return state->second;
  }
};

struct ArrowScanGlobalState : public GlobalTableFunctionState {
  std::unique_ptr<ArrowArrayStreamWrapper> stream;
  absl::Mutex main_mutex;
  idx_t max_threads = 1;
  idx_t batch_index = 0;
  idx_t next_row_number = 0;
  bool done = false;

  std::vector<idx_t> projection_ids;
  std::vector<LogicalType> scanned_types;

  idx_t MaxThreads() const override { return max_threads; }

  bool CanRemoveFilterColumns() const { return !projection_ids.empty(); }
};

struct ArrowToDuckDBConversion {
  static void SetValidityMask(Vector& vector, ArrowArray& array,
                              idx_t chunk_offset, idx_t size,
                              int64_t parent_offset, int64_t nested_offset);

  static void ColumnArrowToDuckDBEncoded(
    Vector& vector, ArrowArray& array, idx_t chunk_offset,
    ArrowArrayScanState& array_state, idx_t size, const ArrowType& arrow_type,
    int64_t nested_offset = -1, ValidityMask* parent_mask = nullptr,
    uint64_t parent_offset = 0);

  static void ColumnArrowToDuckDBRunEndEncoded(
    Vector& vector, const ArrowArray& array, idx_t chunk_offset,
    ArrowArrayScanState& array_state, idx_t size, const ArrowType& arrow_type,
    int64_t nested_offset = -1, ValidityMask* parent_mask = nullptr,
    uint64_t parent_offset = 0);

  static void ColumnArrowToDuckDB(Vector& vector, ArrowArray& array,
                                  idx_t chunk_offset,
                                  ArrowArrayScanState& array_state, idx_t size,
                                  const ArrowType& arrow_type,
                                  int64_t nested_offset = -1,
                                  ValidityMask* parent_mask = nullptr,
                                  uint64_t parent_offset = 0);

  static void ColumnArrowToDuckDBDictionary(
    Vector& vector, ArrowArray& array, idx_t chunk_offset,
    ArrowArrayScanState& array_state, idx_t size, const ArrowType& arrow_type,
    int64_t nested_offset = -1, const ValidityMask* parent_mask = nullptr,
    uint64_t parent_offset = 0);
};

struct ArrowTableFunction {
 public:
  static void RegisterFunction(BuiltinFunctions& set);

 public:
  //! Binds an arrow table
  static std::unique_ptr<FunctionData> ArrowScanBind(
    ClientContext& context, TableFunctionBindInput& input,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names);
  static std::unique_ptr<FunctionData> ArrowScanBindDumb(
    ClientContext& context, TableFunctionBindInput& input,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names);
  //! Actual conversion from Arrow to DuckDB
  static void ArrowToDuckDB(
    ArrowScanLocalState& scan_state,
    const arrow_column_map_t& arrow_convert_data, DataChunk& output,
    bool arrow_scan_is_projected = true,
    idx_t rowid_column_index = COLUMN_IDENTIFIER_ROW_ID);
  static idx_t ArrowToDuckDBFiltered(
    ArrowScanLocalState& scan_state,
    const arrow_column_map_t& arrow_convert_data, DataChunk& output, idx_t size,
    optional_ptr<const SelectionVector> rows, idx_t count);

  //! Get next scan state
  static bool ArrowScanParallelStateNext(ClientContext& context,
                                         const FunctionData* bind_data_p,
                                         ArrowScanLocalState& state,
                                         ArrowScanGlobalState& parallel_state);

  //! Initialize Global State
  static std::unique_ptr<GlobalTableFunctionState> ArrowScanInitGlobal(
    ClientContext& context, TableFunctionInitInput& input);

  static std::unique_ptr<ArrowScanLocalState> ArrowScanCreateLocalState(
    ClientContext& context, TableFunctionInitInput& input);
  //! Initialize Local State
  static std::unique_ptr<LocalTableFunctionState> ArrowScanInitLocalInternal(
    ClientContext& context, TableFunctionInitInput& input,
    GlobalTableFunctionState* global_state);
  static std::unique_ptr<LocalTableFunctionState> ArrowScanInitLocal(
    ExecutionContext& context, TableFunctionInitInput& input,
    GlobalTableFunctionState* global_state_p) {
    return ArrowScanInitLocalInternal(context.client, input, global_state_p);
  }

  //! Scan Function
  static void ArrowScanFunction(ClientContext& context,
                                TableFunctionInput& data, DataChunk& output);
  static void PopulateArrowTableSchema(ArrowTableSchema& arrow_table,
                                       const ArrowSchema& arrow_schema);
  static void BindSchema(ArrowScanFunctionData& data,
                         std::vector<LogicalType>& return_types,
                         std::vector<Identifier>& names);
  //! The columns that a file stores
  static std::vector<idx_t> StoredColumns(std::span<const column_t> column_ids);

 protected:
  //! Defines Maximum Number of Threads
  static idx_t ArrowScanMaxThreads(ClientContext& context,
                                   const FunctionData* bind_data_p) {
    return TaskScheduler::QueryThreads(context);
  }

  //! Allows parallel Create Table / Insertion
  static OperatorPartitionData ArrowGetPartitionData(
    ClientContext& context, TableFunctionGetPartitionInput& input);

  //! Specify if a given type can be pushed-down by the arrow engine
  static bool ArrowPushdownType(const FunctionData& bind_data, idx_t col_idx);
  //! -----Utility Functions:-----
  //! Gets Arrow Table's Cardinality
  static std::unique_ptr<NodeStatistics> ArrowScanCardinality(
    ClientContext& context, const FunctionData* data) {
    return std::make_unique<NodeStatistics>();
  }
};

}  // namespace duckdb
