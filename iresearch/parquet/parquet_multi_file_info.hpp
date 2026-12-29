////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <stdint.h>

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/common/enums/file_glob_options.hpp"
#include "iresearch/common/multi_file/base_file_reader.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/common/open_file_info.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/table_column.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/function/function.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/parallel/lookup_tasks.hpp"
#include "iresearch/parquet/parquet_reader.hpp"
#include "iresearch/storage/statistics/node_statistics.hpp"
#include "iresearch/utils/tracked.hpp"

namespace duckdb {

struct TableFunctionMultiFileSettings;
class ClientContext;
class ExecutionContext;
enum class FileExpandResult : uint8_t;
struct LogicalType;
struct MultiFileBindData;
struct MultiFileGlobalState;
struct MultiFileOptions;

struct ParquetReadGlobalState : public GlobalTableFunctionState {
  explicit ParquetReadGlobalState(optional_ptr<const PhysicalOperator> op_p)
    : row_group_index(0), op(op_p) {}
  //! Index of row group within file currently up for scanning - into
  //! row_group_order when the file has one
  idx_t row_group_index;
  //! (Optional) The only row groups of the file that are read, in this order
  std::unique_ptr<irs::TrackedVector<idx_t>> row_group_order;
  //! (Optional) pointer to physical operator performing the scan
  optional_ptr<const PhysicalOperator> op;
  //! Row groups read but not yet reported to the profiler
  std::atomic<idx_t> row_groups_scanned_unreported{0};
  //! Total considered, across all scan states
  std::atomic<idx_t> total_row_groups_to_scan{0};
};

struct ParquetReadLocalState : public LocalTableFunctionState {
  ParquetReaderScanState scan_state;
  idx_t group_index;
};

struct ParquetLookupCursor : LookupTaskOutput {
  ParquetLookupCursor(ClientContext& context, ParquetReader& reader,
                      const std::vector<LogicalType>& scan_types,
                      std::vector<idx_t> output_to_scan_col);

  //! row_group_starts[i] = global row index of the first row in group i;
  //! row_group_starts[num_groups] = total rows.
  irs::TrackedVector<idx_t> row_group_starts;
  std::vector<LogicalType> scan_types;
  std::vector<idx_t> output_to_scan_col;
  DataChunk scan_chunk;
  SelectionVector scatter_sel;
  irs::TrackedVector<sel_t> selection;
  ParquetReadLocalState reader_lstate;
  idx_t cur_group = DConstants::INVALID_INDEX;
  bool can_prefetch = false;

  std::vector<std::unique_ptr<ParquetLookupCursor>> workers;
};

void ParquetLookupRows(ClientContext& context, ParquetReader& reader,
                       ParquetReadGlobalState& reader_gstate,
                       ParquetLookupCursor& cursor,
                       std::span<const int64_t> rows,
                       std::span<idx_t> survivors, DataChunk& output);

class ParquetScanFunction {
 public:
  //! The single-file parquet reader that the multi-file reader is built on
  static TableFunction GetSingleFileFunction();
  //! How the single-file parquet reader is wrapped into the multi-file reader
  static TableFunctionMultiFileSettings GetMultiFileSettings();
  //! The named parameters that both of the above accept
  static void AddNamedParameters(TableFunction& table_function);
  static void ParseOption(ClientContext& context, const Identifier& key,
                          const Value& val, ParquetOptions& options);
  static virtual_column_map_t VirtualColumns(
    ClientContext& context, optional_ptr<FunctionData> bind_data);
  //! The multi-file parquet reader, built by wrapping the single-file reader
  //! above
  static TableFunction GetMultiFileFunction(Identifier name);
  //! Push strlen/octet_length on a column into the multi-file parquet reader of
  //! a single file
  static bool ProjectionExpressionPushdown(
    ClientContext& context,
    const TableFunctionProjectionExpressionInput& input);
  //! The options a file is read with, given the bind data of the single-file
  //! reader for it
  static const ParquetOptions& GetFileOptions(
    const FunctionData& file_bind_data);
};

}  // namespace duckdb
