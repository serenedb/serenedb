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

#include <absl/algorithm/container.h>
#include <absl/synchronization/mutex.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/common/multi_file/multi_file_list.hpp"
#include "iresearch/common/multi_file/table_function_multi_file.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/main/profiler/profiling_node.hpp"
#include "iresearch/parquet/parquet_multi_file_info.hpp"
#include "iresearch/parquet/parquet_reader.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

//! Bind data of read_single_parquet_file - the single file that is read, and
//! how it is read
struct ReadSingleParquetFileData : public TableFunctionData {
  OpenFileInfo file;
  ParquetOptions options;
  //! The names/types this file is read with
  std::vector<Identifier> parquet_names;
  std::vector<LogicalType> parquet_types;
  //! The columns of the file, with their nested structure and field ids
  std::vector<MultiFileColumnDefinition> columns;
  //! The metadata of the file, read during binding and reused when the file is
  //! scanned
  std::shared_ptr<ParquetFileMetadataCache> metadata;
  //! The number of rows of the file, if it was read during binding
  optional_idx cardinality;
  //! The expressions the reader evaluates on columns instead of reading them
  //! (e.g. their length for strlen)
  struct PushedExpression {
    ParquetReaderProjectionExpression expression;
    LogicalType input;
  };
  irs::containers::NodeHashMap<idx_t, PushedExpression> projection_expressions;

  //! Read the given column as the result of an expression on it - the column
  //! then has the type of that result
  void AddProjectionExpression(
    idx_t column_idx, const ParquetReaderProjectionExpression& expression,
    LogicalType input) {
    projection_expressions[column_idx] = {expression, std::move(input)};
    if (column_idx < columns.size()) {
      columns[column_idx].type = expression.return_type;
    }
  }

  bool ReadsAsStored(idx_t column_idx, const PushedExpression& pushed) const {
    return parquet_types[column_idx] == pushed.input;
  }

  //! The reader the bind opened for this file, handed to the first scan of this
  //! bind data so that the file does not have to be opened again. Only set when
  //! the bind data is used to read the file
  std::shared_ptr<ParquetReader> TakeBindReader() const {
    absl::MutexLock guard(readers.lock);
    return std::move(readers.bind);
  }
  void SetBindReader(std::shared_ptr<ParquetReader> reader) {
    absl::MutexLock guard(readers.lock);
    readers.bind = std::move(reader);
  }
  //! A reader over the metadata of the file, created on first use. The row
  //! groups it describes refer to the schema it holds, so it is kept for as
  //! long as this bind data is
  ParquetReader& GetMetadataReader(ClientContext& context) const {
    absl::MutexLock guard(readers.lock);
    if (!readers.metadata) {
      readers.metadata =
        ParquetReader::CreateMetadataReader(context, options, metadata);
    }
    return *readers.metadata;
  }

 private:
  struct Readers {
    Readers() = default;
    Readers(const Readers&) {}
    Readers& operator=(const Readers&) = delete;

    absl::Mutex lock;
    std::shared_ptr<ParquetReader> bind;
    std::shared_ptr<ParquetReader> metadata;
  };
  mutable Readers readers;
};

struct ReadSingleParquetFileGlobalState : public GlobalTableFunctionState {
  explicit ReadSingleParquetFileGlobalState(
    optional_ptr<const PhysicalOperator> op)
    : state(op) {}

 public:
  idx_t MaxThreads() const override { return max_threads; }
  bool CanRemoveFilterColumns() const { return !projection_ids.empty(); }

 public:
  //! The file that is read - declared before the state below, which refers to
  //! it
  std::shared_ptr<ParquetReader> reader;
  ParquetReadGlobalState state;
  //! Handing out the next row group is done single-threadedly
  absl::Mutex lock;
  idx_t max_threads = 1;
  std::vector<idx_t> projection_ids;
  std::vector<LogicalType> scanned_types;
};

struct ReadSingleParquetFileLocalState : public LocalTableFunctionState {
  DataChunk all_columns;
  ParquetReadLocalState state;
  std::unique_ptr<ParquetLookupCursor> lookup;
  //! Whether our caller claims the row groups we read - see
  //! table_function_claim_batch_t
  bool claimed_externally = false;
  //! Whether this thread holds a row group that it has not finished scanning
  bool has_row_group = false;
};

static std::unique_ptr<FunctionData> ReadSingleParquetFileBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto& file_input = TableFunctionFileBindInput::Get(input);
  auto result = std::make_unique<ReadSingleParquetFileData>();
  result->file = TableFunctionFileBindInput::GetFile(context, input);

  // the named parameters of this function are those of the multi-file parquet
  // reader
  ParquetOptions options(context);
  for (auto& kv : input.named_parameters) {
    ParquetScanFunction::ParseOption(context, kv.first, kv.second, options);
  }
  result->options = std::move(options);

  // read the metadata of the file to determine its schema - when this file was
  // bound before, to determine the schema of the scan it is part of, its
  // metadata is taken from that bind instead of being read again
  std::shared_ptr<ParquetFileMetadataCache> known_metadata;
  if (file_input.file_bind_data) {
    auto& previous =
      downCast<ReadSingleParquetFileData>(*file_input.file_bind_data);
    if (previous.file.path == result->file.path) {
      known_metadata = previous.metadata;
    }
  }
  auto reader = std::make_shared<ParquetReader>(
    context, result->file, result->options, std::move(known_metadata));
  irs::containers::ReserveMore(names, reader->GetColumns().size());
  irs::containers::ReserveMore(return_types, reader->GetColumns().size());
  for (auto& column : reader->GetColumns()) {
    names.push_back(column.name);
    return_types.push_back(column.type);
  }
  result->columns = reader->GetColumns();
  result->metadata = reader->metadata;
  result->cardinality = reader->NumRows();
  result->parquet_names = names;
  result->parquet_types = return_types;
  if (file_input.expected_bind_data) {
    auto& expected =
      downCast<ReadSingleParquetFileData>(*file_input.expected_bind_data);
    identifier_map_t<idx_t> positions;
    if (!expected.projection_expressions.empty()) {
      for (idx_t i = 0; i < names.size(); i++) {
        positions.try_emplace(names[i], i);
      }
    }
    for (auto& [column, pushed] : expected.projection_expressions) {
      const auto position = positions.find(expected.parquet_names[column]);
      if (position == positions.end()) {
        continue;
      }
      result->AddProjectionExpression(position->second, pushed.expression,
                                      pushed.input);
      return_types[position->second] = pushed.expression.return_type;
    }
  }
  if (!file_input.schema_only) {
    // this file is read with this bind data - keep the reader so the scan does
    // not open the file a second time
    result->SetBindReader(std::move(reader));
  }
  return std::move(result);
}

//! The columns of this file, as the parquet reader describes them
static std::vector<MultiFileColumnDefinition> ReadSingleParquetFileColumns(
  ClientContext& context, const FunctionData& bind_data) {
  return downCast<ReadSingleParquetFileData>(bind_data).columns;
}

static std::unique_ptr<GlobalTableFunctionState>
ReadSingleParquetFileInitGlobal(ClientContext& context,
                                TableFunctionInitInput& input) {
  auto& file_input = TableFunctionFileInitInput::Get(input);
  auto& parquet_data = downCast<ReadSingleParquetFileData>(*input.bind_data);
  auto result = std::make_unique<ReadSingleParquetFileGlobalState>(input.op);

  result->reader = parquet_data.TakeBindReader();
  if (!result->reader) {
    result->reader = std::make_shared<ParquetReader>(
      context, parquet_data.file, parquet_data.options, parquet_data.metadata);
  }
  auto& reader = *result->reader;
  for (auto& [column_idx, pushed] : parquet_data.projection_expressions) {
    if (!parquet_data.ReadsAsStored(column_idx, pushed)) {
      continue;
    }
    // the reader may have been opened before these expressions were pushed into
    // the scan
    reader.projection_expressions[column_idx] = pushed.expression;
    if (column_idx < reader.columns.size()) {
      reader.columns[column_idx].type = pushed.expression.return_type;
    }
    if (column_idx < reader.root_schema->children.size()) {
      reader.root_schema->children[column_idx].type =
        pushed.expression.return_type;
    }
  }
  auto virtual_column_types =
    ParquetScanFunction::VirtualColumns(context, nullptr);
  // perform projection pushdown - the reader emits the columns in the order
  // they are requested
  std::vector<ColumnIndex> column_indexes;
  for (auto& column_index : input.column_indexes) {
    const auto col_id = column_index.GetPrimaryIndex();
    const auto virtual_id = file_input.VirtualColumn(col_id);
    if (virtual_id == DConstants::INVALID_INDEX) {
      reader.column_ids.push_back(MultiFileLocalColumnId(col_id));
      column_indexes.push_back(column_index);
      continue;
    }
    // the reader produces a virtual column as a column of its own, appended
    // after the ones the file has
    auto virtual_entry = virtual_column_types.find(virtual_id);
    if (virtual_entry == virtual_column_types.end()) {
      throw InternalException(
        "Unsupported virtual column id %d for read_single_parquet_file",
        virtual_id);
    }
    const auto local_id = reader.columns.size();
    reader.column_ids.push_back(MultiFileLocalColumnId(local_id));
    column_indexes.push_back(column_index.RemapRootIndex(local_id));
    reader.columns.emplace_back(virtual_entry->second.name.GetIdentifierName(),
                                virtual_entry->second.type);
    reader.AddVirtualColumn(virtual_id);
  }
  reader.column_indexes = std::move(column_indexes);
  if (input.CanRemoveFilterColumns()) {
    result->projection_ids = input.projection_ids;
    irs::containers::ReserveMore(result->scanned_types,
                                 reader.column_indexes.size());
    for (auto& index : reader.column_indexes) {
      auto& column = reader.columns[index.GetPrimaryIndex()];
      result->scanned_types.push_back(index.HasType() ? index.GetScanType()
                                                      : column.type);
    }
  }
  for (idx_t i = 0; i < reader.column_indexes.size(); i++) {
    auto entry = parquet_data.projection_expressions.find(
      reader.column_indexes[i].GetPrimaryIndex());
    if (entry == parquet_data.projection_expressions.end() ||
        parquet_data.ReadsAsStored(entry->first, entry->second)) {
      continue;
    }
    auto value = std::make_unique<BoundReferenceExpression>(
      reader.columns[entry->first].type, 0ULL);
    std::vector<std::unique_ptr<Expression>> arguments;
    arguments.push_back(BoundCastExpression::AddCastToType(
      context, std::move(value), entry->second.input));
    reader.expression_map.emplace(
      ProjectionIndex(i),
      BaseFileReaderExpression(
        BindBuiltinScalarFunction(context, OctetLengthFun::Name,
                                  std::move(arguments)),
        {reader.column_indexes[i]}));
  }
  if (input.filters) {
    // the filters are evaluated by the reader itself, so that row groups can be
    // pruned on them
    reader.filters = input.filters->Copy();
  }
  if (file_input.filter_global_indices) {
    reader.filter_global_indices = *file_input.filter_global_indices;
  }
  if (file_input.expression_map) {
    // our caller could not express some of its filters in the types this file
    // stores its columns as - the reader evaluates these expressions on them
    // first, and applies the filters to the result
    for (auto& entry : *file_input.expression_map) {
      std::vector<ColumnIndex> expression_column_indexes =
        entry.second.column_indexes;
      reader.expression_map.emplace(
        entry.first,
        BaseFileReaderExpression(entry.second.expression->Copy(),
                                 std::move(expression_column_indexes)));
    }
  }
  // NOTE: the parquet reader does not read columns as a type other than the one
  // they have in the file, so "supports_cast_map" is not set and our caller
  // casts the columns it needs converted itself
  if (file_input.deletion_filter) {
    // our caller has deleted rows from this file - the reader skips them while
    // scanning. The filter stays owned by the caller, which outlives this scan
    reader.deletion_filter =
      std::make_unique<BorrowedDeleteFilter>(*file_input.deletion_filter);
  }
  if (input.sample_options) {
    reader.sampling = file_input.sampling
                        ? *file_input.sampling
                        : ScanSamplingInfo::FromOptions(*input.sample_options,
                                                        reader.NumRows());
    reader.sample_seed = input.sample_options->seed;
  }
  if (file_input.partitions) {
    // our caller planned which row groups of the file are read, and in which
    // order
    for (auto row_group : *file_input.partitions) {
      if (row_group >= reader.NumRowGroups()) {
        throw InvalidInputException(
          "\"%s\" has fewer row groups than when the query was planned",
          parquet_data.file.path);
      }
    }
    result->state.row_group_order =
      std::make_unique<std::vector<idx_t>>(*file_input.partitions);
  }
  const auto row_groups = file_input.partitions ? file_input.partitions->size()
                                                : reader.NumRowGroups();
  result->max_threads = std::max<idx_t>(row_groups, 1);
  return std::move(result);
}

static std::unique_ptr<LocalTableFunctionState> ReadSingleParquetFileInitLocal(
  ExecutionContext& context, TableFunctionInitInput& input,
  GlobalTableFunctionState* global_state) {
  auto result = std::make_unique<ReadSingleParquetFileLocalState>();
  auto& gstate = downCast<ReadSingleParquetFileGlobalState>(*global_state);
  if (gstate.CanRemoveFilterColumns()) {
    result->all_columns.Initialize(context.client, gstate.scanned_types);
  }
  return std::move(result);
}

//! Assign the next row group of the file to this thread
static bool ClaimRowGroup(ClientContext& context,
                          ReadSingleParquetFileGlobalState& gstate,
                          ReadSingleParquetFileLocalState& lstate) {
  absl::MutexLock guard(gstate.lock);
  return gstate.reader->TryInitializeScan(context, gstate.state, lstate.state);
}

static void PrepareRowGroup(ClientContext& context,
                            ReadSingleParquetFileGlobalState& gstate,
                            ReadSingleParquetFileLocalState& lstate) {
  gstate.reader->PrepareScan(context, gstate.state, lstate.state);
  lstate.has_row_group = true;
}

static bool ClaimNextRowGroup(ClientContext& context,
                              ReadSingleParquetFileGlobalState& gstate,
                              ReadSingleParquetFileLocalState& lstate) {
  if (!ClaimRowGroup(context, gstate, lstate)) {
    return false;
  }
  PrepareRowGroup(context, gstate, lstate);
  return true;
}

static AsyncResult ScheduleRowGroup(ClientContext& context,
                                    ReadSingleParquetFileGlobalState& gstate,
                                    ReadSingleParquetFileLocalState& lstate) {
  auto result = gstate.reader->ScheduleIO(context, gstate.state, lstate.state);
  if (result.GetResultType() == AsyncResultType::FINISHED) {
    lstate.has_row_group = false;
  }
  return result;
}

//! Register and run the reads of the row group this thread claimed. Our caller
//! schedules this I/O itself when it drives the scan through "schedule_io"
static void LoadClaimedRowGroup(ClientContext& context,
                                ReadSingleParquetFileGlobalState& gstate,
                                ReadSingleParquetFileLocalState& lstate) {
  auto io_result = ScheduleRowGroup(context, gstate, lstate);
  if (io_result.GetResultType() == AsyncResultType::BLOCKED) {
    io_result.ExecuteTasksSynchronously();
  }
}

static bool ReadSingleParquetFileClaimBatch(ClientContext& context,
                                            TableFunctionInput& input) {
  auto& gstate =
    downCast<ReadSingleParquetFileGlobalState>(*input.global_state);
  auto& lstate = downCast<ReadSingleParquetFileLocalState>(*input.local_state);
  // our caller hands out the row groups, so we must not claim the next one
  // ourselves
  lstate.claimed_externally = true;
  return ClaimRowGroup(context, gstate, lstate);
}

static void ReadSingleParquetFilePrepareBatch(ClientContext& context,
                                              TableFunctionInput& input) {
  auto& lstate = downCast<ReadSingleParquetFileLocalState>(*input.local_state);
  lstate.state.scan_state.filter_order = input.filter_order;
  PrepareRowGroup(
    context, downCast<ReadSingleParquetFileGlobalState>(*input.global_state),
    lstate);
}

//! Pre-open the handle the scan reads the file through, so that claiming a row
//! group does not have to open the file
static void ReadSingleParquetFilePrepareReadAhead(ClientContext& context,
                                                  TableFunctionInput& input) {
  auto& gstate =
    downCast<ReadSingleParquetFileGlobalState>(*input.global_state);
  gstate.reader->PrepareReadAhead(context, gstate.state);
}

//! The parquet reader can always be read ahead - the row group a thread claimed
//! is loaded before it is scanned
static bool ReadSingleParquetFileSupportsReadAhead(
  optional_ptr<const FunctionData> bind_data) {
  return true;
}

//! Load the data of the claimed row group
static AsyncResult ReadSingleParquetFileScheduleIO(ClientContext& context,
                                                   TableFunctionInput& input) {
  auto& gstate =
    downCast<ReadSingleParquetFileGlobalState>(*input.global_state);
  auto& lstate = downCast<ReadSingleParquetFileLocalState>(*input.local_state);
  lstate.state.scan_state.filter_order = input.filter_order;
  if (!lstate.has_row_group) {
    return SourceResultType::HAVE_MORE_OUTPUT;
  }
  return ScheduleRowGroup(context, gstate, lstate);
}

//! Release the row group this thread was reading
static void ReadSingleParquetFileFinishBatch(ClientContext& context,
                                             TableFunctionInput& input) {
  auto& lstate = downCast<ReadSingleParquetFileLocalState>(*input.local_state);
  lstate.has_row_group = false;
}

static void ReadSingleParquetFileFunction(ClientContext& context,
                                          TableFunctionInput& input,
                                          DataChunk& output) {
  auto& gstate =
    downCast<ReadSingleParquetFileGlobalState>(*input.global_state);
  auto& lstate = downCast<ReadSingleParquetFileLocalState>(*input.local_state);
  lstate.state.scan_state.filter_order = input.filter_order;
  auto& scanned = gstate.CanRemoveFilterColumns() ? lstate.all_columns : output;

  bool resuming_blocked_scan = false;
  while (true) {
    if (!lstate.has_row_group) {
      if (lstate.claimed_externally) {
        // the next row group is claimed by our caller
        return;
      }
      if (!ClaimNextRowGroup(context, gstate, lstate)) {
        // there is nothing left for us to read in this file
        return;
      }
      LoadClaimedRowGroup(context, gstate, lstate);
      if (!lstate.has_row_group) {
        continue;
      }
    }
    if (!resuming_blocked_scan) {
      // a blocked scan left partial data in the chunk that resuming it
      // completes - everything else starts from an empty chunk
      scanned.Reset();
    }
    auto scan_result = gstate.reader->Scan(context, gstate.state, lstate.state,
                                           scanned, nullptr);
    resuming_blocked_scan =
      scan_result.GetResultType() == AsyncResultType::BLOCKED;
    switch (scan_result.GetResultType()) {
      case AsyncResultType::BLOCKED:
        // the reader needs data that is not in memory yet - run the I/O it
        // scheduled and resume. It left partial data in the chunk that the
        // resumed scan completes, so the chunk is not reset
        scan_result.ExecuteTasksSynchronously();
        continue;
      case AsyncResultType::HAVE_MORE_OUTPUT:
        if (scanned.size() == 0) {
          // every row of this chunk was filtered out - there is more to read in
          // this row group
          continue;
        }
        break;
      case AsyncResultType::FINISHED:
        // this row group is done - the next one is claimed above
        lstate.has_row_group = false;
        if (scanned.size() == 0) {
          continue;
        }
        break;
      default:
        throw InternalException(
          "Unexpected result type %s scanning a parquet file",
          magic_enum::enum_name(scan_result.GetResultType()));
    }
    if (gstate.CanRemoveFilterColumns()) {
      output.ReferenceColumns(scanned, gstate.projection_ids);
    }
    return;
  }
}

static void ReadSingleParquetFileLookup(ClientContext& context,
                                        TableFunctionInput& input,
                                        DataChunk& output) {
  auto& gstate =
    downCast<ReadSingleParquetFileGlobalState>(*input.global_state);
  auto& lstate = downCast<ReadSingleParquetFileLocalState>(*input.local_state);
  lstate.state.scan_state.filter_order = input.filter_order;
  auto& reader = *gstate.reader;
  if (!lstate.lookup) {
    std::vector<idx_t> output_to_scan_col(output.ColumnCount());
    absl::c_iota(output_to_scan_col, 0);
    lstate.lookup = std::make_unique<ParquetLookupCursor>(
      context, reader, output.GetTypes(), std::move(output_to_scan_col));
  }
  ParquetLookupRows(context, reader, gstate.state, *lstate.lookup,
                    input.pk_lookups, input.pk_survivors, output);
}

static double ReadSingleParquetFileProgress(
  ClientContext& context, const FunctionData* bind_data,
  const GlobalTableFunctionState* global_state) {
  if (!global_state) {
    return 0;
  }
  auto& gstate = downCast<ReadSingleParquetFileGlobalState>(*global_state);
  if (!gstate.reader) {
    return 0;
  }
  return gstate.reader->GetProgressInFile(context);
}

static std::unique_ptr<NodeStatistics> ReadSingleParquetFileCardinality(
  ClientContext& context, const FunctionData* bind_data) {
  auto& parquet_data = downCast<ReadSingleParquetFileData>(*bind_data);
  if (!parquet_data.cardinality.IsValid()) {
    return nullptr;
  }
  return std::make_unique<NodeStatistics>(parquet_data.cardinality.GetIndex());
}

//! The statistics of a column of this file, read from its metadata
static std::unique_ptr<BaseStatistics> ReadSingleParquetFileStatistics(
  ClientContext& context, const FunctionData* bind_data_p,
  column_t column_index) {
  auto& parquet_data = downCast<ReadSingleParquetFileData>(*bind_data_p);
  if (IsVirtualColumn(column_index)) {
    return ParquetReader::ReadVirtualColumnStatistics(
      parquet_data.options, parquet_data.metadata, column_index);
  }
  if (column_index >= parquet_data.parquet_names.size()) {
    return nullptr;
  }
  return parquet_data.GetMetadataReader(context).ReadStatistics(column_index);
}

//! The row groups read from this file. The counts accumulate, so that a scan
//! over several files reports their sum
static void ReadSingleParquetFileGetMetrics(
  TableFunctionGetMetricsInput& input) {
  if (!input.global_state) {
    return;
  }
  auto& gstate =
    downCast<ReadSingleParquetFileGlobalState>(*input.global_state);
  // the row groups scanned are drained, so each is reported once; the number to
  // scan is the size of this file, which our caller reports as-is
  input.operator_metrics.row_groups_scanned +=
    gstate.state.row_groups_scanned_unreported.exchange(0);
  input.operator_metrics.total_row_groups_to_scan +=
    gstate.state.total_row_groups_to_scan.load();
}

//! The row groups of this file, read from its metadata
static std::vector<PartitionStatistics> ReadSingleParquetFilePartitionStats(
  ClientContext& context, GetPartitionStatsInput& input) {
  std::vector<PartitionStatistics> result;
  auto& parquet_data = downCast<ReadSingleParquetFileData>(*input.bind_data);
  if (!parquet_data.metadata) {
    return result;
  }
  // the row groups carry the statistics of their columns, which lets e.g.
  // min/max be answered from the metadata
  parquet_data.GetMetadataReader(context).GetPartitionStats(result);
  return result;
}

bool ParquetScanFunction::ProjectionExpressionPushdown(
  ClientContext& context, const TableFunctionProjectionExpressionInput& input) {
  const auto function = ExpressionFilter::GetColumnFunction(input.expr);
  if (!function ||
      function->kind != ExpressionFilter::ColumnFunction::Kind::BYTE_LENGTH) {
    return false;
  }
  auto& bind_data = input.get.bind_data->CastNoConst<MultiFileBindData>();
  // Don't do pushdown on custom schema users like Iceberg, or when the schemas
  // of several files are unified
  if (!bind_data.reader_bind.schema.empty() ||
      !bind_data.union_readers.empty()) {
    return false;
  }
  if (!bind_data.initial_reader) {
    return false;
  }
  const auto& column_id = input.get.GetColumnIds()[input.column_index];
  // Pushdown extract columns i.e. SELECT x.y.z have a complex nested type
  // update
  if (column_id.IsPushdownExtract()) {
    return false;
  }
  const idx_t idx = column_id.GetPrimaryIndex();
  // Don't do pushdown of strlen to hive and filename columns
  for (const auto& partition :
       bind_data.reader_bind.hive_partitioning_indexes) {
    if (partition.index == idx) {
      return false;
    }
  }
  if (bind_data.reader_bind.filename_idx.IsValid() &&
      bind_data.reader_bind.filename_idx.GetIndex() == idx) {
    return false;
  }
  auto& reader = downCast<TableFunctionFileReader>(*bind_data.initial_reader);
  if (!reader.bind_data) {
    return false;
  }
  auto& data = downCast<TableFunctionMultiFileData>(*bind_data.bind_data);
  if (data.options.schema_bind_data != reader.bind_data) {
    return false;
  }
  auto& shared = downCast<ReadSingleParquetFileData>(*reader.bind_data);
  if (idx >= shared.parquet_types.size() || idx >= bind_data.types.size() ||
      idx >= reader.types.size()) {
    return false;
  }
  if (function->input->GetReturnType().id() == LogicalTypeId::VARCHAR &&
      shared.options.utf8_validation_option != Utf8Validation::STRICT_UTF8) {
    return false;
  }
  if (!input.get.has_pushed_projection) {
    auto own = std::make_shared<ReadSingleParquetFileData>(shared);
    own->SetBindReader(shared.TakeBindReader());
    data.options.schema_bind_data = own;
    reader.bind_data = std::move(own);
  }

  const LogicalType type = LogicalType::BIGINT;
  const ParquetReaderProjectionExpression expression{
    ParquetReaderProjectionExpressionType::BYTE_LENGTH, type};
  auto& parquet_data = downCast<ReadSingleParquetFileData>(*reader.bind_data);
  parquet_data.AddProjectionExpression(idx, expression,
                                       parquet_data.parquet_types[idx]);
  bind_data.types[idx] = type;
  bind_data.columns[idx].type = type;
  // the reader of the file was bound before the expression was pushed down -
  // update its types
  reader.types[idx] = type;
  if (idx < reader.columns.size()) {
    reader.columns[idx].type = type;
  }
  if (idx < data.options.expected_types.size()) {
    data.options.expected_types[idx] = type;
  }
  return true;
}

const ParquetOptions& ParquetScanFunction::GetFileOptions(
  const FunctionData& file_bind_data) {
  return downCast<ReadSingleParquetFileData>(file_bind_data).options;
}

TableFunction ParquetScanFunction::GetSingleFileFunction() {
  TableFunction read_parquet(
    "read_single_parquet_file",
    FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
    ReadSingleParquetFileFunction, ReadSingleParquetFileBind,
    ReadSingleParquetFileInitGlobal, ReadSingleParquetFileInitLocal);
  read_parquet.table_scan_progress = ReadSingleParquetFileProgress;
  read_parquet.cardinality = ReadSingleParquetFileCardinality;
  read_parquet.statistics = ReadSingleParquetFileStatistics;
  read_parquet.get_virtual_columns = ParquetScanFunction::VirtualColumns;
  read_parquet.get_partition_stats = ReadSingleParquetFilePartitionStats;
  read_parquet.get_metrics = ReadSingleParquetFileGetMetrics;
  read_parquet.projection_pushdown = true;
  read_parquet.late_materialization = true;
  read_parquet.filter_pushdown = true;
  read_parquet.filter_prune = true;
  ParquetScanFunction::AddNamedParameters(read_parquet);
  return read_parquet;
}

TableFunctionMultiFileSettings ParquetScanFunction::GetMultiFileSettings() {
  TableFunctionMultiFileSettings settings;
  settings.glob_input =
    FileGlobInput(FileGlobOptions::FALLBACK_GLOB, "parquet");
  settings.reader_type = "Parquet";
  settings.claim_batch = ReadSingleParquetFileClaimBatch;
  settings.prepare_batch = ReadSingleParquetFilePrepareBatch;
  settings.finish_batch = ReadSingleParquetFileFinishBatch;
  settings.scans_partitions = true;
  settings.supports_read_ahead = ReadSingleParquetFileSupportsReadAhead;
  settings.schedule_io = ReadSingleParquetFileScheduleIO;
  settings.prepare_read_ahead = ReadSingleParquetFilePrepareReadAhead;
  settings.get_file_columns = ReadSingleParquetFileColumns;
  settings.lookup = ReadSingleParquetFileLookup;
  // the order the filters are best applied in is learned while reading, and
  // carries over to the next file
  settings.reuses_local_state = true;
  return settings;
}

}  // namespace duckdb
