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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "iresearch/io/files/file_list.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/csv/read_csv.hpp"
#include "server/formats/csv/reader/error.hpp"
#include "server/formats/csv/rejects_table.hpp"
#include "server/formats/csv/scan.hpp"
#include "server/formats/csv/sniffer/sniffer.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/multi_file/states.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/formats/rows/input.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

//! Bind data of read_single_csv_file - the regular CSV read data plus the
//! single file that is read
struct ReadSingleCSVFileData : public ReadCSVData {
  OpenFileInfo file;
  RejectsTables rejects;
  //! The names/types this file is read with
  std::vector<Identifier> csv_names;
  std::vector<LogicalType> csv_types;
};

struct ReadSingleCSVFileGlobalState : public GlobalTableFunctionState {
 public:
  ReadSingleCSVFileGlobalState(ClientContext& context_p,
                               const ReadSingleCSVFileData& csv_data_p,
                               const TableFunctionInitInput& input)
    : context(context_p),
      csv_data(csv_data_p),
      scan_op(input.op),
      files(TableFunctionFileInitInput::Get(input).files) {}

 public:
  idx_t MaxThreads() const override { return max_threads; }

 public:
  ClientContext& context;
  const ReadSingleCSVFileData& csv_data;
  optional_ptr<const PhysicalOperator> scan_op;
  optional_ptr<const MultiFileList> files;
  std::shared_ptr<CSVFileScan> file_scan;
  std::unique_ptr<CsvScanGlobal> scan;
  mutable absl::Mutex lock;
  bool finished = false;
  idx_t max_threads = 1;
};

struct ReadSingleCSVFileLocalState : public LocalTableFunctionState {
  bool claimed_externally = false;
  bool scanning = false;
  idx_t range = 0;
  std::unique_ptr<CsvScan> scan;
};

static void VerifyColumnOptions(const CSVReaderOptions& options,
                                std::span<const Identifier> schema) {
  CopyColumnMask(options.force_not_null_columns, schema, "force_not_null",
                 CopyDialectKind::DUCKDB_CSV);
  CopyColumnMask(options.force_null_columns, schema, "force_null",
                 CopyDialectKind::DUCKDB_CSV);
}

static void ApplyColumnOption(const CopyColumns& columns,
                              const Identifier& option,
                              std::span<const Identifier> names,
                              std::vector<bool>& flags) {
  auto mask =
    CopyColumnMask(columns, names, option, CopyDialectKind::DUCKDB_CSV, false);
  if (!mask.empty()) {
    flags = std::move(mask);
  }
}

static void ReplaceNullTypes(std::span<LogicalType> types) {
  for (auto& type : types) {
    if (type.id() == LogicalTypeId::SQLNULL) {
      type = LogicalType::VARCHAR;
    }
  }
}

static void ApplyColumnOptions(CSVReaderOptions& options,
                               std::span<const Identifier> names) {
  ApplyColumnOption(options.force_not_null_columns, "force_not_null", names,
                    options.force_not_null);
  ApplyColumnOption(options.force_null_columns, "force_null", names,
                    options.force_null);
}

//! Sniff this file - the dialect that is detected is stored in the options of
//! the bind data. When a schema is given the sniffed schema is reconciled with
//! it, and files whose schema does not match it are reported
static void SniffCSVFile(ClientContext& context, ReadSingleCSVFileData& result,
                         const CSVSchema& file_schema,
                         const MultiFileOptions& file_options,
                         std::vector<LogicalType>& return_types,
                         std::vector<Identifier>& names) {
  auto& options = result.options;
  result.buffer_manager =
    CSVBufferManager::Open(context, options, result.file, false);
  if (file_schema.Empty()) {
    // the columns of this file are fixed - only its dialect is sniffed
    CSVSniffer sniffer(options, file_options, result.buffer_manager);
    sniffer.SniffCSV();
    return;
  }
  if (result.buffer_manager->file_handle->FileSize() == 0) {
    // an empty file has no dialect for us to reconcile with the schema of the
    // scan
    return;
  }
  CSVSniffer sniffer(options, file_options, result.buffer_manager, false);
  auto sniff_result = sniffer.AdaptiveSniff(file_schema);
  names = std::move(sniff_result.names);
  return_types = std::move(sniff_result.return_types);
}

static void SniffOwnSchema(ClientContext& context,
                           ReadSingleCSVFileData& result,
                           const MultiFileOptions& file_options,
                           std::vector<LogicalType>& return_types,
                           std::vector<Identifier>& names) {
  auto& options = result.options;
  result.buffer_manager =
    CSVBufferManager::Open(context, options, result.file, false);
  CSVSniffer sniffer(options, file_options, result.buffer_manager);
  auto sniffed = sniffer.SniffCSV();
  names = std::move(sniffed.names);
  return_types = std::move(sniffed.return_types);
  const auto& dialect = options.dialect_options;
  const idx_t rows_read =
    sniffer.LinesSniffed() -
    (dialect.skip_rows.GetValue() + dialect.header.GetValue());
  result.csv_schema =
    CSVSchema(names, return_types, result.file.path, rows_read,
              result.buffer_manager->GetBuffer(0)->actual_size == 0);
}

static void ApplyCopyRules(CSVReaderOptions& options,
                           std::shared_ptr<const CopyFromRules> rules) {
  const auto& copy = rules->options;
  const bool text = copy.format == CopyFormat::TEXT;
  auto& marks = options.dialect_options.state_machine_options;
  options.auto_detect = copy.detect;
  options.allow_quoted_nulls = false;
  options.escape_sequences = text;
  options.rendering = copy.rendering;
  options.log_verbosity = CopyLogVerbosity::DEFAULT;
  options.null_str = copy.nulls;
  for (const auto& option : copy.given) {
    options.ApplyOption(option, {});
  }
  if (text) {
    marks.quote.Set('\0');
    marks.escape.Set('\\');
  }
  if (!copy.detect) {
    marks.delimiter = copy.delimiter;
    if (!text) {
      marks.escape = copy.escape;
    }
  }
  if (!options.Given(CopyOptionId::QUOTING)) {
    options.postgres_quoting =
      !text && !copy.detect && marks.strict_mode.GetValue();
  }
  if (options.PostgresRows() && !options.Given(CopyOptionId::NEW_LINE)) {
    marks.new_line = NewLineIdentifier::SINGLE_N;
  }
  options.user_defined_parameters = rules->arguments;
  options.copy = std::move(rules);
}

static std::unique_ptr<FunctionData> ReadSingleCSVFileBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto& file_input = TableFunctionFileBindInput::Get(input);
  auto result = std::make_unique<ReadSingleCSVFileData>();
  auto& options = result->options;
  optional_ptr<const ReadSingleCSVFileData> schema_source;
  if (file_input.HasExpectedSchema() && file_input.expected_bind_data) {
    // the schema of the scan was determined on (other) files of this scan -
    // start from the options it was determined with, so that this file is read
    // with the same dialect
    schema_source =
      downCast<ReadSingleCSVFileData>(*file_input.expected_bind_data);
    options = schema_source->options;
    options.force_not_null.clear();
  } else {
    for (auto& kv : input.named_parameters) {
      options.ParseOption(context, kv.first, kv.second);
    }
    if (file_input.copy_rules) {
      ApplyCopyRules(options, file_input.copy_rules);
    }
  }
  result->file = TableFunctionFileBindInput::GetFile(context, input);

  // the options of the scan this file is part of steer the sniffer
  MultiFileOptions file_options;
  if (file_input.multi_file_options) {
    file_options = *file_input.multi_file_options;
  }

  //! Whether the options that name columns are verified against the columns of
  //! this file, which is the schema of the scan only when this file is the
  //! whole scan
  bool verify_against_file = false;
  if (file_input.HasExpectedSchema()) {
    if (schema_source) {
      names = *file_input.expected_names;
      return_types = *file_input.expected_types;
    } else {
      // the columns are known but the dialect of this file is not - this is the
      // case for COPY, which takes its columns from the target table
      options.name_list = *file_input.expected_names;
      options.sql_type_list = *file_input.expected_types;
      options.columns_set = true;
      options.sql_types_per_column.clear();
      for (idx_t i = 0; i < options.name_list.size(); i++) {
        options.sql_types_per_column[options.name_list[i]] = i;
      }
      names = options.name_list;
      return_types = options.sql_type_list;
    }
  }
  options.file_path = result->file.path;
  // when several files are read, options like "names" describe the scan and not
  // this file - the sniffer is then lenient about a file whose columns do not
  // line up with them exactly
  options.multi_file_reader = file_input.multi_file_scan;
  options.Verify(file_options);
  if (schema_source) {
    result->rejects = schema_source->rejects;
  } else if (options.store_rejects.GetValue()) {
    result->rejects = RejectedFiles::Of(context).Tables(
      context, options.rejects_scan_name.GetValue(),
      options.rejects_table_name.GetValue());
  }

  // when the schema of the scan is known upfront the options are verified
  // against it before this file is sniffed, so that an option that does not
  // match it is reported before any error in the file itself
  if (file_input.HasExpectedSchema()) {
    VerifyColumnOptions(options, *file_input.expected_names);
  } else if (!file_input.multi_file_scan) {
    // this file is the whole scan, so its own columns are the schema the
    // options are verified against
    verify_against_file = true;
  }
  if (schema_source) {
    // the schema of this file must be reconcilable with the schema of the scan
    result->csv_schema = schema_source->csv_schema;
    if (options.auto_detect) {
      SniffCSVFile(context, *result, result->csv_schema, file_options,
                   return_types, names);
    }
  } else if (file_input.HasExpectedSchema()) {
    if (options.auto_detect) {
      SniffCSVFile(context, *result, CSVSchema(), file_options, return_types,
                   names);
    }
  } else if (options.auto_detect || file_options.union_by_name) {
    optional_ptr<const ReadSingleCSVFileData> sniffed;
    if (file_input.file_bind_data) {
      sniffed = downCast<ReadSingleCSVFileData>(*file_input.file_bind_data);
    }
    if (sniffed && sniffed->file.path == result->file.path) {
      options = sniffed->options;
      result->csv_schema = sniffed->csv_schema;
      names = sniffed->csv_names;
      return_types = sniffed->csv_types;
    } else {
      // a column without any value is kept as SQLNULL here, so the other files
      // can still determine its type
      SniffOwnSchema(context, *result, file_options, return_types, names);
    }
  } else {
    if (!options.columns_set) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("read_csv requires columns to be specified through the "
                "'columns' option. Use read_csv_auto or set read_csv(..., "
                "AUTO_DETECT=TRUE) to automatically guess columns."));
    }
    names = options.name_list;
    return_types = options.sql_type_list;
  }
  if (return_types.size() != names.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("read_csv: mismatch between the number of column names (",
              names.size(), ") and column types (", return_types.size(), ")"));
  }
  options.dialect_options.num_cols = names.size();
  if (options.escape_sequences) {
    const auto& marks = options.dialect_options.state_machine_options;
    if (marks.quote.GetValue() != '\0' || marks.escape.GetValue() != '\\') {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("read_csv: escape_sequences reads PostgreSQL "
                              "text and needs quote := '' and escape := "
                              "'\\'"));
    }
  }
  if (options.header_match && !options.copy && options.name_list.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("read_csv: header := 'match' compares the first "
                            "line with names or columns, give one of them"));
  }

  if (verify_against_file) {
    VerifyColumnOptions(options, names);
  }
  ApplyColumnOptions(options, names);
  if (!file_options.union_by_name) {
    ReplaceNullTypes(return_types);
  }
  result->Finalize();
  result->csv_names = names;
  result->csv_types = return_types;
  return std::move(result);
}

//! Combine the schemas of several CSV files the way the multi-file sniffer does
//! - the resulting CSV schema is handed to the bind of every file, whose
//! dialect is then sniffed and reconciled with it
static std::unique_ptr<FunctionData> ReadSingleCSVFileCombineSchema(
  ClientContext& context, TableFunctionCombineSchemaInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  if (input.union_by_name) {
    // the columns of the files were unified by name - the options that name
    // columns apply to the result of that
    auto& options =
      downCast<ReadSingleCSVFileData>(input.bind_data[0].get()).options;
    VerifyColumnOptions(options, names);
    if (!options.sql_types_per_column.empty()) {
      const auto exception =
        CSVError::ColumnTypesError(options.sql_types_per_column, names);
      if (!exception.error_message.empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                        ERR_MSG(exception.error_message));
      }
      const auto types = options.TypesByName(names);
      for (idx_t i = 0; i < names.size(); i++) {
        if (types[i].IsValid()) {
          return_types[i] = options.sql_type_list[types[i].GetIndex()];
        }
      }
    }
    ReplaceNullTypes(return_types);
    // the files have different columns - every file is read the way it was
    // bound
    return nullptr;
  }
  auto& first = downCast<ReadSingleCSVFileData>(input.bind_data[0].get());
  if (!first.options.auto_detect) {
    VerifyColumnOptions(first.options, names);
    auto result = std::make_unique<ReadSingleCSVFileData>();
    result->options = first.options;
    result->rejects = first.rejects;
    result->buffer_manager = first.buffer_manager;
    result->csv_names = names;
    result->csv_types = return_types;
    result->Finalize();
    return std::move(result);
  }
  optional_ptr<const ReadSingleCSVFileData> first_with_data;
  CSVSchema best_schema;
  for (auto& bind_data : input.bind_data) {
    auto& csv_data = downCast<ReadSingleCSVFileData>(bind_data.get());
    const auto& schema = csv_data.csv_schema;
    if (schema.Empty()) {
      // the schema of this file was not sniffed - fall back to combining the
      // types
      return nullptr;
    }
    if (schema.IsEmptyFile() && input.bind_data.size() > 1) {
      // a file without any data contributes no columns to the schema of the
      // scan
      continue;
    }
    if (!first_with_data) {
      first_with_data = csv_data;
    }
    if (best_schema.Empty() || best_schema.GetRowsRead() == 0) {
      // a schema is better than no schema, and any schema beats one without
      // data rows
      best_schema = schema;
    } else if (schema.GetRowsRead() != 0) {
      best_schema.MergeSchemas(schema, first.options.null_padding);
    }
  }
  if (best_schema.Empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("No columns found in CSV files. Provide the columns option or "
              "ensure at least one file contains a header or data row."));
  }
  best_schema.ReplaceNullWithVarchar();
  names = best_schema.GetNames();
  return_types = best_schema.GetTypes();
  VerifyColumnOptions(first.options, names);

  auto result = std::make_unique<ReadSingleCSVFileData>();
  // the options that were sniffed on the first file with data are the starting
  // point for every file of the scan. The columns are not set on them - they
  // are carried by the CSV schema, which each file is reconciled with
  result->options = first_with_data->options;
  for (auto& [type, format] : result->options.dialect_options.date_format) {
    for (auto& bind_data : input.bind_data) {
      auto& csv_data = downCast<ReadSingleCSVFileData>(bind_data.get());
      if (absl::c_linear_search(csv_data.csv_types, LogicalType(type))) {
        format = csv_data.options.dialect_options.date_format.at(type);
        break;
      }
    }
  }
  result->rejects = first.rejects;
  result->options.dialect_options.num_cols = names.size();
  // the buffer manager of the first file is kept, like the multi-file sniffer
  // does - it tells the scan whether the files can be read ahead, and the first
  // file does not need to be opened again
  result->buffer_manager = first.buffer_manager;
  result->csv_schema = std::move(best_schema);
  result->csv_names = names;
  result->csv_types = return_types;
  result->Finalize();
  return std::move(result);
}

static std::unique_ptr<GlobalTableFunctionState> ReadSingleCSVFileInitGlobal(
  ClientContext& context, TableFunctionInitInput& input) {
  auto& file_input = TableFunctionFileInitInput::Get(input);
  auto& csv_data = input.bind_data->CastNoConst<ReadSingleCSVFileData>();

  auto result =
    std::make_unique<ReadSingleCSVFileGlobalState>(context, csv_data, input);

  // this file was sniffed during binding, so its dialect and columns are known
  auto options = csv_data.options;
  options.auto_detect = false;
  const auto many =
    std::max<idx_t>(TaskScheduler::QueryThreads(context) * 2, 1);
  const bool many_files =
    result->files && result->files->GetFileCount(many + 1).count > many;
  result->file_scan = std::make_shared<CSVFileScan>(
    context, csv_data.file, std::move(options), csv_data.csv_names,
    csv_data.csv_types, many_files || !csv_data.options.parallel,
    csv_data.buffer_manager);

  // perform projection pushdown - the scanner emits the columns in the order
  // they are requested
  auto& file_scan = *result->file_scan;
  for (auto& column_index : input.column_indexes) {
    const auto col_id = column_index.GetPrimaryIndex();
    const auto virtual_column_id = file_input.VirtualColumn(col_id);
    if (virtual_column_id ==
        MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
      file_scan.column_ids.push_back(MultiFileLocalColumnId(col_id));
      file_scan.AddVirtualColumn(virtual_column_id);
      continue;
    }
    if (virtual_column_id != DConstants::INVALID_INDEX) {
      continue;
    }
    file_scan.column_ids.push_back(MultiFileLocalColumnId(col_id));
  }
  // the index of this file in the scan it is part of - it identifies the file
  // in the rejects tables
  file_scan.file_list_idx =
    file_input.file_index.IsValid() ? file_input.file_index.GetIndex() : 0;
  if (file_input.cast_map) {
    // our caller needs some columns as a different type than this file has them
    // - the scanner converts to those types while parsing, so that
    // "ignore_errors" applies to the conversions that fail
    for (auto& entry : *file_input.cast_map) {
      file_scan.cast_map[entry.first] = entry.second;
    }
  }
  file_scan.InitializeFileNamesTypes();
  result->scan =
    std::make_unique<CsvScanGlobal>(context, file_scan, input.filters);
  result->max_threads = result->scan->MaxThreads();
  return std::move(result);
}

static std::unique_ptr<LocalTableFunctionState> ReadSingleCSVFileInitLocal(
  ExecutionContext& context, TableFunctionInitInput& input,
  GlobalTableFunctionState* global_state) {
  auto result = std::make_unique<ReadSingleCSVFileLocalState>();
  auto& gstate = downCast<ReadSingleCSVFileGlobalState>(*global_state);
  if (gstate.scan) {
    result->scan = std::make_unique<CsvScan>(*gstate.scan);
  }
  return std::move(result);
}

static void StoreRejected(ReadSingleCSVFileGlobalState& gstate,
                          CSVFileScan& file) {
  const auto& data = gstate.csv_data;
  if (!data.options.store_rejects.GetValue()) {
    return;
  }
  auto& context = gstate.context;
  const auto scan = sdb::ConnectionContext::Get(context).CurrentQueryNumber();
  const auto files = gstate.files ? gstate.files->GetTotalFileCount() : 1;
  const auto number =
    RejectedFiles::Of(context).FirstNumber(scan, gstate.scan_op.get(), files) +
    file.GetFileIndex();
  const auto rows = file.error_handler->Rejected(data.options.rejects_limit);
  if (!rows.empty()) {
    StoreRejects(context, data.rejects, rows, data.csv_names, file, scan,
                 number);
  }
}

static void NoticeSkippedRows(ClientContext& context,
                              const CSVReaderOptions& options,
                              CSVErrorHandler& handler) {
  const auto verbosity = options.log_verbosity;
  if (verbosity == CopyLogVerbosity::SILENT || !options.SkipsRows()) {
    return;
  }
  const auto notice = [&](std::string_view message) {
    context.WarnUser(message, ERRCODE_SUCCESSFUL_COMPLETION);
  };
  const auto rows = handler.Skipped();
  if (verbosity == CopyLogVerbosity::VERBOSE) {
    for (auto& row : rows) {
      notice(row);
    }
  }
  if (!rows.empty()) {
    notice(absl::StrCat(rows.size(),
                        rows.size() == 1 ? " row was" : " rows were",
                        " skipped due to ", handler.SkipReason()));
  }
}

static void FinishFile(ReadSingleCSVFileGlobalState& gstate) {
  absl::MutexLock guard(gstate.lock);
  if (gstate.finished) {
    return;
  }
  gstate.finished = true;
  auto& file = *gstate.file_scan;
  file.Finish();
  file.error_handler->ErrorIfAny();
  NoticeSkippedRows(gstate.context, gstate.csv_data.options,
                    *file.error_handler);
  StoreRejected(gstate, file);
}

static bool ClaimNextPart(ReadSingleCSVFileGlobalState& gstate,
                          ReadSingleCSVFileLocalState& lstate) {
  if (!lstate.scan && gstate.scan->ranges->Intake()) {
    lstate.scan = std::make_unique<CsvScan>(*gstate.scan);
  }
  if (!gstate.scan->Claim(lstate.range)) {
    if (gstate.scan->AllFinished()) {
      FinishFile(gstate);
      SDB_PARK_ONCE_ON_FAILURE("pause_csv_scan_finished");
    }
    return false;
  }
  if (!lstate.scan) {
    lstate.scan = std::make_unique<CsvScan>(*gstate.scan);
  }
  lstate.scan->Start(lstate.range);
  lstate.scanning = true;
  return true;
}

static bool ReadSingleCSVFileClaimBatch(ClientContext& context,
                                        TableFunctionInput& input) {
  auto& gstate = downCast<ReadSingleCSVFileGlobalState>(*input.global_state);
  auto& lstate = downCast<ReadSingleCSVFileLocalState>(*input.local_state);
  lstate.claimed_externally = true;
  return ClaimNextPart(gstate, lstate);
}

static bool ReadSingleCSVFileSupportsRandomAccess(
  optional_ptr<const FunctionData> bind_data) {
  if (!bind_data) {
    return false;
  }
  auto& csv_data = downCast<ReadSingleCSVFileData>(*bind_data);
  return csv_data.buffer_manager && csv_data.buffer_manager->file_handle &&
         csv_data.buffer_manager->file_handle->HasKnownBufferRanges();
}

static bool ReadSingleCSVFileSupportsLookup(
  optional_ptr<const FunctionData> bind_data) {
  return ReadSingleCSVFileSupportsRandomAccess(bind_data) &&
         !downCast<ReadSingleCSVFileData>(*bind_data).options.SkipsRows();
}

static void ReadSingleCSVFileFunction(ClientContext& context,
                                      TableFunctionInput& input,
                                      DataChunk& output) {
  auto& gstate = downCast<ReadSingleCSVFileGlobalState>(*input.global_state);
  auto& lstate = downCast<ReadSingleCSVFileLocalState>(*input.local_state);
  while (true) {
    if (!lstate.scanning) {
      if (lstate.claimed_externally) {
        return;
      }
      if (!ClaimNextPart(gstate, lstate)) {
        return;
      }
    }
    if (lstate.scan->Park(input)) {
      return;
    }
    lstate.scan->UseFilterOrder(input.filter_order);
    const bool file_done =
      lstate.scan->Scan(output, STANDARD_VECTOR_SIZE, input);
    if (output.size() != 0 ||
        input.async_result.GetResultType() == AsyncResultType::BLOCKED) {
      return;
    }
    lstate.scanning = false;
    if (file_done) {
      FinishFile(gstate);
    }
  }
}

static double ReadSingleCSVFileProgress(
  ClientContext& context, const FunctionData* bind_data,
  const GlobalTableFunctionState* global_state) {
  if (!global_state) {
    return 0;
  }
  auto& gstate = downCast<ReadSingleCSVFileGlobalState>(*global_state);
  // the buffers of the file are released when the last part of it is handed out
  // - hold the lock so we do not read them while that happens
  absl::MutexLock guard(gstate.lock);
  if (!gstate.file_scan) {
    return 0;
  }
  return gstate.file_scan->GetProgressInFile(context);
}

static std::unique_ptr<NodeStatistics> ReadSingleCSVFileCardinality(
  ClientContext& context, const FunctionData* bind_data) {
  auto& csv_data = downCast<ReadSingleCSVFileData>(*bind_data);
  // determined through the scientific method as the average amount of rows in a
  // CSV file
  if (csv_data.buffer_manager && csv_data.buffer_manager->file_handle) {
    return EstimateRows(csv_data.buffer_manager->file_handle->FileSize(),
                        csv_data.csv_types.size() * 5);
  }
  return std::make_unique<NodeStatistics>(42);
}

static void ReadSingleCSVFileLookup(ClientContext& context,
                                    TableFunctionInput& input,
                                    DataChunk& output) {
  auto& gstate = downCast<ReadSingleCSVFileGlobalState>(*input.global_state);
  auto& lstate = downCast<ReadSingleCSVFileLocalState>(*input.local_state);
  if (!lstate.scan) {
    lstate.scan = std::make_unique<CsvScan>(*gstate.scan);
  }
  lstate.scan->UseFilterOrder(input.filter_order);
  lstate.scan->Lookup(input.pk_lookups, input.pk_survivors, output);
}

static bool ReadSingleCSVFilePushdownExpression(ClientContext&,
                                                const LogicalGet&,
                                                Expression& expr) {
  return CsvScan::EvaluatesOnFieldBytes(expr);
}

TableFunction ReadCSVTableFunction::GetSingleFileFunction() {
  TableFunction read_csv(
    "read_single_csv_file",
    FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
    ReadSingleCSVFileFunction, ReadSingleCSVFileBind,
    ReadSingleCSVFileInitGlobal, ReadSingleCSVFileInitLocal);
  read_csv.get_virtual_columns = MultiFileReader::FileRowNumberColumns;
  read_csv.table_scan_progress = ReadSingleCSVFileProgress;
  read_csv.cardinality = ReadSingleCSVFileCardinality;
  read_csv.projection_pushdown = true;
  read_csv.filter_pushdown = true;
  read_csv.filter_prune = true;
  read_csv.pushdown_expression = ReadSingleCSVFilePushdownExpression;
  ReadCSVAddNamedParameters(read_csv);
  return read_csv;
}

TableFunction ReadCSVTableFunction::GetMultiFileFunction(Identifier name) {
  // the multi-file CSV reader is the single-file CSV reader wrapped into a
  // multi-file function
  TableFunctionMultiFileSettings settings;
  settings.glob_input = FileGlobInput(FileGlobOptions::FALLBACK_GLOB, "csv");
  settings.reader_type = "CSV";
  // like read_csv, the schema is determined by combining the schemas of up to
  // "files_to_sniff" files
  settings.maximum_sample_files = 10;
  settings.sample_files_parameter = "files_to_sniff";
  // the schemas of the sampled files are reconciled with one another - every
  // file must have every column
  settings.sampled_schema_is_union = false;
  settings.combine_schema = ReadSingleCSVFileCombineSchema;
  settings.claim_batch = ReadSingleCSVFileClaimBatch;
  settings.lookup = ReadSingleCSVFileLookup;
  settings.supports_lookup = ReadSingleCSVFileSupportsLookup;
  settings.row_storage = true;
  settings.row_id_names = {"file_index", "file_offset"};
  // the scanner converts to the types the scan asks for while parsing, rather
  // than casting its output
  settings.supports_cast_map = true;
  return TableFunctionMultiFileWrapper::CreateFunction(
    GetSingleFileFunction(), std::move(name), std::move(settings));
}

}  // namespace duckdb
