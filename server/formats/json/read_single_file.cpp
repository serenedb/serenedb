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
#include <absl/strings/ascii.h>
#include <absl/synchronization/mutex.h>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/files/file_list.hpp"
#include "iresearch/io/files/virtual_file_system.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/path.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/json/engine.hpp"
#include "server/formats/json/scan.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/multi_file/states.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/function/scalar/json/functions.hpp"
#include "server/function/scalar/json/structure.hpp"
#include "server/function/scalar/json/transform.hpp"

namespace duckdb {

struct ReadSingleJSONFileData : public JSONScanData {
  OpenFileInfo file;
  std::vector<LogicalType> types;
  JSONReaderOptions parsed_options;
  idx_t file_size = 0;
  bool seekable = false;

  std::shared_ptr<JsonSource> TakeBindSource() const {
    absl::MutexLock guard(bind_source_lock);
    return std::move(bind_source);
  }

  void SetBindSource(std::shared_ptr<JsonSource> source,
                     bool schema_only = false) {
    absl::MutexLock guard(bind_source_lock);
    seekable = !source->Stream();
    file_size = source->FileSize();
    if (!schema_only || !source->CanReopen()) {
      bind_source = std::move(source);
    }
  }

 private:
  mutable absl::Mutex bind_source_lock;
  mutable std::shared_ptr<JsonSource> bind_source;
};

struct ReadSingleJSONFileGlobalState : public GlobalTableFunctionState {
 public:
  idx_t MaxThreads() const override { return global->MaxThreads(); }

 public:
  std::unique_ptr<JsonScanGlobal> global;
  std::vector<column_t> projection_ids;
  std::vector<LogicalType> scanned_types;
};

struct ReadSingleJSONFileLocalState : public LocalTableFunctionState {
 public:
  ReadSingleJSONFileLocalState(ClientContext& context, JsonScanGlobal& global,
                               std::span<const LogicalType> scanned_types)
    : scan(global) {
    if (!scanned_types.empty()) {
      all_columns.Initialize(BufferAllocator::Get(context), scanned_types);
    }
  }

 public:
  JsonScan scan;
  DataChunk all_columns;
  bool claimed_externally = false;
};

static std::unique_ptr<FunctionData> ReadSingleJSONFileBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto& file_input = TableFunctionFileBindInput::Get(input);
  auto result = std::make_unique<ReadSingleJSONFileData>();
  result->file = TableFunctionFileBindInput::GetFile(context, input, true);
  auto& options = result->options;
  const bool scan_bound = file_input.expected_bind_data;
  D_ASSERT(!scan_bound || file_input.HasExpectedSchema());
  if (scan_bound) {
    options = downCast<ReadSingleJSONFileData>(*file_input.expected_bind_data)
                .parsed_options;
  } else {
    if (input.info) {
      auto& scan_info = downCast<JSONScanInfo>(*input.info);
      options.type = scan_info.type;
      options.format = scan_info.format;
      options.record_type = scan_info.record_type;
      options.auto_detect = scan_info.auto_detect;
      if (scan_info.type == JSONScanType::READ_JSON_OBJECTS) {
        // read_json_objects always emits a single JSON column called "json"
        options.sql_type_list.push_back(LogicalType::JSON());
        options.name_list.emplace_back("json");
      }
    }
    for (auto& kv : input.named_parameters) {
      if (IsReadCompressionOption(kv.first, true)) {
        continue;
      }
      if (JSONScan::ParseOption(context, kv.first, kv.second, options)) {
        continue;
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unimplemented option ",
                              SQLQuotedIdentifier::ToString(kv.first)));
    }
    if (options.auto_detect_specified && !options.auto_detect &&
        !options.format_specified) {
      // auto-detection was explicitly turned off - we do not detect the format
      // either
      options.format = JSONFormat::NEWLINE_DELIMITED;
    }
  }
  result->parsed_options = options;
  if (scan_bound) {
    // the schema of the scan was already determined - read this file exactly
    // the way it was determined, so that every file of the scan produces the
    // same columns from the same JSON keys
    auto& source =
      downCast<ReadSingleJSONFileData>(*file_input.expected_bind_data);

    result->options.record_type = source.options.record_type;
    result->options.geojson = source.options.geojson;
    result->options.auto_detect = false;
    result->options.name_list = *file_input.expected_names;
    result->options.sql_type_list = *file_input.expected_types;
    result->key_names = source.key_names;
    result->names_differ_only_in_case = source.names_differ_only_in_case;
    result->feature_columns = source.feature_columns;
    // the date/timestamp formats that auto-detection settled on are part of how
    // the scan is read
    result->date_format_map = source.date_format_map;
    JSONScan::FinalizeBind(*result, result->options.name_list);
    names = result->options.name_list;
    return_types = result->options.sql_type_list;
    result->types = return_types;
    auto bound_source =
      file_input.file_bind_data
        ? downCast<ReadSingleJSONFileData>(*file_input.file_bind_data)
            .TakeBindSource()
        : nullptr;
    result->SetBindSource(
      bound_source ? std::move(bound_source)
                   : std::make_shared<JsonSource>(context, result->file));
    return std::move(result);
  }
  if (file_input.HasExpectedSchema()) {
    // the schema is known but not how it was determined (COPY takes its columns
    // from the target table) - read this file using those columns
    options.name_list = *file_input.expected_names;
    options.sql_type_list = *file_input.expected_types;
  }

  // keep the detected structure around - it is used to combine the schema of
  // this file with that of other files when this function is wrapped into a
  // multi-file function. This is only needed when the columns are not known
  result->keep_structure = options.name_list.empty();
  result->has_unseen_files =
    file_input.multi_file_scan && !file_input.multi_file_options->union_by_name;

  SimpleMultiFileList file_list(std::vector<OpenFileInfo>{result->file});
  std::vector<std::shared_ptr<JsonSource>> sampled_sources;
  JSONScan::BindSchema(context, *result, file_list, sampled_sources,
                       return_types, names);
  JSONScan::FinalizeBind(*result, names);
  result->types = return_types;
  if (!sampled_sources.empty() && sampled_sources[0]) {
    result->SetBindSource(std::move(sampled_sources[0]),
                          file_input.schema_only);
  } else {
    const auto& file = result->file;
    auto& fs = FileSystem::GetFileSystem(context);
    result->seekable =
      !CompressionCandidate(fs, file.path, file.ReadCompression(), context) &&
      (FileSystem::IsRemoteFile(file.path) || !fs.IsPipe(file.path));
  }
  return std::move(result);
}

static std::unique_ptr<GlobalTableFunctionState> ReadSingleJSONFileInitGlobal(
  ClientContext& context, TableFunctionInitInput& input) {
  auto& json_data = downCast<ReadSingleJSONFileData>(*input.bind_data);
  auto result = std::make_unique<ReadSingleJSONFileGlobalState>();
  JsonScanColumns gstate;
  gstate.transform_options = json_data.transform_options;

  auto& file_input = TableFunctionFileInitInput::Get(input);
  for (idx_t col_idx = 0; col_idx < input.column_indexes.size(); col_idx++) {
    auto& column_index = input.column_indexes[col_idx];
    const auto col_id = column_index.GetPrimaryIndex();
    const auto virtual_column_id = file_input.VirtualColumn(col_id);
    if (virtual_column_id != DConstants::INVALID_INDEX) {
      if (virtual_column_id ==
          MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
        gstate.file_row_number = col_idx;
      }
      continue;
    }
    gstate.names.push_back(json_data.key_names[col_id]);
    gstate.types.push_back(json_data.types[col_id]);
    gstate.column_ids.push_back(col_idx);
    gstate.column_indices.push_back(column_index);
    if (!json_data.feature_columns.empty()) {
      gstate.feature_columns.push_back(json_data.feature_columns[col_id]);
    }
  }
  if (gstate.names.size() < json_data.key_names.size()) {
    gstate.transform_options.error_unknown_key = false;
  }
  if (input.CanRemoveFilterColumns()) {
    result->projection_ids.assign(input.projection_ids.begin(),
                                  input.projection_ids.end());
    for (auto& column_index : input.column_indexes) {
      const auto col_id = column_index.GetPrimaryIndex();
      if (col_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
        result->scanned_types.emplace_back(LogicalType::BIGINT);
      } else if (IsVirtualColumn(col_id)) {
        result->scanned_types.emplace_back(LogicalType::BOOLEAN);
      } else {
        result->scanned_types.push_back(json_data.types[col_id]);
      }
    }
  }
  gstate.filter_set = input.filters.get();
  if (input.filters) {
    irs::containers::ReserveMore(gstate.filters, input.filters->FilterCount());
    for (auto& entry : *input.filters) {
      JsonScanFilter filter{entry.GetIndex(), optional_idx(), entry.Filter()};
      for (idx_t i = 0; i < gstate.column_ids.size(); i++) {
        if (gstate.column_ids[i] == filter.output_column) {
          filter.name = i;
        }
      }
      gstate.filters.push_back(filter);
    }
  }
  auto source = json_data.TakeBindSource();
  if (!source) {
    source = std::make_shared<JsonSource>(context, json_data.file);
  }
  const bool parallel = TaskScheduler::QueryThreads(context) > 1;
  result->global = std::make_unique<JsonScanGlobal>(
    context, json_data, source, std::move(gstate), parallel);
  source->ReadInOrder();
  return std::move(result);
}

static std::unique_ptr<LocalTableFunctionState> ReadSingleJSONFileInitLocal(
  ExecutionContext& context, TableFunctionInitInput& input,
  GlobalTableFunctionState* global_state) {
  auto& gstate = downCast<ReadSingleJSONFileGlobalState>(*global_state);
  return std::make_unique<ReadSingleJSONFileLocalState>(
    context.client, *gstate.global, gstate.scanned_types);
}

static bool ReadSingleJSONFileClaimBatch(ClientContext& context,
                                         TableFunctionInput& input) {
  auto& lstate = downCast<ReadSingleJSONFileLocalState>(*input.local_state);
  lstate.claimed_externally = true;
  return lstate.scan.Claim();
}

static void ReadSingleJSONFileFinishBatch(ClientContext& context,
                                          TableFunctionInput& input) {
  auto& lstate = downCast<ReadSingleJSONFileLocalState>(*input.local_state);
  lstate.scan.Release();
}

static void ReadSingleJSONFileFunction(ClientContext& context,
                                       TableFunctionInput& input,
                                       DataChunk& output) {
  auto& gstate = downCast<ReadSingleJSONFileGlobalState>(*input.global_state);
  auto& lstate = downCast<ReadSingleJSONFileLocalState>(*input.local_state);
  const bool projected = !gstate.projection_ids.empty();
  auto& target = projected ? lstate.all_columns : output;
  while (true) {
    if (!lstate.scan.Claimed()) {
      if (lstate.claimed_externally || !lstate.scan.Claim()) {
        return;
      }
    }
    if (projected) {
      target.Reset();
    }
    if (lstate.scan.Park(input)) {
      return;
    }
    lstate.scan.UseFilterOrder(input.filter_order);
    if (lstate.scan.Scan(target, input) != 0) {
      if (projected) {
        output.ReferenceColumns(target, gstate.projection_ids);
      }
      return;
    }
    if (input.async_result.GetResultType() == AsyncResultType::BLOCKED) {
      return;
    }
    lstate.scan.Release();
  }
}

//! Combine the schemas of several JSON files by merging the structures that
//! were detected for them - this gives the same schema as running the
//! auto-detection over all of the files at once
static std::unique_ptr<FunctionData> ReadSingleJSONFileCombineSchema(
  ClientContext& context, TableFunctionCombineSchemaInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto& first = downCast<ReadSingleJSONFileData>(input.bind_data[0].get());
  const bool seekable = absl::c_all_of(input.bind_data, [](const auto& entry) {
    return downCast<ReadSingleJSONFileData>(entry.get()).seekable;
  });
  if (!first.structure) {
    D_ASSERT(!first.parsed_options.name_list.empty());
    auto result = std::make_unique<ReadSingleJSONFileData>();
    result->options = first.options;
    result->seekable = seekable;
    result->parsed_options = first.parsed_options;
    result->key_names = first.key_names;
    result->names_differ_only_in_case = first.names_differ_only_in_case;
    result->feature_columns = first.feature_columns;
    result->date_format_map = first.date_format_map;
    JSONScan::FinalizeBind(*result, names);
    result->types = return_types;
    return std::move(result);
  }
  const auto merged = std::make_shared<JSONStructureNode>();
  bool saw_every_record = input.has_every_file;
  optional_ptr<const ReadSingleJSONFileData> first_file;
  for (auto& bind_data : input.bind_data) {
    auto& json_data = downCast<ReadSingleJSONFileData>(bind_data.get());
    if (!json_data.structure) {
      // the schema of this file was not auto-detected - fall back to combining
      // the types
      return nullptr;
    }
    JSONStructure::MergeNodes(*merged, *json_data.structure, true);
    saw_every_record &= json_data.saw_every_record;
    if (!first_file) {
      first_file = json_data;
    }
  }
  if (!first_file) {
    return nullptr;
  }
  // the result describes how every file of the scan is read - it is the bind
  // the auto-detection would have produced if it had run over all of the
  // sampled files at once
  auto result = std::make_unique<ReadSingleJSONFileData>();
  result->options = first_file->options;
  result->seekable = seekable;
  result->parsed_options = first_file->parsed_options;
  if (first_file->record_type_auto_detected) {
    // the record type is re-detected on the combined structure
    result->options.record_type = JSONRecordType::AUTO_DETECT;
  }
  result->InitializeFormats();
  JSONStructure::PreferFittingFormats(merged, result->date_format_map);
  // the merged structure describes the schema of the scan by itself
  return_types.clear();
  names.clear();
  JSONScan::StructureToColumns(context, result->options, *merged,
                               saw_every_record, result->feature_columns,
                               return_types, names);

  result->SetKeys(names, return_types);
  JSONScan::DeduplicateColumnNames(names);
  result->options.name_list = names;
  result->options.sql_type_list = return_types;
  result->options.auto_detect = false;
  JSONScan::FinalizeBind(*result, names);
  result->types = return_types;
  return std::move(result);
}

static double ReadSingleJSONFileProgress(
  ClientContext& context, const FunctionData* bind_data,
  const GlobalTableFunctionState* global_state) {
  if (!global_state) {
    return 0;
  }
  return 100.0 * downCast<ReadSingleJSONFileGlobalState>(*global_state)
                   .global->Progress();
}

static std::unique_ptr<NodeStatistics> ReadSingleJSONFileCardinality(
  ClientContext& context, const FunctionData* bind_data) {
  auto& json_data = downCast<ReadSingleJSONFileData>(*bind_data);
  if (json_data.estimated_cardinality_per_file.IsValid()) {
    return std::make_unique<NodeStatistics>(
      json_data.estimated_cardinality_per_file.GetIndex());
  }
  if (json_data.file_size) {
    return EstimateRows(json_data.file_size,
                        std::max<idx_t>(json_data.types.size(), 1) * 5);
  }
  return std::make_unique<NodeStatistics>(42);
}

namespace {

bool ReadSingleJSONFilePushdownExpression(ClientContext&, const LogicalGet&,
                                          Expression& expr) {
  return JsonWalkPushdown(expr);
}

void ReadSingleJSONFileLookup(ClientContext& context, TableFunctionInput& input,
                              DataChunk& output) {
  auto& lstate = downCast<ReadSingleJSONFileLocalState>(*input.local_state);
  D_ASSERT(input.pk_lookups.size() <= STANDARD_VECTOR_SIZE);
  lstate.scan.UseFilterOrder(input.filter_order);
  lstate.scan.Lookup(input.pk_lookups, input.pk_survivors, output);
}

bool ReadSingleJSONFileSupportsLookup(
  optional_ptr<const FunctionData> bind_data) {
  if (!bind_data) {
    return false;
  }
  auto& json_data = downCast<ReadSingleJSONFileData>(*bind_data);
  return json_data.feature_columns.empty() && json_data.seekable;
}

}  // namespace

TableFunction JSONFunctions::GetReadSingleJSONFileTableFunction(
  std::shared_ptr<JSONScanInfo> function_info) {
  const auto scan_type = function_info->type;
  TableFunction table_function(
    "read_single_json_file",
    FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
    ReadSingleJSONFileFunction, ReadSingleJSONFileBind,
    ReadSingleJSONFileInitGlobal, ReadSingleJSONFileInitLocal);
  JSONScan::TableFunctionDefaults(table_function);
  if (scan_type != JSONScanType::READ_JSON_OBJECTS) {
    // read_json_objects always emits a single JSON column - it has no schema
    // options
    JSONScan::AddReadJSONParameters(table_function);
    JSONScan::AddAutoDetectParameters(table_function);
  }
  table_function.get_virtual_columns = MultiFileReader::FileRowNumberColumns;
  table_function.table_scan_progress = ReadSingleJSONFileProgress;
  table_function.pushdown_expression = ReadSingleJSONFilePushdownExpression;
  table_function.cardinality = ReadSingleJSONFileCardinality;
  table_function.function_info = std::move(function_info);
  return table_function;
}

TableFunction JSONFunctions::GetJSONTableFunction(
  Identifier name, std::shared_ptr<JSONScanInfo> function_info) {
  // every JSON read function is the single-file JSON reader wrapped into a
  // multi-file function
  auto single_file_function =
    GetReadSingleJSONFileTableFunction(std::move(function_info));
  TableFunctionMultiFileSettings settings;
  settings.glob_input =
    FileGlobInput(FileGlobOptions::FALLBACK_GLOB, "json", true);
  settings.reader_type = "JSON";
  settings.compression_is_file_compression = true;
  // the schema is determined by combining the schemas of up to 32 files - the
  // keys of the files are unified, so a file does not need to have every column
  // of the combined schema
  settings.maximum_sample_files = 32;
  settings.combine_schema = ReadSingleJSONFileCombineSchema;
  settings.claim_batch = ReadSingleJSONFileClaimBatch;
  settings.finish_batch = ReadSingleJSONFileFinishBatch;
  settings.lookup = ReadSingleJSONFileLookup;
  settings.supports_lookup = ReadSingleJSONFileSupportsLookup;
  settings.row_storage = true;
  settings.row_id_names = {"file_index", "file_offset"};
  return TableFunctionMultiFileWrapper::CreateFunction(
    std::move(single_file_function), std::move(name), std::move(settings));
}

static TableFunctionSet CreateJSONFunctionSet(
  Identifier name, std::shared_ptr<JSONScanInfo> function_info) {
  return MultiFileReader::CreateFunctionSet(JSONFunctions::GetJSONTableFunction(
    std::move(name), std::move(function_info)));
}

static std::shared_ptr<JSONScanInfo> ReadJSONInfo(JSONFormat format) {
  return std::make_shared<JSONScanInfo>(JSONScanType::READ_JSON, format,
                                        JSONRecordType::AUTO_DETECT, true);
}

static std::shared_ptr<JSONScanInfo> ReadJSONObjectsInfo(JSONFormat format) {
  return std::make_shared<JSONScanInfo>(JSONScanType::READ_JSON_OBJECTS, format,
                                        JSONRecordType::RECORDS, false);
}

TableFunctionSet JSONFunctions::GetReadSingleJSONFileFunction() {
  TableFunctionSet function_set("read_single_json_file");
  function_set.AddFunction(
    GetReadSingleJSONFileTableFunction(ReadJSONInfo(JSONFormat::AUTO_DETECT)));
  return function_set;
}

TableFunctionSet JSONFunctions::GetReadJSONFunction() {
  return CreateJSONFunctionSet("read_json",
                               ReadJSONInfo(JSONFormat::AUTO_DETECT));
}

TableFunctionSet JSONFunctions::GetReadNDJSONFunction() {
  return CreateJSONFunctionSet("read_ndjson",
                               ReadJSONInfo(JSONFormat::NEWLINE_DELIMITED));
}

TableFunctionSet JSONFunctions::GetReadJSONAutoFunction() {
  return CreateJSONFunctionSet("read_json_auto",
                               ReadJSONInfo(JSONFormat::AUTO_DETECT));
}

TableFunctionSet JSONFunctions::GetReadNDJSONAutoFunction() {
  return CreateJSONFunctionSet("read_ndjson_auto",
                               ReadJSONInfo(JSONFormat::NEWLINE_DELIMITED));
}

TableFunctionSet JSONFunctions::GetReadJSONObjectsFunction() {
  return CreateJSONFunctionSet("read_json_objects",
                               ReadJSONObjectsInfo(JSONFormat::AUTO_DETECT));
}

TableFunctionSet JSONFunctions::GetReadNDJSONObjectsFunction() {
  return CreateJSONFunctionSet(
    "read_ndjson_objects", ReadJSONObjectsInfo(JSONFormat::NEWLINE_DELIMITED));
}

TableFunctionSet JSONFunctions::GetReadJSONObjectsAutoFunction() {
  return CreateJSONFunctionSet("read_json_objects_auto",
                               ReadJSONObjectsInfo(JSONFormat::AUTO_DETECT));
}

}  // namespace duckdb
