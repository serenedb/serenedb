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

#include "server/formats/parquet/multi_file_info.hpp"

#include <absl/algorithm/container.h>
#include <stdint.h>

#include <atomic>
#include <utility>

#include "iresearch/io/files/file_list.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "parquet_types.h"
#include "server/execution/async_result.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/multi_file/data.hpp"
#include "server/formats/multi_file/lookup_tasks.hpp"
#include "server/formats/multi_file/options.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/multi_file/states.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/crypto.hpp"
#include "server/formats/parquet/file_metadata_cache.hpp"
#include "server/formats/parquet/reader.hpp"
#include "server/function/partition_stats.hpp"
#include "server/function/table_function.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/filter/set.hpp"
#include "server/planner/filter/state.hpp"
#include "server/planner/filter/table_filter.hpp"
#include "server/session/log_types.hpp"

namespace duckdb {

class BaseStatistics;
class ClientContext;
class DataChunk;
class ExecutionContext;
class Expression;
class LogicalGet;
class PhysicalOperator;

struct ParquetMetadataCacheEntry {
  ParquetMetadataCacheEntry(std::shared_ptr<ParquetFileMetadataCache> metadata,
                            ParquetCacheValidity validity, bool has_deletes);

  std::shared_ptr<ParquetFileMetadataCache> metadata;
  ParquetCacheValidity validity;
  bool has_deletes;
};

static bool ParquetScanPushdownExpression(ClientContext& context,
                                          const LogicalGet& get,
                                          Expression& expr) {
  return true;
}

static bool ParquetScanSupportPushdownExtract(const FunctionData& bind_data_p,
                                              const LogicalIndex& col_idx) {
  auto& bind_data = downCast<MultiFileBindData>(bind_data_p);

  auto& column = bind_data.columns[col_idx.index];
  auto& column_type = column.type;
  return StructType::IsStruct(column_type) ||
         column_type.id() == LogicalTypeId::VARIANT;
}

static std::vector<column_t> ParquetGetRowIdColumns(
  ClientContext& context, optional_ptr<FunctionData> bind_data) {
  std::vector<column_t> result;
  result.emplace_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX);
  result.emplace_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
  return result;
}

ParquetMetadataCacheEntry::ParquetMetadataCacheEntry(
  std::shared_ptr<ParquetFileMetadataCache> metadata_p,
  ParquetCacheValidity validity_p, bool has_deletes_p)
  : metadata(std::move(metadata_p)),
    validity(validity_p),
    has_deletes(has_deletes_p) {}

//! The cached metadata of every file of the scan - empty unless the metadata of
//! all of them is cached
static std::vector<ParquetMetadataCacheEntry> LoadMetadataCaches(
  ClientContext& context, MultiFileList& file_list) {
  std::vector<ParquetMetadataCacheEntry> result;
  // if we are reading multiple files - we check if we have caching enabled
  if (!ParquetReader::MetadataCacheEnabled(context)) {
    // no caching - bail
    return result;
  }
  // caching is enabled - check if we have ALL of the metadata cached
  for (auto& file : file_list.Files()) {
    auto metadata_entry = ParquetReader::GetMetadataCacheEntry(context, file);
    if (!metadata_entry) {
      // no cache entry found for this file
      return std::vector<ParquetMetadataCacheEntry>();
    }
    // check if the file has any deletes
    // if it has, skip emitting partition stats
    // FIXME: we could emit partition stats but set count to `COUNT_APPROXIMATE`
    // instead of `COUNT_EXACT`
    bool has_deletes = false;
    if (file.extended_info) {
      file.extended_info->TryGetOption("has_deletes", has_deletes);
    }

    // check if the cache is valid based ONLY on the OpenFileInfo (do not do any
    // file system requests here)
    const auto is_valid = metadata_entry->IsValid(file, context);
    result.emplace_back(std::move(metadata_entry), is_valid, has_deletes);
  }
  return result;
}

//! The row groups of every file of the scan, taken from their cached metadata -
//! empty unless all of it can be used
static std::vector<PartitionStatistics> GetCachedPartitionStats(
  std::span<const ParquetMetadataCacheEntry> cached_metadata,
  const std::shared_ptr<ParquetEncryptionConfig>& encryption_config) {
  std::vector<PartitionStatistics> result;
  if (cached_metadata.empty()) {
    // no cached metadata - bail
    return result;
  }
  ParquetFileMetadataCache::EncryptionKeyHash encryption_key_hash{};
  optional_ptr<const ParquetFileMetadataCache::EncryptionKeyHash>
    encryption_key_hash_ptr;
  // first check if all caches are valid and there are no deletes
  for (auto& cache : cached_metadata) {
    if (cache.metadata->IsEncrypted() && encryption_config &&
        !encryption_key_hash_ptr) {
      encryption_key_hash =
        ParquetFileMetadataCache::CreateEncryptionKeyHash(*encryption_config);
      encryption_key_hash_ptr = encryption_key_hash;
    }
    if (!cache.metadata->CanUseMetadataStatistics(encryption_config,
                                                  encryption_key_hash_ptr)) {
      return result;
    }
    if (cache.has_deletes) {
      // we have deletes - don't return any partition stats
      // FIXME: we could return with count approximate
      return result;
    }
    if (cache.validity != ParquetCacheValidity::VALID) {
      // we don't know for sure if this cache entry is valid - we can't use
      // these stats
      return result;
    }
  }

  // all caches are valid! we can return the partition stats
  for (auto& cache : cached_metadata) {
    ParquetReader::GetPartitionStats(*cache.metadata->metadata, result);
  }
  return result;
}

//! The row groups of a multi-file parquet scan - those of a single file are
//! read from the file, those of several files only when the metadata of every
//! one of them is cached
static std::vector<PartitionStatistics> ParquetMultiFileGetPartitionStats(
  ClientContext& context, GetPartitionStatsInput& input) {
  auto& bind_data = downCast<MultiFileBindData>(*input.bind_data);
  if (bind_data.file_list->GetExpandResult() == FileExpandResult::SINGLE_FILE) {
    return TableFunctionMultiFileWrapper::GetPartitionStats(context, input);
  }
  // without the bind of a file we do not know the key the files are encrypted
  // with - encrypted files are then not answered from their metadata
  std::shared_ptr<ParquetEncryptionConfig> encryption_config;
  auto& file_bind_data =
    downCast<TableFunctionMultiFileData>(*bind_data.bind_data)
      .options.schema_bind_data;
  if (file_bind_data) {
    encryption_config =
      ParquetScanFunction::GetFileOptions(*file_bind_data).encryption_config;
  }
  return GetCachedPartitionStats(
    LoadMetadataCaches(context, *bind_data.file_list), encryption_config);
}

ParquetLookupCursor::ParquetLookupCursor(
  ClientContext& context, ParquetReader& reader,
  const std::vector<LogicalType>& scan_types_p,
  std::vector<idx_t> output_to_scan_col_p)
  : scan_types(scan_types_p),
    output_to_scan_col(std::move(output_to_scan_col_p)),
    selection(STANDARD_VECTOR_SIZE) {
  const auto* meta = reader.GetFileMetadata();
  row_group_starts.reserve(meta->row_groups.size() + 1);
  row_group_starts.push_back(0);
  idx_t cum = 0;
  for (auto& rg : meta->row_groups) {
    cum += NumericCast<idx_t>(rg.num_rows);
    row_group_starts.push_back(cum);
  }
  scan_chunk.Initialize(context, scan_types);
  scatter_sel.Initialize(STANDARD_VECTOR_SIZE);
}

namespace {

// Synchronously drain an AsyncResult: while BLOCKED, run the I/O tasks at the
// call site and continue. The lookup TF has no pipeline to suspend onto.
void DrainAsync(AsyncResult result) {
  while (result.GetResultType() == AsyncResultType::BLOCKED) {
    result.ExecuteTasksSynchronously();
  }
}

bool LookupReadsMostOfGroup(std::span<const int64_t> pks, idx_t group_start,
                            idx_t group_end) {
  idx_t needed_vectors = 0;
  idx_t last_vector = DConstants::INVALID_INDEX;
  for (idx_t i = 0; i < pks.size() && NumericCast<idx_t>(pks[i]) < group_end;
       ++i) {
    const idx_t vector_idx =
      (NumericCast<idx_t>(pks[i]) - group_start) / STANDARD_VECTOR_SIZE;
    if (vector_idx != last_vector) {
      ++needed_vectors;
      last_vector = vector_idx;
    }
  }
  const idx_t group_vectors =
    (group_end - group_start + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
  return needed_vectors * 2 >= group_vectors;
}

struct ParquetLookupRange {
  idx_t group;
  idx_t begin;
  idx_t end;
};

void LookupRowGroup(ClientContext& context, ParquetReader& reader,
                    ParquetReadGlobalState& reader_gstate,
                    ParquetLookupCursor& cursor, idx_t group,
                    std::span<const int64_t> pks, idx_t begin, idx_t end,
                    std::span<idx_t> survivors, DataChunk& output) {
  const auto group_start = cursor.row_group_starts[group];
  const auto group_rows = cursor.row_group_starts[group + 1] - group_start;
  const auto offset_of = [&](idx_t i) {
    return NumericCast<idx_t>(pks[i]) - group_start;
  };
  auto& scan_state = cursor.reader_lstate.scan_state;
  if (cursor.cur_group != group ||
      scan_state.offset_in_group >
        offset_of(begin) / STANDARD_VECTOR_SIZE * STANDARD_VECTOR_SIZE) {
    cursor.reader_lstate.group_index = group;
    reader.PrepareScan(context, reader_gstate, cursor.reader_lstate);
    if (cursor.cur_group == DConstants::INVALID_INDEX) {
      cursor.can_prefetch = scan_state.prefetch_mode;
    }
    scan_state.prefetch_mode =
      cursor.can_prefetch &&
      LookupReadsMostOfGroup(pks.subspan(begin, end - begin), group_start,
                             group_start + group_rows);
    DrainAsync(reader.ScheduleIO(context, reader_gstate, cursor.reader_lstate));
    cursor.cur_group = group;
  }
  auto w = output.size();
  auto i = begin;
  while (i < end) {
    const auto vector_start =
      offset_of(i) / STANDARD_VECTOR_SIZE * STANDARD_VECTOR_SIZE;
    const auto vector_end =
      std::min<idx_t>(vector_start + STANDARD_VECTOR_SIZE, group_rows);
    if (vector_start > scan_state.offset_in_group) {
      reader.SkipRows(scan_state, vector_start - scan_state.offset_in_group);
    }
    idx_t selected = 0;
    for (auto j = i; j < end && offset_of(j) < vector_end; j++) {
      const auto row = UnsafeNumericCast<sel_t>(offset_of(j) - vector_start);
      if (selected == 0 || cursor.selection[selected - 1] != row) {
        cursor.selection[selected++] = row;
      }
    }
    scan_state.lookup_rows =
      std::span<const sel_t>(cursor.selection.data(), selected);
    cursor.scan_chunk.Reset();
    auto result = reader.Scan(context, reader_gstate, cursor.reader_lstate,
                              cursor.scan_chunk, nullptr);
    while (result.GetResultType() == AsyncResultType::BLOCKED) {
      result.ExecuteTasksSynchronously();
      result = reader.Scan(context, reader_gstate, cursor.reader_lstate,
                           cursor.scan_chunk, nullptr);
    }
    scan_state.lookup_rows = {};
    const auto first = w;
    for (idx_t r = 0; r < cursor.scan_chunk.size(); r++) {
      const auto row = vector_start + scan_state.sel.get_index(r);
      while (i < end && offset_of(i) < row) {
        i++;
      }
      if (i < end && offset_of(i) == row) {
        cursor.scatter_sel.set_index(w - first, r);
        survivors[w++] = i++;
      }
    }
    while (i < end && offset_of(i) < vector_end) {
      i++;
    }
    if (w == first) {
      continue;
    }
    for (idx_t c = 0; c < cursor.output_to_scan_col.size(); c++) {
      const auto column = cursor.output_to_scan_col[c];
      if (column != DConstants::INVALID_INDEX) {
        VectorOperations::Copy(cursor.scan_chunk.data[column], output.data[c],
                               cursor.scatter_sel, w - first, 0, first);
      }
    }
  }
  output.SetCardinalityUnsafe(w);
}

}  // namespace

void ParquetLookupRows(ClientContext& context, ParquetReader& reader,
                       ParquetReadGlobalState& reader_gstate,
                       ParquetLookupCursor& cursor,
                       std::span<const int64_t> pks, std::span<idx_t> survivors,
                       DataChunk& output) {
  const auto& starts = cursor.row_group_starts;
  std::vector<ParquetLookupRange> ranges;
  for (idx_t i = 0; i < pks.size();) {
    const auto group =
      NumericCast<idx_t>(
        absl::c_upper_bound(starts, NumericCast<idx_t>(pks[i])) -
        starts.begin()) -
      1;
    if (group + 1 >= starts.size()) {
      break;
    }
    auto end = i;
    while (end < pks.size() &&
           NumericCast<idx_t>(pks[end]) < starts[group + 1]) {
      end++;
    }
    ranges.push_back({group, i, end});
    i = end;
  }
  cursor.reader_lstate.scan_state.op = nullptr;
  const auto workers =
    std::min<idx_t>(ranges.size(), TaskScheduler::QueryThreads(context));
  if (workers <= 1) {
    for (const auto& [group, begin, end] : ranges) {
      LookupRowGroup(context, reader, reader_gstate, cursor, group, pks, begin,
                     end, survivors, output);
    }
    return;
  }
  while (cursor.workers.size() < workers) {
    cursor.workers.push_back(std::make_unique<ParquetLookupCursor>(
      context, reader, cursor.scan_types, cursor.output_to_scan_col));
    cursor.workers.back()->reader_lstate.scan_state.op = nullptr;
  }
  for (idx_t t = 0; t < workers; t++) {
    cursor.workers[t]->ResetFound(context, output.GetTypes(), pks.size());
  }
  RunLookupTasks(context, workers, ranges.size(), [&](idx_t task, idx_t index) {
    auto& worker = *cursor.workers[task];
    const auto& range = ranges[index];
    LookupRowGroup(context, reader, reader_gstate, worker, range.group, pks,
                   range.begin, range.end, worker.found_rows, worker.found);
  });
  auto w = output.size();
  for (idx_t t = 0; t < workers; t++) {
    w = cursor.workers[t]->AppendFound(output, cursor.output_to_scan_col.data(),
                                       survivors.data(), w);
  }
  output.SetCardinalityUnsafe(w);
}

void ParquetScanFunction::AddNamedParameters(TableFunction& table_function) {
  auto add_options = [](TypedKwargs& options) {
    options.Add("binary_as_string", LogicalType::BOOLEAN)
      .Add("compression", LogicalType::VARCHAR)
      .Add("explicit_cardinality", LogicalType::UBIGINT)
      .Add("encryption_config", LogicalTypeId::ANY)
      .Add("parquet_version", LogicalType::VARCHAR)
      .Add("can_have_nan", LogicalType::BOOLEAN)
      .Add("prefetch_strategy", LogicalType::VARCHAR)
      .Add("utf8_validation", LogicalType::VARCHAR);
  };
  // the multi-file function already declares options of its own - the
  // single-file function declares none
  auto& signature = table_function.GetSignature();
  if (signature.GetTypedKwargs()) {
    signature.ExtendTypedKwargs(add_options);
  } else {
    signature.WithTypedKwargs("options", add_options);
  }
}

//! Bind a parquet scan. The wrapped single-file function is resolved here
//! rather than taken from the function that is being bound - callers that
//! manage parquet files themselves (e.g. Iceberg) bind this through a
//! TableFunction they construct, which carries none of our info
static std::unique_ptr<FunctionData> ParquetMultiFileBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  return TableFunctionMultiFileWrapper::MultiFileBindWith(
    context, input, return_types, names,
    ParquetScanFunction::GetSingleFileFunction(),
    ParquetScanFunction::GetMultiFileSettings());
}

TableFunction ParquetScanFunction::GetMultiFileFunction(Identifier name) {
  // the multi-file parquet reader is the single-file parquet reader wrapped
  // into a multi-file function
  auto result = TableFunctionMultiFileWrapper::CreateFunction(
    GetSingleFileFunction(), std::move(name), GetMultiFileSettings(),
    ParquetMultiFileBind);
  // the callbacks below describe the scan rather than one of its files, so they
  // are set on the wrapper
  result.get_row_id_columns = ParquetGetRowIdColumns;
  result.supports_pushdown_extract = ParquetScanSupportPushdownExtract;
  result.pushdown_expression = ParquetScanPushdownExpression;
  result.get_partition_stats = ParquetMultiFileGetPartitionStats;
  result.projection_expression_pushdown =
    ParquetScanFunction::ProjectionExpressionPushdown;
  result.sampling_pushdown = true;
  return result;
}

void ParquetScanFunction::ParseOption(ClientContext& context,
                                      const Identifier& key, const Value& val,
                                      ParquetOptions& options) {
  if (val.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("Cannot use NULL as argument to ",
                            SQLQuotedIdentifier::ToString(key)));
  }
  if (key == "binary_as_string") {
    options.binary_as_string = BooleanValue::Get(val);
    return;
  }
  if (key == "can_have_nan") {
    options.can_have_nan = BooleanValue::Get(val);
    return;
  }
  if (key == "explicit_cardinality") {
    options.explicit_cardinality = UBigIntValue::Get(val);
    return;
  }
  if (key == "encryption_config") {
    options.encryption_config = ParquetEncryptionConfig::Create(context, val);
    return;
  }
  if (key == "prefetch_strategy") {
    options.prefetch_strategy =
      ParquetPrefetchStrategyOptionFromString(StringValue::Get(val));
    return;
  }
  if (key == "utf8_validation") {
    options.utf8_validation_option = ParseUtf8Validation(StringValue::Get(val));
  }
}

double ParquetReader::GetProgressInFile(ClientContext& context) {
  auto read_rows = rows_read.load();
  return 100.0 *
         (static_cast<double>(read_rows) / static_cast<double>(NumRows()));
}

virtual_column_map_t ParquetScanFunction::VirtualColumns(
  ClientContext&, optional_ptr<FunctionData>) {
  virtual_column_map_t result;
  MultiFileReader::AddFileRowNumberColumn(result);
  result.emplace(ParquetReader::COLUMN_IDENTIFIER_FILE_ROW_GROUP_NUMBER,
                 TableColumn("file_row_group_number", LogicalType::UBIGINT));
  return result;
}

bool ParquetReader::TryInitializeScan(ClientContext& context,
                                      GlobalTableFunctionState& gstate_p,
                                      LocalTableFunctionState& lstate_p) {
  auto& gstate = downCast<ParquetReadGlobalState>(gstate_p);
  auto& lstate = downCast<ParquetReadLocalState>(lstate_p);
  const auto& order = gstate.row_group_order;
  if (gstate.row_group_index >= (order ? order->size() : NumRowGroups())) {
    // scanned all row groups in this file
    return false;
  }
  // The current reader has rowgroups left to be scanned
  lstate.group_index =
    order ? (*order)[gstate.row_group_index] : gstate.row_group_index;
  gstate.row_group_index++;
  return true;
}

void ParquetReader::PrepareScan(ClientContext& context,
                                GlobalTableFunctionState& gstate_p,
                                LocalTableFunctionState& lstate_p) {
  auto& gstate = downCast<ParquetReadGlobalState>(gstate_p);
  auto& lstate = downCast<ParquetReadLocalState>(lstate_p);
  lstate.scan_state.op = gstate.op;
  InitializeScan(context, lstate.scan_state, lstate.group_index);
}

AsyncResult ParquetReader::ScheduleIO(ClientContext& context,
                                      GlobalTableFunctionState& gstate_p,
                                      LocalTableFunctionState& lstate_p) {
  auto& gstate = downCast<ParquetReadGlobalState>(gstate_p);
  auto& lstate = downCast<ParquetReadLocalState>(lstate_p);
  auto& scan_state = lstate.scan_state;
  auto read_before = scan_state.row_groups_read;
  auto skipped_before = scan_state.row_groups_skipped;
  auto strategy = RegisterRowGroupReads(context, scan_state);
  auto read = scan_state.row_groups_read - read_before;
  auto skipped = scan_state.row_groups_skipped - skipped_before;
  gstate.total_row_groups_to_scan += read + skipped;
  if (skipped != 0) {
    FinishRowGroup(
      context, scan_state,
      Logger::Get(context).ShouldLog(ParquetPrefetchLogType::NAME,
                                     ParquetPrefetchLogType::LEVEL));
    return SourceResultType::FINISHED;
  }
  return ScheduleRowGroupReads(scan_state, strategy);
}

void ParquetReader::FinishFile(ClientContext& context,
                               GlobalTableFunctionState& gstate_p) {
  auto& gstate = downCast<ParquetReadGlobalState>(gstate_p);
  gstate.row_group_index = 0;
}

AsyncResult ParquetReader::Scan(ClientContext& context,
                                GlobalTableFunctionState& gstate_p,
                                LocalTableFunctionState& local_state_p,
                                DataChunk& chunk,
                                optional_ptr<const InterruptState>) {
#ifdef DUCKDB_DEBUG_ASYNC_SINK_SOURCE
  {
    AsyncResult test_result;
    if (AsyncResult::TryGenerateTestResult(test_result)) {
      return test_result;
    }
  }
#endif
  auto& gstate = downCast<ParquetReadGlobalState>(gstate_p);
  auto& scan_state = downCast<ParquetReadLocalState>(local_state_p).scan_state;
  const auto decoded_before = scan_state.row_groups_decoded;
  auto result = Process(context, scan_state, chunk);
  if (scan_state.row_groups_decoded != decoded_before) {
    gstate.row_groups_scanned_unreported +=
      scan_state.row_groups_decoded - decoded_before;
  }
  return result;
}

}  // namespace duckdb
