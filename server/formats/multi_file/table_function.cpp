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

#include "server/formats/multi_file/table_function.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/role_capability.hpp"
#include "server/execution/async_result.hpp"
#include "server/execution/context.hpp"
#include "server/execution/thread_context.hpp"
#include "server/formats/multi_file/union_by_name.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/planner/bind_helpers.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/profiler/profiling_node.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
class TableFunctionMultiFileGlobalState : public GlobalTableFunctionState {
 public:
  //! The operator the files are scanned for, and the files that scan reads
  optional_ptr<const PhysicalOperator> op;
  optional_ptr<const MultiFileList> files;
  //! What the wrapped function has reported for the files of this scan -
  //! collected whenever a file may have counted more, so that a reader can be
  //! released without losing what it counted. "scanned" is handed over and
  //! cleared on every report - the profiler sums what each thread reports, so a
  //! scanned row group must be handed over exactly once. "total" is the size of
  //! the scan, which every thread reports identically and the profiler does not
  //! sum, so it is never cleared
  absl::Mutex metrics_lock;
  idx_t collected_scanned = 0;
  idx_t collected_total = 0;
};

class TableFunctionMultiFileLocalState : public LocalTableFunctionState {
 public:
  explicit TableFunctionMultiFileLocalState(ClientContext& context)
    : thread_context(context) {}

  //! Thread context used to initialize the local state of the wrapped function
  ThreadContext thread_context;
  //! The reader the local state below belongs to - kept alive so its resources
  //! can still be released after the multi file reader has moved on to the next
  //! file
  std::shared_ptr<BaseFileReader> reader;
  //! The local state of the wrapped function
  std::unique_ptr<LocalTableFunctionState> local_state;
  MultiFileAdaptiveFilterCache filter_order;
  optional_ptr<AdaptiveFilter> scan_filter_order;
  idx_t filter_file = DConstants::INVALID_INDEX;
};

OpenFileInfo TableFunctionFileBindInput::GetFile(
  ClientContext& context, const TableFunctionBindInput& input) {
  auto& file_input = Get(input);
  if (file_input.file) {
    return *file_input.file;
  }
  if (input.inputs[0].IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG(input.table_function.GetName().GetIdentifierName(),
                            " requires a non-NULL file name"));
  }
  OpenFileInfo file(StringValue::Get(input.inputs[0]));
  sdb::ConnectionContext::Get(context).CheckFileAccess(
    file.path, RoleCapability::ReadServerFiles);
  return file;
}

//===--------------------------------------------------------------------===//
// Reader
//===--------------------------------------------------------------------===//
TableFunctionFileReader::TableFunctionFileReader(
  std::shared_ptr<const TableFunctionMultiFileInfo> info_p, OpenFileInfo file_p)
  : BaseFileReader(std::move(file_p)),
    info(std::move(info_p)),
    function(info->function),
    settings(info->settings),
    file_is_assigned(false),
    exhausted(false) {}

TableFunctionFileReader::~TableFunctionFileReader() = default;

std::string TableFunctionFileReader::GetReaderType() const {
  return settings.reader_type;
}

bool TableFunctionFileReader::UseCastMap() const {
  // when the function can produce columns as a different type than it bound
  // them, the conversion is pushed into the function instead of being applied
  // to its output
  return settings.supports_cast_map;
}

bool TableFunctionFileReader::UseExpressionMap() const {
  return settings.supports_expression_map;
}

void TableFunctionFileReader::Reopen(ClientContext& context, OpenFileInfo next,
                                     idx_t file_idx) {
  D_ASSERT(global_state);
  file = std::move(next);
  file_list_idx = file_idx;
  file_input.file_index = file_idx;
  file_is_assigned = false;
  exhausted = false;
  TableFunctionInput input(bind_data.get(), nullptr, global_state.get());
  settings.reopen(context, input);
}

void TableFunctionFileReader::BindFunction(
  ClientContext& context, const TableFunctionFileReaderOptions& options,
  const MultiFileOptions& file_options, bool schema_only,
  optional_ptr<const FunctionData> file_bind_data) {
  if (!function.bind) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Table function ", SQLQuotedIdentifier::ToString(function.name),
              " cannot be wrapped in a multi file function - it has no bind"));
  }
  std::vector<Value> inputs;
  inputs.emplace_back(file.path);
  auto parameters = options.named_parameters;
  function.GetSignature().FillNamedDefaults(context, parameters);
  std::vector<LogicalType> input_table_types;
  std::vector<Identifier> input_table_names;
  TableFunctionBindInput bind_input(
    inputs, parameters, input_table_types, input_table_names,
    function.function_info.get(), nullptr, info->bound, info->ref);
  TableFunctionFileBindInput file_input;
  file_input.file = file;
  file_input.multi_file_options = file_options;
  file_input.multi_file_scan = options.multi_file_scan;
  file_input.schema_only = schema_only;
  file_input.file_bind_data = file_bind_data;
  file_input.copy_rules = options.copy_rules;
  if (!options.expected_names.empty()) {
    // the schema of the scan is known upfront - bind this file against that
    // schema
    file_input.expected_names = options.expected_names;
    file_input.expected_types = options.expected_types;
    file_input.expected_bind_data = options.schema_bind_data.get();
  }
  bind_input.multi_file_input = file_input;
  TableFunctionFileBindInfo file_info;
  bind_input.file_info = file_info;
  names.clear();
  types.clear();
  bind_data = function.bind(context, bind_input, types, names);
  if (settings.get_file_columns && bind_data) {
    // the function describes the columns of its file itself - names and types
    // alone would lose their nested structure and the identifiers that map the
    // files of a scan onto one another
    columns = settings.get_file_columns(context, *bind_data);
  } else if (!file_info.columns.empty()) {
    if (file_info.columns.size() != names.size()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Table function ", SQLQuotedIdentifier::ToString(function.name),
                " described ", file_info.columns.size(), " columns of file \"",
                file.path, "\", but bound ", names.size()));
    }
    columns = std::move(file_info.columns);
  } else {
    columns = MultiFileColumnDefinition::ColumnsFromNamesAndTypes(names, types);
  }
  metadata = std::move(file_info.metadata);
  if (schema_only) {
    ReadCardinality(context);
  }
}

void TableFunctionFileReader::ReadCardinality(ClientContext& context) {
  if (!function.cardinality) {
    return;
  }
  const auto node_stats = function.cardinality(context, bind_data.get());
  if (node_stats && node_stats->has_estimated_cardinality) {
    cardinality = node_stats->estimated_cardinality;
  }
}

std::unique_ptr<BaseStatistics> TableFunctionUnionData::GetStatistics(
  ClientContext& context, const Identifier& name) {
  if (!statistics || !bind_data) {
    return nullptr;
  }
  const auto col_idx = name_index.Find(names, name);
  if (!col_idx.IsValid()) {
    return nullptr;
  }
  return statistics(context, bind_data.get(), col_idx.GetIndex());
}

std::shared_ptr<BaseUnionData> TableFunctionFileReader::GetUnionData(
  idx_t file_idx) {
  auto result = std::make_shared<TableFunctionUnionData>(file);
  result->names = IdentifiersToStrings(names);
  result->types = types;
  result->cardinality = cardinality;
  result->bind_data = bind_data;
  result->statistics = function.statistics;
  if (file_idx == 0) {
    // keep the first reader around so we don't need to bind it again
    result->reader = shared_from_this();
  }
  return std::move(result);
}

std::unique_ptr<BaseStatistics> TableFunctionFileReader::GetStatistics(
  ClientContext& context, const Identifier& name) {
  if (!function.statistics || !bind_data) {
    return nullptr;
  }
  const auto col_idx = name_index.Find(names, name);
  if (!col_idx.IsValid()) {
    return nullptr;
  }
  return function.statistics(context, bind_data.get(), col_idx.GetIndex());
}

std::unique_ptr<BaseStatistics>
TableFunctionFileReader::GetVirtualColumnStatistics(
  ClientContext& context, column_t virtual_column_id) {
  if (!function.statistics || !bind_data) {
    return nullptr;
  }
  return function.statistics(context, bind_data.get(), virtual_column_id);
}

void TableFunctionFileReader::AddVirtualColumn(column_t virtual_column_id) {
  if (!function.get_virtual_columns) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Table function ", SQLQuotedIdentifier::ToString(function.name),
              " does not support reading virtual columns"));
  }
  // our caller has given this virtual column an index of its own, past the
  // columns the function bound - the function is told which virtual column that
  // index stands for when it is initialized
  D_ASSERT(!columns.empty());
  virtual_columns[columns.size() - 1] = virtual_column_id;
}

void TableFunctionFileReader::CollectMetrics(
  ClientContext& context, GlobalTableFunctionState& gstate_p) {
  if (!function.get_metrics || !global_state) {
    return;
  }
  auto& gstate = downCast<TableFunctionMultiFileGlobalState>(gstate_p);
  // several threads can collect the metrics of a file at once - they are asked
  // for under the lock, so that the growth of the file is added only once
  absl::MutexLock guard(gstate.metrics_lock);
  OperatorMetrics file_metrics;
  TableFunctionGetMetricsInput input(context, bind_data.get(), nullptr,
                                     global_state.get(), file_metrics);
  function.get_metrics(input);
  gstate.collected_scanned += file_metrics.row_groups_scanned;
  // the function reports the size of its file as a whole - only add what it has
  // grown by since we last asked
  gstate.collected_total +=
    file_metrics.total_row_groups_to_scan - collected_file_total;
  collected_file_total = file_metrics.total_row_groups_to_scan;
}

void TableFunctionFileReader::FinishFile(ClientContext& context,
                                         GlobalTableFunctionState& gstate) {
  // this reader is about to be released - collect what the wrapped function
  // counted for its file
  CollectMetrics(context, gstate);
}

void TableFunctionFileReader::PrepareInitInput() {
  if (init_input) {
    return;
  }
  // the multi file reader does the projection/filter pruning itself - the
  // wrapped function only needs to emit the (local) columns it is asked for, in
  // order
  init_input = std::make_unique<TableFunctionInitInput>(
    bind_data.get(), column_indexes, std::vector<idx_t>(), filters.get());
  auto& input = *init_input;
  input.op = scan_op;
  input.sample_options = sample_options;
  if (!virtual_columns.empty()) {
    file_input.virtual_columns = virtual_columns;
  }
  if (deletion_filter) {
    file_input.deletion_filter = *deletion_filter;
  }
  if (!expression_map.empty()) {
    file_input.expression_map = expression_map;
  }
  if (!filter_global_indices.empty()) {
    file_input.filter_global_indices = filter_global_indices;
  }
  file_input.file = file;
  file_input.file_index = file_list_idx;
  file_input.files = scan_files;
  if (!cast_map.empty()) {
    file_input.cast_map = cast_map;
  }
  if (partitions) {
    file_input.partitions = *partitions;
  }
  if (sampling) {
    file_input.sampling = *sampling;
  }
  input.multi_file_input = file_input;
}

optional_idx TableFunctionFileReader::MaxThreads(
  ClientContext& context, GlobalTableFunctionState& gstate) {
  PrepareReader(context, gstate);
  if (!global_state) {
    // no global state - the wrapped function is scanned by a single thread
    return 1;
  }
  return global_state->MaxThreads();
}

void TableFunctionFileReader::SetScanState(GlobalTableFunctionState& gstate) {
  auto& scan_state = downCast<TableFunctionMultiFileGlobalState>(gstate);
  absl::MutexLock guard(lock);
  if (scan_op != scan_state.op) {
    scan_op = scan_state.op;
  }
  if (scan_files != scan_state.files) {
    scan_files = scan_state.files;
  }
}

void TableFunctionFileReader::InitializeFunctionState(ClientContext& context) {
  absl::MutexLock guard(lock);
  PrepareInitInput();
  if (global_state || !function.init_global) {
    return;
  }
  global_state = function.init_global(context, *init_input);
}

void TableFunctionFileReader::PrepareReader(ClientContext& context,
                                            GlobalTableFunctionState& gstate) {
  if (prepared.load(std::memory_order_acquire)) {
    return;
  }
  SetScanState(gstate);
  InitializeFunctionState(context);
  prepared.store(true, std::memory_order_release);
}

void TableFunctionFileReader::PrepareReadAhead(
  ClientContext& context, GlobalTableFunctionState& gstate) {
  if (!settings.prepare_read_ahead) {
    return;
  }
  // the file has been opened on the read-ahead pool - let the function pre-open
  // what its scan needs, so that claiming a batch does no I/O while the global
  // lock of the scan is held
  PrepareReader(context, gstate);
  TableFunctionInput input(bind_data.get(), nullptr, global_state.get());
  settings.prepare_read_ahead(context, input);
}

idx_t TableFunctionFileReader::HeldBytes(ClientContext& context) {
  if (!settings.held_bytes) {
    return 0;
  }
  TableFunctionInput input(bind_data.get(), nullptr, global_state.get());
  return settings.held_bytes(context, input);
}

bool TableFunctionFileReader::NeedsLocalState(
  const LocalTableFunctionState& lstate_p) const {
  const auto& lstate = downCast<TableFunctionMultiFileLocalState>(lstate_p);
  return !exhausted && global_state && function.init_local &&
         lstate.reader.get() != this &&
         !(settings.reuses_local_state && lstate.local_state);
}

void TableFunctionFileReader::InitLocalState(
  ClientContext& context, TableFunctionMultiFileLocalState& lstate) {
  {
    absl::MutexLock guard(lock);
    PrepareInitInput();
  }
  ExecutionContext execution_context(context, lstate.thread_context, nullptr);
  lstate.local_state =
    function.init_local(execution_context, *init_input, global_state.get());
}

void TableFunctionFileReader::PrepareLocalState(
  ClientContext& context, LocalTableFunctionState& lstate_p) {
  auto& lstate = downCast<TableFunctionMultiFileLocalState>(lstate_p);
  InitLocalState(context, lstate);
  lstate.reader = shared_from_this();
}

bool TableFunctionFileReader::TryInitializeScan(
  ClientContext& context, GlobalTableFunctionState& gstate,
  LocalTableFunctionState& lstate_p) {
  if (exhausted) {
    return false;
  }
  // the initial reader obtained during binding is never prepared - initialize
  // it here instead
  PrepareReader(context, gstate);
  auto& lstate = downCast<TableFunctionMultiFileLocalState>(lstate_p);
  const bool same_reader = lstate.reader.get() == this;
  if (!function.init_local) {
    // the wrapped function has no local state - it can only be scanned by a
    // single thread
    bool expected = false;
    if (!file_is_assigned.compare_exchange_strong(expected, true)) {
      return false;
    }
    lstate.local_state = nullptr;
  } else if (!same_reader &&
             !(settings.reuses_local_state && lstate.local_state)) {
    // we are moving to a new file - initialize a local state for it, unless the
    // function carries what it has learned so far over to the next file in the
    // one it already has
    InitLocalState(context, lstate);
  }
  if (!same_reader) {
    lstate.reader = shared_from_this();
  }
  if (settings.claim_batch) {
    // the function scans the file in batches - claim one, so that every batch
    // becomes a scan of its own that the multi file reader can put back in
    // order
    auto input = FunctionInput(lstate);
    if (!settings.claim_batch(context, input)) {
      return false;
    }
  }
  if (const auto file_idx = file_list_idx.GetIndex();
      !same_reader || lstate.filter_file != file_idx) {
    lstate.scan_filter_order =
      filters ? &lstate.filter_order.InitializeAdaptiveFilter(context, *this)
              : nullptr;
    lstate.filter_file = file_idx;
  }
  return true;
}

void TableFunctionFileReader::PrepareScan(ClientContext& context,
                                          GlobalTableFunctionState&,
                                          LocalTableFunctionState& lstate_p) {
  if (!settings.prepare_batch) {
    return;
  }
  auto input =
    FunctionInput(downCast<TableFunctionMultiFileLocalState>(lstate_p));
  settings.prepare_batch(context, input);
}

void TableFunctionFileReader::StartFile(
  ClientContext& context, TableFunctionMultiFileLocalState& lstate) {
  lstate.reader = shared_from_this();
  lstate.filter_file = DConstants::INVALID_INDEX;
  lstate.scan_filter_order =
    filters ? &lstate.filter_order.InitializeAdaptiveFilter(context, *this)
            : nullptr;
}

TableFunctionInput TableFunctionFileReader::FunctionInput(
  TableFunctionMultiFileLocalState& lstate) const {
  TableFunctionInput input(bind_data.get(), lstate.local_state.get(),
                           global_state.get());
  input.filter_order = lstate.scan_filter_order;
  return input;
}

AsyncResult TableFunctionFileReader::ScheduleIO(
  ClientContext& context, GlobalTableFunctionState& gstate,
  LocalTableFunctionState& lstate_p) {
  if (!settings.schedule_io) {
    return SourceResultType::HAVE_MORE_OUTPUT;
  }
  auto& lstate = downCast<TableFunctionMultiFileLocalState>(lstate_p);
  auto input = FunctionInput(lstate);
  auto result = settings.schedule_io(context, input);
  // the file may already have been finished while this batch was queued -
  // collect what scheduling it counted
  CollectMetrics(context, gstate);
  return result;
}

AsyncResult TableFunctionFileReader::Scan(
  ClientContext& context, GlobalTableFunctionState& gstate,
  LocalTableFunctionState& lstate_p, DataChunk& chunk,
  optional_ptr<const InterruptState> interrupt_state) {
  auto& lstate = downCast<TableFunctionMultiFileLocalState>(lstate_p);
  auto input = FunctionInput(lstate);
  input.async_result = AsyncResultType::IMPLICIT;
  input.results_execution_mode = AsyncResultsExecutionMode::SYNCHRONOUS;
  if (interrupt_state) {
    input.interrupt_state = interrupt_state;
    input.results_execution_mode = AsyncResultsExecutionMode::TASK_EXECUTOR;
  }
  function.function(context, input, chunk);
  if (input.async_result.GetResultType() == AsyncResultType::BLOCKED) {
    return std::move(input.async_result);
  }
  if (chunk.size() == 0) {
    // the file may already have been finished while this batch was decoded -
    // collect what decoding it counted
    CollectMetrics(context, gstate);
    if (!settings.claim_batch) {
      // an empty chunk signals the end of the scan for this thread - when the
      // function scans in batches it only signals the end of the current batch,
      // and the next batch is claimed by TryInitializeScan
      exhausted = true;
    }
  }
  return AsyncResult::FromChunk(chunk);
}

void TableFunctionFileReader::Lookup(ClientContext& context,
                                     GlobalTableFunctionState&,
                                     LocalTableFunctionState& lstate_p,
                                     std::span<const int64_t> rows,
                                     std::span<idx_t> survivors,
                                     DataChunk& chunk) {
  auto& lstate = downCast<TableFunctionMultiFileLocalState>(lstate_p);
  if (lstate.reader.get() != this) {
    if (function.init_local) {
      InitLocalState(context, lstate);
    }
    StartFile(context, lstate);
  }
  auto input = FunctionInput(lstate);
  input.pk_lookups = rows;
  input.pk_survivors = survivors;
  settings.lookup(context, input, chunk);
}

void TableFunctionFileReader::FinishBatch(
  ClientContext& context, LocalTableFunctionState& local_state) {
  if (!settings.finish_batch) {
    return;
  }
  TableFunctionInput input(bind_data.get(), &local_state, global_state.get());
  settings.finish_batch(context, input);
}

double TableFunctionFileReader::GetProgressInFile(ClientContext& context) {
  if (!function.table_scan_progress) {
    return 0;
  }
  return function.table_scan_progress(context, bind_data.get(),
                                      global_state.get());
}

InsertionOrderPreservingMap<Value> TableFunctionFileReader::GetMetadata()
  const {
  return metadata;
}

bool TableFunctionFileReader::ListPartitions(
  ClientContext& context, std::vector<PartitionStatistics>& result) {
  if (!settings.scans_partitions || !function.get_partition_stats ||
      !bind_data) {
    return false;
  }
  BoundTableFunction bound_function(function);
  GetPartitionStatsInput input(bound_function, bind_data.get());
  input.row_groups = true;
  result = function.get_partition_stats(context, input);
  if (result.empty()) {
    ReadCardinality(context);
    if (!cardinality.IsValid() || cardinality.GetIndex() != 0) {
      // no partitions are listed for a file that may have rows - the function
      // cannot describe them
      return false;
    }
  }
  if (deletion_filter) {
    // the partitions still count the rows deleted from the file
    for (auto& partition : result) {
      partition.count_type = CountType::COUNT_APPROXIMATE;
    }
  }
  return true;
}

void TableFunctionFileReader::SetPartitionsToScan(
  std::vector<idx_t> partitions_p, std::optional<ScanSamplingInfo> sampling_p) {
  D_ASSERT(settings.scans_partitions && !global_state);
  partitions = std::make_unique<std::vector<idx_t>>(std::move(partitions_p));
  sampling = std::move(sampling_p);
}

//===--------------------------------------------------------------------===//
// Interface
//===--------------------------------------------------------------------===//
TableFunctionMultiFileWrapper::TableFunctionMultiFileWrapper(
  std::shared_ptr<const TableFunctionMultiFileInfo> info_p)
  : info(std::move(info_p)),
    function(info->function),
    settings(info->settings) {}

std::unique_ptr<TableFunctionMultiFileWrapper>
TableFunctionMultiFileWrapper::Copy() const {
  auto result = std::make_unique<TableFunctionMultiFileWrapper>(info);
  result->copy_rules = copy_rules;
  return result;
}

void TableFunctionMultiFileWrapper::InitializeFileOptions(
  MultiFileOptions& file_options) const {
  file_options.maximum_sample_files = settings.maximum_sample_files;
  file_options.sampled_schema_is_union = settings.sampled_schema_is_union;
}

std::optional<std::pair<Identifier, LogicalType>>
TableFunctionMultiFileWrapper::GetDeclaredOption(const TableFunction& function,
                                                 const Identifier& key) {
  auto& signature = function.GetSignature();
  auto index = signature.GetParameterIndexByName(key);
  if (index.IsValid()) {
    auto& param = signature.GetParameter(index.GetIndex());
    if (param.GetKind() != FunctionParameterKind::KEYWORD_ONLY) {
      return {};
    }
    return std::make_pair(param.GetName(), param.GetType());
  }
  auto option_schema = signature.GetTypedKwargs();
  auto option = option_schema ? option_schema->Find(key) : nullptr;
  if (!option) {
    return {};
  }
  return std::make_pair(option->name, option->type);
}

bool TableFunctionMultiFileWrapper::ParseNamedParameter(
  const Identifier& key, const Value& val,
  TableFunctionFileReaderOptions& options) const {
  auto declared_option = GetDeclaredOption(function, key);
  if (!declared_option) {
    return false;
  }
  // under the name of the option, whichever alias was used
  options.named_parameters[declared_option->first] = val;
  return true;
}

bool TableFunctionMultiFileWrapper::ParseOption(
  const Identifier& key, const Value& val, MultiFileOptions& file_options,
  TableFunctionFileReaderOptions& options) const {
  if (!ParseNamedParameter(key, val, options)) {
    return false;
  }
  if (!settings.sample_files_parameter.empty() &&
      key == settings.sample_files_parameter) {
    // this parameter of the wrapped function also sets how many files are
    // sampled to determine the schema - a value we cannot use is left to the
    // function to report, in its own words, when it binds
    file_options.TrySetMaximumSampleFiles(val);
  }
  return true;
}

bool TableFunctionMultiFileWrapper::ParseCopyOption(
  const Identifier& key, const std::vector<Value>& values,
  TableFunctionFileReaderOptions& options) const {
  auto declared_option = GetDeclaredOption(function, key);
  if (!declared_option) {
    return false;
  }
  return ParseNamedParameter(
    key, CopyOptionValue(key, declared_option->second, values), options);
}

Value TableFunctionMultiFileWrapper::CopyOptionValue(
  const Identifier& key, const LogicalType& type,
  const std::vector<Value>& values) {
  if (type.id() == LogicalTypeId::LIST ||
      (type.id() == LogicalTypeId::ANY && values.size() != 1)) {
    // COPY passes the elements of a list-valued option as separate values - an
    // option that takes any value is given the list as-is, so that it can
    // report what it expected itself
    return ConvertVectorToValue(values);
  }
  if (values.size() > 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("COPY parameter ", SQLQuotedIdentifier::ToString(key),
              " expects a single argument"));
  }
  if (values.empty()) {
    // a bare option is a shorthand for setting a flag - only boolean parameters
    // can be given like that
    if (type.id() != LogicalTypeId::BOOLEAN) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
        ERR_MSG("COPY parameter ", SQLQuotedIdentifier::ToString(key),
                " expects a single argument"));
    }
    return Value::BOOLEAN(true);
  }
  if (type.id() == LogicalTypeId::ANY || values[0].type() == type) {
    return values[0];
  }
  return values[0].DefaultCastAs(type);
}

void TableFunctionMultiFileWrapper::FinalizeCopyBind(
  TableFunctionFileReaderOptions& options,
  const std::vector<Identifier>& expected_names,
  const std::vector<LogicalType>& expected_types) const {
  // COPY takes its columns from the target table - read every file using those
  // columns
  options.expected_names = expected_names;
  options.expected_types = expected_types;
  options.copy_rules = copy_rules;
}

std::unique_ptr<TableFunctionData>
TableFunctionMultiFileWrapper::InitializeBindData(
  std::unique_ptr<TableFunctionFileReaderOptions> options) const {
  auto result = std::make_unique<TableFunctionMultiFileData>();
  // the options carry the expected schema when it is known upfront (COPY takes
  // it from the target table)
  result->options = std::move(*options);
  return std::move(result);
}

optional_idx TableFunctionMultiFileWrapper::MaxThreads(
  ClientContext& context, const MultiFileBindData& bind_data,
  const MultiFileGlobalState& global_state, FileExpandResult expand_result) {
  if (expand_result == FileExpandResult::MULTIPLE_FILES) {
    // with multiple files the multi file reader parallelizes over the files
    return optional_idx();
  }
  // a single file - the parallelism is entirely determined by the wrapped
  // function
  if (global_state.readers.empty() ||
      global_state.readers[0]->file_state != MultiFileFileState::OPEN) {
    // the file has not been opened yet - we cannot know how many threads it
    // wants
    return optional_idx();
  }
  return downCast<TableFunctionFileReader>(*global_state.readers[0]->reader)
    .MaxThreads(context, *global_state.global_state);
}

void TableFunctionMultiFileWrapper::CombineSchemas(
  ClientContext& context,
  std::span<const std::shared_ptr<BaseUnionData>> union_data,
  const MultiFileOptions& file_options, std::vector<LogicalType>& return_types,
  std::vector<Identifier>& names) {
  schema_combined = true;
  // combine the types of the files by name - the function can replace or adjust
  // the result
  NameIndex union_names;
  for (auto& data : union_data) {
    UnionByName::CombineUnionTypes(data->names, data->types, return_types,
                                   names, union_names);
  }
  if (settings.combine_schema) {
    std::vector<std::reference_wrapper<const FunctionData>> bind_data;
    bool have_all_bind_data = true;
    for (auto& data : union_data) {
      auto& function_data = downCast<TableFunctionUnionData>(*data).bind_data;
      if (!function_data) {
        have_all_bind_data = false;
        break;
      }
      bind_data.emplace_back(*function_data);
    }
    if (have_all_bind_data) {
      // when the function returns bind data, every file is read using it -
      // otherwise the files are bound individually and reconciled with the
      // schema below
      TableFunctionCombineSchemaInput input(
        bind_data, file_options.union_by_name,
        file_options.union_by_name ||
          union_data.size() < file_options.maximum_sample_files);
      combined_bind_data =
        settings.combine_schema(context, input, return_types, names);
    }
  }
  combined_names = names;
  combined_types = return_types;
  if (combined_bind_data) {
    // every file is re-bound against the schema the function combined - what
    // they bound to on their own is stale
    ReleaseBindData(union_data);
  }
}

void TableFunctionMultiFileWrapper::GetVirtualColumns(
  ClientContext& context, MultiFileBindData& bind_data,
  virtual_column_map_t& result) {
  if (!function.get_virtual_columns) {
    return;
  }
  // the virtual columns of the scan are those the wrapped function can produce
  // for a file of it
  auto& data = downCast<TableFunctionMultiFileData>(*bind_data.bind_data);
  for (auto& entry : function.get_virtual_columns(
         context, data.options.schema_bind_data.get())) {
    result.insert(entry);
  }
}

void TableFunctionMultiFileWrapper::FinalizeBindData(
  MultiFileBindData& multi_file_data) {
  if (!multi_file_data.file_options.schema.empty()) {
    // the schema was given up front, so BindReader never ran to find out
    // whether the scan reads several files
    auto& data =
      downCast<TableFunctionMultiFileData>(*multi_file_data.bind_data);
    data.options.multi_file_scan =
      multi_file_data.file_list->GetExpandResult() ==
      FileExpandResult::MULTIPLE_FILES;
    return;
  }
  if (!schema_combined || !combined_bind_data) {
    // either the schema comes from a single file, or the schemas were combined
    // by type. In the latter case every file is bound on its own and the column
    // mapper reconciles it with the combined schema - only a schema the
    // function combined itself can be used to read every file
    return;
  }
  auto& data = downCast<TableFunctionMultiFileData>(*multi_file_data.bind_data);
  data.options.expected_names = std::move(combined_names);
  data.options.expected_types = std::move(combined_types);
  data.options.schema_bind_data = std::move(combined_bind_data);
  // the readers that were opened to combine the schemas were bound before the
  // combined schema was known - release them so that every file is bound
  // against the combined schema instead
  multi_file_data.union_readers.clear();
  if (multi_file_data.initial_reader) {
    data.cardinality =
      downCast<TableFunctionFileReader>(*multi_file_data.initial_reader)
        .GetCardinality();
    multi_file_data.initial_reader = nullptr;
  }
}

//! Drop the per-file bind data of a scan whose schema the function combined
//! itself - every file is re-bound against that combined schema, so what the
//! files bound to on their own is of no use anymore
void TableFunctionMultiFileWrapper::ReleaseBindData(
  std::span<const std::shared_ptr<BaseUnionData>> union_data) {
  for (auto& data : union_data) {
    downCast<TableFunctionUnionData>(*data).bind_data.reset();
  }
}

void TableFunctionMultiFileWrapper::SetColumnType(MultiFileBindData& bind_data,
                                                  idx_t column,
                                                  const LogicalType& type) {
  bind_data.types[column] = type;
  bind_data.columns[column] = MultiFileColumnDefinition::CreateFromNameAndType(
    bind_data.names[column], type);
  if (!bind_data.reader_bind.schema.empty()) {
    bind_data.reader_bind.schema[column].type = type;
  }
  auto& options =
    downCast<TableFunctionMultiFileData>(*bind_data.bind_data).options;
  if (column < options.expected_types.size()) {
    options.expected_types[column] = type;
  }
}

void TableFunctionMultiFileWrapper::BindReader(
  ClientContext& context, std::vector<LogicalType>& return_types,
  std::vector<Identifier>& names, MultiFileBindData& bind_data) {
  auto& data = downCast<TableFunctionMultiFileData>(*bind_data.bind_data);
  // whether the scan reads several files. The file list is only asked here,
  // where it has been created and is about to be read anyway - a list that is
  // built lazily is not ready to be expanded any earlier
  data.options.multi_file_scan =
    bind_data.file_list->GetExpandResult() == FileExpandResult::MULTIPLE_FILES;
  if (data.HasExpectedSchema()) {
    // the schema is already known (COPY) - there is no need to sample any files
    // to determine it
    bind_data.file_options.maximum_sample_files = 1;
  }
  bind_data.reader_bind = bind_data.multi_file_reader->BindReader(
    context, return_types, names, *bind_data.file_list, bind_data, data.options,
    bind_data.file_options);
  if (!schema_combined && !data.HasExpectedSchema() &&
      bind_data.initial_reader) {
    // the schema was taken from a single file - read every other file the same
    // way that file is read
    auto& reader = downCast<TableFunctionFileReader>(*bind_data.initial_reader);
    data.options.expected_names = reader.names;
    data.options.expected_types = reader.types;
    data.options.schema_bind_data = reader.bind_data;
  }
}

std::unique_ptr<GlobalTableFunctionState>
TableFunctionMultiFileWrapper::InitializeGlobalState(
  ClientContext&, MultiFileBindData&, MultiFileGlobalState& global_state) {
  auto result = std::make_unique<TableFunctionMultiFileGlobalState>();
  result->op = global_state.op;
  result->files = global_state.file_list;
  return std::move(result);
}

std::unique_ptr<LocalTableFunctionState>
TableFunctionMultiFileWrapper::InitializeLocalState(ClientContext& context,
                                                    GlobalTableFunctionState&) {
  return std::make_unique<TableFunctionMultiFileLocalState>(context);
}

const FunctionData* TableFunctionMultiFileData::FileBindData(
  const MultiFileBindData& bind_data) {
  auto& data = downCast<TableFunctionMultiFileData>(*bind_data.bind_data);
  if (data.options.schema_bind_data) {
    return data.options.schema_bind_data.get();
  }
  if (bind_data.union_readers.empty()) {
    return nullptr;
  }
  return downCast<TableFunctionUnionData>(*bind_data.union_readers.front())
    .bind_data.get();
}

bool TableFunctionMultiFileWrapper::SupportsReadAhead(
  const MultiFileBindData& bind_data) const {
  if (!settings.supports_read_ahead || !settings.schedule_io) {
    return false;
  }
  return settings.supports_read_ahead(
    TableFunctionMultiFileData::FileBindData(bind_data));
}

TaskSchedulerType TableFunctionMultiFileWrapper::LookupPool(
  ClientContext& context, const MultiFileBindData& bind_data) const {
  return settings.lookup_is_io && SupportsReadAhead(bind_data)
           ? TaskScheduler::QueryAsyncPool(context)
           : TaskSchedulerType::REGULAR;
}

void TableFunctionMultiFileWrapper::CollectMetrics(ClientContext& context,
                                                   MultiFileGlobalState& gstate,
                                                   OperatorMetrics& metrics) {
  auto& scan_state =
    downCast<TableFunctionMultiFileGlobalState>(*gstate.global_state);
  {
    // collect what the files that are still open have counted so far
    absl::MutexLock guard(gstate.lock);
    for (auto& reader_data : gstate.readers) {
      // a file that is still being opened has its reader assigned under its own
      // lock - skip it until it is open
      if (!reader_data) {
        continue;
      }
      auto reader = reader_data->file_state == MultiFileFileState::OPEN
                      ? reader_data->reader
                      : reader_data->closed_reader.lock();
      if (reader) {
        downCast<TableFunctionFileReader>(*reader).CollectMetrics(context,
                                                                  scan_state);
      }
    }
  }
  absl::MutexLock metrics_guard(scan_state.metrics_lock);
  // the row groups scanned are handed over once - the profiler sums what every
  // thread reports
  metrics.row_groups_scanned += scan_state.collected_scanned;
  scan_state.collected_scanned = 0;
  // the size of the scan is reported as-is - it is not summed across the
  // threads that report it
  metrics.total_row_groups_to_scan = scan_state.collected_total;
}

static optional_ptr<const FunctionData> SchemaFileBindData(
  const MultiFileBindData& bind_data) {
  auto& data = downCast<TableFunctionMultiFileData>(*bind_data.bind_data);
  if (data.options.schema_bind_data) {
    return data.options.schema_bind_data.get();
  }
  if (!bind_data.union_readers.empty()) {
    return downCast<TableFunctionUnionData>(*bind_data.union_readers[0])
      .bind_data.get();
  }
  return nullptr;
}

bool TableFunctionMultiFileWrapper::SupportsLookup(
  const MultiFileBindData& bind_data, TableFunctionLookupInfo& info) const {
  info.row_storage = settings.row_storage;
  info.row_id_names = settings.row_id_names;
  return settings.lookup &&
         (!settings.supports_lookup ||
          settings.supports_lookup(SchemaFileBindData(bind_data)));
}

void TableFunctionMultiFileWrapper::FinishReading(
  ClientContext& context, GlobalTableFunctionState&,
  LocalTableFunctionState& lstate_p) {
  auto& lstate = downCast<TableFunctionMultiFileLocalState>(lstate_p);
  if (!lstate.reader || !lstate.local_state) {
    return;
  }
  downCast<TableFunctionFileReader>(*lstate.reader)
    .FinishBatch(context, *lstate.local_state);
}

std::shared_ptr<BaseFileReader> TableFunctionMultiFileWrapper::CreateReader(
  ClientContext& context, const OpenFileInfo& file,
  const TableFunctionFileReaderOptions& options,
  const MultiFileOptions& file_options) const {
  auto result = std::make_shared<TableFunctionFileReader>(info, file);
  // this overload binds a file only to determine the schema of the scan - the
  // file is read by a reader of its own
  result->BindFunction(context, options, file_options, true);
  return std::move(result);
}

std::shared_ptr<BaseFileReader> TableFunctionMultiFileWrapper::CreateReader(
  ClientContext& context, GlobalTableFunctionState&, const OpenFileInfo& file,
  idx_t, const MultiFileBindData& bind_data) {
  auto& data = downCast<TableFunctionMultiFileData>(*bind_data.bind_data);
  auto result = std::make_shared<TableFunctionFileReader>(info, file);
  result->BindFunction(context, data.options, bind_data.file_options);
  return std::move(result);
}

std::shared_ptr<BaseFileReader> TableFunctionMultiFileWrapper::CreateReader(
  ClientContext& context, GlobalTableFunctionState&, BaseUnionData& union_data,
  const MultiFileBindData& bind_data) {
  auto& data = downCast<TableFunctionMultiFileData>(*bind_data.bind_data);
  auto& union_entry = downCast<TableFunctionUnionData>(union_data);
  auto result =
    std::make_shared<TableFunctionFileReader>(info, union_data.file);
  // this file was already bound to combine the schemas - the bind can reuse
  // what that read from the file
  result->BindFunction(context, data.options, bind_data.file_options, false,
                       union_entry.bind_data.get());
  return std::move(result);
}

std::unique_ptr<NodeStatistics> TableFunctionMultiFileWrapper::GetCardinality(
  ClientContext& context, const MultiFileBindData& bind_data,
  idx_t file_count) {
  auto& data = downCast<TableFunctionMultiFileData>(*bind_data.bind_data);
  auto cardinality = data.cardinality;
  if (bind_data.initial_reader) {
    cardinality = downCast<TableFunctionFileReader>(*bind_data.initial_reader)
                    .GetCardinality();
  }
  if (!cardinality.IsValid()) {
    return nullptr;
  }
  auto result =
    std::make_unique<NodeStatistics>(cardinality.GetIndex() * file_count);
  const auto listed = bind_data.file_list->GetFileCount(0);
  if (settings.whole_file_column.IsValid() &&
      listed.type == FileExpansionType::ALL_FILES_EXPANDED) {
    result->has_max_cardinality = true;
    result->max_cardinality = listed.count;
  }
  return result;
}

}  // namespace duckdb
