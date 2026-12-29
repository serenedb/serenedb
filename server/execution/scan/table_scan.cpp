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

#include "server/execution/scan/table_scan.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>

#include <utility>

#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/scan/execution_strategy.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {

PhysicalTableScan::PhysicalTableScan(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  BoundTableFunction function_p, std::unique_ptr<FunctionData> bind_data_p,
  std::vector<LogicalType> returned_types_p,
  std::vector<ColumnIndex> column_ids_p, std::vector<idx_t> projection_ids_p,
  std::vector<std::string> names_p,
  std::unique_ptr<TableFilterSet> table_filters_p, idx_t estimated_cardinality,
  ExtraOperatorInfo extra_info_p, std::vector<Value> parameters_p,
  virtual_column_map_t virtual_columns_p)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::TABLE_SCAN,
                     std::move(types), estimated_cardinality),

    function(std::move(function_p)),
    bind_data(std::move(bind_data_p)),
    returned_types(std::move(returned_types_p)),
    column_ids(std::move(column_ids_p)),
    projection_ids(std::move(projection_ids_p)),
    names(std::move(names_p)),
    table_filters(std::move(table_filters_p)),
    extra_info(std::move(extra_info_p)),
    parameters(std::move(parameters_p)),
    virtual_columns(std::move(virtual_columns_p)) {
  if (extra_info.sample_options) {
    physical_plan.AddSample(*extra_info.sample_options);
  }
}

class TableScanGlobalSourceState : public GlobalSourceState {
 public:
  TableScanGlobalSourceState(ClientContext& context,
                             const PhysicalTableScan& op_p,
                             const OperatorPartitionInfo& partition_info_p)
    : op(op_p), partition_info(partition_info_p) {
    physical_table_scan_execution_strategy =
      SDB_FAILURE_ARMED("synchronous_table_scan")
        ? PhysicalTableScanExecutionStrategy::SYNCHRONOUS
        : PhysicalTableScanExecutionStrategy::DEFAULT;
    InitializeFunction(context);
    if (op.function.in_out_function) {
      // this is an in-out function, we need to setup the input chunk
      std::vector<LogicalType> input_types;
      for (auto& param : op.parameters) {
        input_types.push_back(param.type());
      }
      input_chunk.Initialize(BufferAllocator::Get(context), input_types);
      for (idx_t c = 0; c < op.parameters.size(); c++) {
        input_chunk.data[c].Reference(op.parameters[c], count_t(1));
      }
    }
  }

  PhysicalTableScanExecutionStrategy physical_table_scan_execution_strategy;
  bool in_out_final = false;
  const PhysicalTableScan& op;
  const OperatorPartitionInfo partition_info;
  idx_t max_threads = 0;
  //! Combined dynamic table filters - before global_state, which references
  //! them during teardown
  std::unique_ptr<TableFilterSet> table_filters;
  std::unique_ptr<TableFunctionInitInput> local_input;
  std::unique_ptr<GlobalTableFunctionState> global_state;
  DataChunk input_chunk;

  optional_ptr<TableFilterSet> GetTableFilters() const {
    return table_filters ? table_filters.get() : op.table_filters.get();
  }
  idx_t MaxThreads() override { return max_threads; }

  bool SupportsReuse() const override { return true; }

  void Reset(ClientContext& context) override {
    InitializeFunction(context);
    in_out_final = false;
    GlobalSourceState::Reset(context);
  }

 private:
  void InitializeFunction(ClientContext& context) {
    global_state.reset();
    local_input.reset();
    table_filters.reset();
    if (op.dynamic_filters && op.dynamic_filters->HasFilters()) {
      table_filters =
        op.dynamic_filters->GetFinalTableFilters(op, op.table_filters.get());
    }
    if (op.function.init_local) {
      local_input = std::make_unique<TableFunctionInitInput>(
        op.bind_data.get(), op.column_ids, op.projection_ids, GetTableFilters(),
        op.extra_info.sample_options, &op);
      local_input->scope = op.scope.get();
    }
    if (!op.function.init_global) {
      max_threads = 1;
      return;
    }
    TableFunctionInitInput input(op.bind_data.get(), op.column_ids,
                                 op.projection_ids, GetTableFilters(),
                                 op.extra_info.sample_options, &op);
    input.partition_info = &partition_info;
    input.scope = op.scope.get();
    input.row_limit = op.row_limit;
    global_state = op.function.init_global(context, input);
    max_threads = global_state ? global_state->MaxThreads() : 0;
  }
};

class TableScanLocalSourceState : public LocalSourceState {
 public:
  TableScanLocalSourceState(ExecutionContext& context,
                            TableScanGlobalSourceState& gstate,
                            const PhysicalTableScan& op_p)
    : op(op_p) {
    Initialize(context, gstate);
  }

  const PhysicalTableScan& op;
  std::unique_ptr<LocalTableFunctionState> local_state;

  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSourceState& gstate) override {
    Initialize(context, downCast<TableScanGlobalSourceState>(gstate));
  }

 private:
  void Initialize(ExecutionContext& context,
                  TableScanGlobalSourceState& gstate) {
    local_state.reset();
    if (op.function.init_local) {
      local_state = op.function.init_local(context, *gstate.local_input,
                                           gstate.global_state.get());
    }
  }
};

std::unique_ptr<LocalSourceState> PhysicalTableScan::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  return std::make_unique<TableScanLocalSourceState>(
    context, downCast<TableScanGlobalSourceState>(gstate), *this);
}

std::unique_ptr<GlobalSourceState> PhysicalTableScan::GetGlobalSourceState(
  ClientContext& context) const {
  return GetGlobalSourceState(context,
                              OperatorPartitionInfo::NoPartitionInfo());
}

std::unique_ptr<GlobalSourceState> PhysicalTableScan::GetGlobalSourceState(
  ClientContext& context, const OperatorPartitionInfo& partition_info) const {
  return std::make_unique<TableScanGlobalSourceState>(context, *this,
                                                      partition_info);
}

static void ValidateAsyncStrategyResult(
  const PhysicalTableScanExecutionStrategy& strategy,
  const AsyncResultsExecutionMode& execution_mode_pre,
  const AsyncResultsExecutionMode& execution_mode_post,
  const AsyncResultType& result_pre, const AsyncResultType& result_post,
  const idx_t output_chunk_size) {
  auto execution_mode_pre_computed =
    AsyncResult::ConvertToAsyncResultExecutionMode(strategy);
  if (execution_mode_pre_computed != execution_mode_pre) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("ValidateAsyncStrategyResult: invalid conversion "
                            "PhysicalTableScanExecutionStrategy to "
                            "AsyncResultsExecutionMode, from '",
                            magic_enum::enum_name(strategy), "', to '",
                            magic_enum::enum_name(execution_mode_pre), "'"));
  }

  if (execution_mode_pre != execution_mode_post) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("ValidateAsyncStrategyResult: results_execution_mode changed "
              "within table API's `function` call, before '",
              magic_enum::enum_name(execution_mode_pre), "', after '",
              magic_enum::enum_name(execution_mode_post), "'"));
  }
  if (result_pre != AsyncResultType::IMPLICIT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("ValidateAsyncStrategyResult: async_result is "
                            "supposed to be IMPLICIT, was '",
                            magic_enum::enum_name(result_pre),
                            "', before table API's `function` call"));
  }
  switch (strategy) {
    case PhysicalTableScanExecutionStrategy::SYNCHRONOUS:
      switch (result_post) {
        case AsyncResultType::INVALID:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG("ValidateAsyncStrategyResult: found INVALID"));
        case AsyncResultType::BLOCKED:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG("ValidateAsyncStrategyResult: found BLOCKED"));
        case AsyncResultType::FINISHED:
          if (output_chunk_size > 0) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                            ERR_MSG("ValidateAsyncStrategyResult: found "
                                    "FINISHED with non-empty chunk"));
          }
          break;
        case AsyncResultType::HAVE_MORE_OUTPUT:
          if (output_chunk_size == 0) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                            ERR_MSG("ValidateAsyncStrategyResult: found "
                                    "HAVE_MORE_OUTPUT with empty chunk"));
          }
          break;
        case AsyncResultType::IMPLICIT:
          break;
      }
      break;
    default:
      if (result_post == AsyncResultType::BLOCKED) {
        if (output_chunk_size > 0) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("ValidateAsyncStrategyResult: found BLOCKED "
                                  "with non-empty chunk"));
        }
      }
      break;
  }
}

SourceResultType PhysicalTableScan::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  D_ASSERT(!column_ids.empty());
  auto& g_state = downCast<TableScanGlobalSourceState>(input.global_state);
  auto& l_state = downCast<TableScanLocalSourceState>(input.local_state);

  TableFunctionInput data(bind_data.get(), l_state.local_state.get(),
                          g_state.global_state.get());
  if (input.interrupt_state.CanCallback()) {
    data.interrupt_state = &input.interrupt_state;
  }

  if (function.function) {
    data.async_result = AsyncResultType::IMPLICIT;
    data.blockable = &g_state;
    data.enough_rows = g_state.enough_rows;
    data.bound_keeper = context.bound_keeper;

    const auto initial_async_result = data.async_result.GetResultType();
    const auto execution_strategy =
      g_state.physical_table_scan_execution_strategy;
    const auto input_execution_mode =
      AsyncResult::ConvertToAsyncResultExecutionMode(execution_strategy);
    data.results_execution_mode = input_execution_mode;

    // Actually call the function
    function.function(context.client, data, chunk);

    const auto output_async_result = data.async_result.GetResultType();

    // Compare and check whether state before and after function.function call
    // is compatible, will throw in case of inconsistencies
    ValidateAsyncStrategyResult(
      execution_strategy, input_execution_mode, data.results_execution_mode,
      initial_async_result, output_async_result, chunk.size());

    // Handle results
    if (output_async_result == AsyncResultType::BLOCKED) {
      if (!data.async_result.HasTasks()) {
        // the function parked
        return SourceResultType::BLOCKED;
      }
      if (input.interrupt_state.CanCallback()) {
        absl::MutexLock guard(g_state.lock);
        if (g_state.CanBlock()) {
          data.async_result.ScheduleTasks(input.interrupt_state,
                                          context.pipeline->executor);
          return SourceResultType::BLOCKED;
        }
      }
      data.async_result.ExecuteTasksSynchronously();
      return SourceResultType::HAVE_MORE_OUTPUT;
    }
    return AsyncResult::GetSourceResultType(output_async_result, chunk.size());
  }

  if (g_state.in_out_final) {
    function.in_out_function_final(context, data, chunk);
  }
  switch (function.in_out_function(context, data, g_state.input_chunk, chunk)) {
    case OperatorResultType::BLOCKED: {
      absl::MutexLock guard(g_state.lock);
      return g_state.BlockSource(input.interrupt_state);
    }
    default:
      // FIXME: Handling for other cases (such as NEED_MORE_INPUT) breaks
      // current functionality and extensions that might be relying on current
      // behaviour. Needs a rework that is not in scope
      break;
  }

  if (chunk.size() == 0 && function.in_out_function_final) {
    function.in_out_function_final(context, data, chunk);
    g_state.in_out_final = true;
  }
  return chunk.size() == 0 ? SourceResultType::FINISHED
                           : SourceResultType::HAVE_MORE_OUTPUT;
}

ProgressData PhysicalTableScan::GetProgress(ClientContext& context,
                                            GlobalSourceState& gstate_p) const {
  auto& gstate = downCast<TableScanGlobalSourceState>(gstate_p);
  ProgressData res;
  if (function.table_scan_progress) {
    double table_progress = function.table_scan_progress(
      context, bind_data.get(), gstate.global_state.get());
    if (table_progress < 0.0) {
      res.SetInvalid();
    } else {
      res.done = table_progress;
      res.total = 100.0;
      // Assume cardinality is always 1e3
      res.Normalize(1e3);
    }
  } else {
    // if table_scan_progress is not implemented we don't support this function
    // yet in the progress bar
    res.SetInvalid();
  }
  return res;
}

bool PhysicalTableScan::SupportsPartitioning(
  const OperatorPartitionInfo& partition_info) const {
  if (!function.get_partition_data) {
    return false;
  }
  // FIXME: actually check if partition info is supported
  return partition_info.any_batch_order ||
         function.order_preservation_type != OrderPreservationType::NO_ORDER;
}

OperatorPartitionData PhysicalTableScan::GetPartitionData(
  ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate_p,
  LocalSourceState& lstate, const OperatorPartitionInfo& partition_info) const {
  D_ASSERT(SupportsPartitioning(partition_info));
  D_ASSERT(function.get_partition_data);
  auto& gstate = downCast<TableScanGlobalSourceState>(gstate_p);
  auto& state = downCast<TableScanLocalSourceState>(lstate);
  TableFunctionGetPartitionInput input(bind_data.get(), state.local_state.get(),
                                       gstate.global_state.get(),
                                       partition_info);
  return function.get_partition_data(context.client, input);
}

std::string PhysicalTableScan::GetName() const {
  return absl::AsciiStrToUpper(function.GetName().GetIdentifierName());
}

void AddProjectionNames(const ColumnIndex& index, const std::string& name,
                        const LogicalType& type, std::string& result) {
  if (!index.HasChildren()) {
    // base case - no children projected out
    absl::StrAppend(&result, result.empty() ? "" : "\n", name);
    return;
  }

  if (type.id() == LogicalTypeId::STRUCT) {
    auto& child_types = StructType::GetChildTypes(type);
    for (auto& child_index : index.GetChildIndexes()) {
      if (child_index.HasPrimaryIndex()) {
        auto& ele = child_types[child_index.GetPrimaryIndex()];
        AddProjectionNames(
          child_index, absl::StrCat(name, ".", ele.first.GetIdentifierName()),
          ele.second, result);
      } else {
        auto field_type = child_index.HasType() ? child_index.GetType()
                                                : LogicalType::VARIANT();
        AddProjectionNames(child_index,
                           absl::StrCat(name, ".", child_index.GetFieldName()),
                           field_type, result);
      }
    }
  } else if (type.id() == LogicalTypeId::VARIANT) {
    for (auto& child_index : index.GetChildIndexes()) {
      D_ASSERT(!child_index.HasPrimaryIndex());
      auto field_type =
        child_index.HasType() ? child_index.GetType() : LogicalType::VARIANT();
      AddProjectionNames(child_index,
                         absl::StrCat(name, ".", child_index.GetFieldName()),
                         field_type, result);
    }
  } else {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Unexpected type (", type.ToString(), ") in AddProjectionNames"));
  }
}

std::string PhysicalTableScan::GetFilterInfo(
  const TableFilterSet& filter_set) const {
  std::string filters_info;
  bool first_item = true;
  for (auto& f : filter_set) {
    auto filter_idx = f.GetIndex();
    auto& filter = downCast<ExpressionFilter>(f.Filter());
    if (filter_idx < column_ids.size()) {
      auto& column_id = column_ids[filter_idx];
      const auto col_id = column_id.GetPrimaryIndex();
      if (IsVirtualColumn(col_id)) {
        auto entry = virtual_columns.find(col_id);
        if (entry == virtual_columns.end()) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Virtual column not found"));
        }
        absl::StrAppend(
          &filters_info, first_item ? "" : "\n",
          filter.ToString(entry->second.name.GetIdentifierName()));
      } else {
        auto column_name = column_id.GetName(names[col_id]);
        absl::StrAppend(&filters_info, first_item ? "" : "\n",
                        filter.ToString(column_name));
      }
      first_item = false;
    }
  }
  return filters_info;
}

template<typename MAP>
void PhysicalTableScan::AddScanParams(MAP& result) const {
  if (function.projection_pushdown && !result.contains("Projections")) {
    std::string projections;
    idx_t projected_column_count =
      function.filter_prune ? projection_ids.size() : column_ids.size();
    for (idx_t i = 0; i < projected_column_count; i++) {
      auto base_index = function.filter_prune ? projection_ids[i] : i;
      auto& column_index = column_ids[base_index];
      auto column_id = column_index.GetPrimaryIndex();
      if (column_id >= names.size()) {
        continue;
      }
      AddProjectionNames(column_index, names[column_id],
                         returned_types[column_id], projections);
    }
    result["Projections"] = std::move(projections);
  }
  std::string column_filter;
  std::string dynamic_column_filter;
  if (function.filter_pushdown && table_filters) {
    column_filter = GetFilterInfo(*table_filters);
  }
  if (function.filter_pushdown && dynamic_filters &&
      dynamic_filters->HasFilters()) {
    dynamic_column_filter =
      GetFilterInfo(*dynamic_filters->GetFinalTableFilters(*this, nullptr));
  }
  if (result.contains("Index Filter") &&
      (!column_filter.empty() || !dynamic_column_filter.empty())) {
    // Keep the filter entries adjacent: splice the table-filter entries in
    // right after the function-provided "Index Filter" entry.
    MAP reordered;
    for (auto& entry : result) {
      reordered[entry.first] = std::move(entry.second);
      if (entry.first == "Index Filter") {
        if (!column_filter.empty()) {
          reordered["Column Filter"] = std::move(column_filter);
        }
        if (!dynamic_column_filter.empty()) {
          reordered["Dynamic Column Filter"] = std::move(dynamic_column_filter);
        }
      }
    }
    result = std::move(reordered);
  } else {
    if (!column_filter.empty()) {
      result["Column Filter"] = std::move(column_filter);
    }
    if (!dynamic_column_filter.empty()) {
      result["Dynamic Column Filter"] = std::move(dynamic_column_filter);
    }
  }

  if (extra_info.sample_options) {
    result["Sample Method"] = absl::StrCat(
      "System: ", extra_info.sample_options->sample_size.ToString(),
      extra_info.sample_options->is_percentage ? "%" : " rows");
  }
  if (!extra_info.file_filters.empty()) {
    result["File Filters"] = extra_info.file_filters;
    if (extra_info.filtered_files.IsValid() &&
        extra_info.total_files.IsValid()) {
      result["Scanning Files"] =
        absl::StrCat(extra_info.filtered_files.GetIndex(), "/",
                     extra_info.total_files.GetIndex());
    }
  }

  SetEstimatedCardinality(result, estimated_cardinality);
}

TableFunctionToStringInput PhysicalTableScan::MakeToStringInput() const {
  TableFunctionToStringInput input(function, bind_data.get());
  input.projected_column_ids = &column_ids;
  input.projection_ids = &projection_ids;
  input.projected_names = &names;
  input.projected_types = &returned_types;
  input.filters = table_filters.get();
  input.projected_filter_prune = function.filter_prune;
  return input;
}

InsertionOrderPreservingMap<std::string> PhysicalTableScan::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  if (function.to_string) {
    auto input = MakeToStringInput();
    auto to_string_result = function.to_string(input);
    for (auto& it : to_string_result) {
      result[it.first] = std::move(it.second);
    }
  } else {
    result["Function"] =
      absl::AsciiStrToUpper(function.GetName().GetIdentifierName());
  }
  AddScanParams(result);
  return result;
}

InsertionOrderPreservingMap<ExplainValue> PhysicalTableScan::ParamsToValue()
  const {
  if (!function.to_string_value) {
    return PhysicalOperator::ParamsToValue();
  }
  auto input = MakeToStringInput();
  auto result = function.to_string_value(input);
  AddScanParams(result);
  return result;
}

bool PhysicalTableScan::Equals(const PhysicalOperator& other_p) const {
  if (type != other_p.type) {
    return false;
  }
  auto& other = downCast<PhysicalTableScan>(other_p);
  if (function != other.function) {
    return false;
  }
  if (column_ids != other.column_ids) {
    return false;
  }
  if (!FunctionData::Equals(bind_data.get(), other.bind_data.get())) {
    return false;
  }
  return true;
}

bool PhysicalTableScan::ParallelSource() const {
  return function.function || function.get_partition_data;
}

TableFunctionParallelism PhysicalTableScan::SourceParallelism() const {
  return function.parallelism;
}

void PhysicalTableScan::GetMetrics(ClientContext& context,
                                   GlobalSourceState& gstate_p,
                                   LocalSourceState& lstate,
                                   OperatorMetrics& operator_metrics) const {
  if (!function.get_metrics) {
    return;
  }
  auto& gstate = downCast<TableScanGlobalSourceState>(gstate_p);
  auto& state = downCast<TableScanLocalSourceState>(lstate);
  TableFunctionGetMetricsInput input(
    context, bind_data.get(), state.local_state.get(),
    gstate.global_state.get(), operator_metrics);
  function.get_metrics(input);
}

}  // namespace duckdb
