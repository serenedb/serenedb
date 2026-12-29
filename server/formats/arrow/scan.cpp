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

#include "server/formats/arrow/scan.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/string_view.h>

#include <string>

#include "iresearch/runtime/settings.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/logical_type_info.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/buffer.hpp"
#include "server/formats/arrow/arrow.hpp"
#include "server/formats/arrow/schema_metadata.hpp"
#include "server/formats/arrow/table_schema.hpp"
#include "server/formats/arrow/type_info.hpp"
#include "server/formats/arrow/wrapper.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/function/table_function.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb {

void ArrowTableFunction::PopulateArrowTableSchema(
  ClientContext& context, ArrowTableSchema& arrow_table,
  const ArrowSchema& arrow_schema) {
  std::vector<std::string> names;
  names.reserve(static_cast<idx_t>(arrow_schema.n_children));
  // We first gather the column names and deduplicate them
  for (idx_t col_idx = 0; col_idx < static_cast<idx_t>(arrow_schema.n_children);
       col_idx++) {
    const auto& schema = *arrow_schema.children[col_idx];
    if (!schema.release) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("arrow_scan: released schema passed"));
    }
    const auto name = absl::NullSafeStringView(schema.name);
    names.push_back(name.empty() ? absl::StrCat("v", col_idx)
                                 : std::string(name));
  }
  QueryResult::DeduplicateColumns(names);

  // We do a second iteration to figure out the arrow types and already set
  // their deduplicated names
  for (idx_t col_idx = 0; col_idx < static_cast<idx_t>(arrow_schema.n_children);
       col_idx++) {
    auto& schema = *arrow_schema.children[col_idx];
    if (!schema.release) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("arrow_scan: released schema passed"));
    }
    auto arrow_type = ArrowType::GetArrowLogicalType(context, schema);
    arrow_table.AddColumn(col_idx, std::move(arrow_type), names[col_idx]);
  }
}

std::unique_ptr<FunctionData> ArrowTableFunction::ArrowScanBindDumb(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto bind_data = ArrowScanBind(context, input, return_types, names);
  auto& arrow_bind_data = downCast<ArrowScanFunctionData>(*bind_data);
  arrow_bind_data.projection_pushdown_enabled = false;
  return bind_data;
}

std::unique_ptr<FunctionData> ArrowTableFunction::ArrowScanBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  if (!input.ref.bind_info) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("arrow_scan requires an ArrowScanFactory bind input"));
  }
  auto factory = downCast<ArrowScanFactory>(input.ref.bind_info);
  auto res = std::make_unique<ArrowScanFunctionData>(std::move(factory));
  res->factory->GetSchema(res->schema_root.arrow_schema);
  PopulateArrowTableSchema(context, res->arrow_table,
                           res->schema_root.arrow_schema);
  names = StringsToIdentifiers(res->arrow_table.GetNames());
  return_types = res->arrow_table.GetTypes();
  res->all_types = return_types;
  if (return_types.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Provided table/dataframe must have at least one column"));
  }
  return std::move(res);
}

std::unique_ptr<ArrowArrayStreamWrapper> ProduceArrowScan(
  const ArrowScanFunctionData& function, std::span<const column_t> column_ids,
  TableFilterSet* filters) {
  //! Generate Projection Pushdown Vector
  ArrowStreamParameters parameters;
  D_ASSERT(!column_ids.empty());
  auto& arrow_types = function.arrow_table.GetColumns();
  for (idx_t idx = 0; idx < column_ids.size(); idx++) {
    auto col_idx = column_ids[idx];
    if (!IsVirtualColumn(col_idx)) {
      auto& schema = *function.schema_root.arrow_schema.children[col_idx];
      arrow_types.at(col_idx)->ThrowIfInvalid();
      const auto name = absl::NullSafeStringView(schema.name);
      parameters.projected_columns.projection_map[idx] = name;
      parameters.projected_columns.columns.emplace_back(name);
      parameters.projected_columns.filter_to_col[idx] = col_idx;
    }
  }
  parameters.filters = function.evaluate_filters ? nullptr : filters;
  return function.factory->ProduceStream(parameters);
}

idx_t ArrowTableFunction::ArrowScanMaxThreads(ClientContext& context,
                                              const FunctionData* bind_data_p) {
  return TaskScheduler::QueryThreads(context);
}

bool ArrowTableFunction::ArrowScanParallelStateNext(
  ClientContext& context, const FunctionData* bind_data_p,
  ArrowScanLocalState& state, ArrowScanGlobalState& parallel_state) {
  absl::MutexLock parallel_lock(parallel_state.main_mutex);
  if (parallel_state.done) {
    return false;
  }
  state.Reset();
  state.batch_index = ++parallel_state.batch_index;

  auto current_chunk = parallel_state.stream->GetNextChunk();
  while (current_chunk->arrow_array.length == 0 &&
         current_chunk->arrow_array.release) {
    current_chunk = parallel_state.stream->GetNextChunk();
  }
  state.chunk = std::move(current_chunk);
  //! have we run out of chunks? we are done
  if (!state.chunk->arrow_array.release) {
    parallel_state.done = true;
    return false;
  }
  state.row_number = parallel_state.next_row_number;
  parallel_state.next_row_number +=
    NumericCast<idx_t>(state.chunk->arrow_array.length);
  return true;
}

std::unique_ptr<GlobalTableFunctionState>
ArrowTableFunction::ArrowScanInitGlobal(ClientContext& context,
                                        TableFunctionInitInput& input) {
  auto& bind_data = downCast<ArrowScanFunctionData>(*input.bind_data);
  auto result = std::make_unique<ArrowScanGlobalState>();
  result->stream =
    ProduceArrowScan(bind_data, input.column_ids, input.filters.get());
  result->max_threads = ArrowScanMaxThreads(context, input.bind_data.get());
  if (!input.projection_ids.empty()) {
    result->projection_ids = input.projection_ids;
    for (const auto& col_idx : input.column_ids) {
      if (col_idx == COLUMN_IDENTIFIER_ROW_ID) {
        result->scanned_types.emplace_back(LogicalType::ROW_TYPE);
      } else {
        result->scanned_types.push_back(bind_data.all_types[col_idx]);
      }
    }
  }
  return std::move(result);
}

static void InitializeScanFilters(ClientContext& context,
                                  TableFunctionInitInput& input,
                                  const ArrowScanFunctionData& bind_data,
                                  ArrowScanLocalState& state) {
  idx_t arrow_column = 0;
  for (auto column_id : state.column_ids) {
    state.arrow_columns.push_back(
      IsVirtualColumn(column_id) ? DConstants::INVALID_INDEX : arrow_column++);
  }
  state.filtered_columns.assign(state.column_ids.size(), false);
  if (!input.filters) {
    return;
  }
  auto& file_input = TableFunctionFileInitInput::Get(input);
  state.scan_filters.Initialize(context, input.filters.get());
  for (auto& entry : *input.filters) {
    state.filtered_columns[entry.GetIndex().GetIndex()] = true;
  }
  if (state.scan_filters.Empty()) {
    return;
  }
  if (!file_input.expression_map) {
    return;
  }
  auto& arrow_types = bind_data.arrow_table.GetColumns();
  for (auto& entry : *file_input.expression_map) {
    auto expression = std::make_unique<ArrowScanExpression>();
    expression->executor =
      std::make_unique<ExpressionExecutor>(context, *entry.second.expression);
    std::vector<LogicalType> input_types;
    for (auto& column_index : entry.second.column_indexes) {
      input_types.push_back(
        arrow_types.at(column_index.GetPrimaryIndex())->GetDuckType(true));
    }
    expression->input.Initialize(context, input_types);
    state.column_expressions.emplace(entry.first.GetIndex(),
                                     std::move(expression));
  }
}

std::unique_ptr<ArrowScanLocalState>
ArrowTableFunction::ArrowScanCreateLocalState(ClientContext& context,
                                              TableFunctionInitInput& input) {
  auto result = std::make_unique<ArrowScanLocalState>(
    std::make_unique<ArrowArrayWrapper>(), context);
  result->column_ids = input.column_ids;
  result->filters = input.filters.get();
  auto& bind_data = downCast<ArrowScanFunctionData>(*input.bind_data);
  if (!bind_data.projection_pushdown_enabled) {
    result->column_ids.clear();
  } else if (bind_data.evaluate_filters) {
    InitializeScanFilters(context, input, bind_data, *result);
  }
  return result;
}

std::unique_ptr<LocalTableFunctionState>
ArrowTableFunction::ArrowScanInitLocalInternal(
  ClientContext& context, TableFunctionInitInput& input,
  GlobalTableFunctionState* global_state_p) {
  auto& global_state = downCast<ArrowScanGlobalState>(*global_state_p);
  auto result = ArrowScanCreateLocalState(context, input);
  auto& bind_data = downCast<ArrowScanFunctionData>(*input.bind_data);
  if (bind_data.projection_pushdown_enabled && !input.projection_ids.empty()) {
    result->all_columns.Initialize(context, global_state.scanned_types);
  }
  if (!ArrowScanParallelStateNext(context, input.bind_data.get(), *result,
                                  global_state)) {
    return nullptr;
  }
  return std::move(result);
}

std::unique_ptr<LocalTableFunctionState> ArrowTableFunction::ArrowScanInitLocal(
  ExecutionContext& context, TableFunctionInitInput& input,
  GlobalTableFunctionState* global_state_p) {
  return ArrowScanInitLocalInternal(context.client, input, global_state_p);
}

void ArrowTableFunction::ArrowScanFunction(ClientContext& context,
                                           TableFunctionInput& data_p,
                                           DataChunk& output) {
  if (!data_p.local_state) {
    return;
  }
  auto& data = data_p.bind_data->CastNoConst<ArrowScanFunctionData>();  // FIXME
  auto& state = downCast<ArrowScanLocalState>(*data_p.local_state);
  state.scan_filters.UseOrder(data_p.filter_order);
  auto& global_state = downCast<ArrowScanGlobalState>(*data_p.global_state);
  auto& result =
    global_state.CanRemoveFilterColumns() ? state.all_columns : output;

  while (true) {
    //! Out of tuples in this chunk
    if (state.chunk_offset >=
        static_cast<idx_t>(state.chunk->arrow_array.length)) {
      if (!ArrowScanParallelStateNext(context, data_p.bind_data.get(), state,
                                      global_state)) {
        return;
      }
    }
    auto output_size = std::min<idx_t>(
      STANDARD_VECTOR_SIZE,
      NumericCast<idx_t>(state.chunk->arrow_array.length) - state.chunk_offset);
    data.lines_read += output_size;
    if (global_state.CanRemoveFilterColumns()) {
      state.all_columns.Reset();
    }
    if (state.scan_filters.Empty()) {
      result.SetChildCardinality(output_size);
      ArrowToDuckDB(state, data.arrow_table.GetColumns(), result);
    } else if (ArrowToDuckDBFiltered(state, data.arrow_table.GetColumns(),
                                     result, output_size, nullptr,
                                     output_size) == 0) {
      state.chunk_offset += output_size;
      result.Reset();
      continue;
    }
    state.chunk_offset += output_size;
    break;
  }
  if (global_state.CanRemoveFilterColumns()) {
    output.ReferenceColumns(state.all_columns, global_state.projection_ids);
  }
  output.Verify();
}

std::unique_ptr<NodeStatistics> ArrowTableFunction::ArrowScanCardinality(
  ClientContext& context, const FunctionData* data) {
  return std::make_unique<NodeStatistics>();
}

OperatorPartitionData ArrowTableFunction::ArrowGetPartitionData(
  ClientContext& context, TableFunctionGetPartitionInput& input) {
  if (input.partition_info.RequiresPartitionColumns()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("ArrowTableFunction::GetPartitionData: partition "
                            "columns not supported"));
  }
  auto& state = downCast<ArrowScanLocalState>(*input.local_state);
  return OperatorPartitionData(state.batch_index);
}

static bool CanPushdown(const ArrowType& type) {
  auto duck_type = type.GetDuckType();
  switch (duck_type.id()) {
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_NS:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
      return true;
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::BLOB:
      // PyArrow doesn't support binary and string view filters yet
      return type.GetTypeInfo<ArrowStringInfo>().GetSizeType() !=
             ArrowVariableSizeType::VIEW;
    case LogicalTypeId::DECIMAL: {
      switch (duck_type.InternalType()) {
        case PhysicalType::INT16:
        case PhysicalType::INT32:
        case PhysicalType::INT64:
          return false;
        case PhysicalType::INT128:
          return true;
        default:
          return false;
      }
    }
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE: {
      const auto& struct_info = type.GetTypeInfo<ArrowStructInfo>();
      for (idx_t i = 0; i < struct_info.ChildCount(); i++) {
        if (!CanPushdown(struct_info.GetChild(i))) {
          return false;
        }
      }
      return true;
    }
    default:
      return false;
  }
}
static bool HasViewType(const ArrowType& type) {
  auto duck_type = type.GetDuckType();
  switch (duck_type.id()) {
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::BLOB:
      return type.GetTypeInfo<ArrowStringInfo>().GetSizeType() ==
             ArrowVariableSizeType::VIEW;
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::UNION: {
      const auto& struct_info = type.GetTypeInfo<ArrowStructInfo>();
      for (idx_t i = 0; i < struct_info.ChildCount(); i++) {
        if (HasViewType(struct_info.GetChild(i))) {
          return true;
        }
      }
      return false;
    }
    case LogicalTypeId::LIST:
    case LogicalTypeId::MAP: {
      const auto& list_info = type.GetTypeInfo<ArrowListInfo>();
      return HasViewType(list_info.GetChild());
    }
    case LogicalTypeId::ARRAY: {
      const auto& array_info = type.GetTypeInfo<ArrowArrayInfo>();
      return HasViewType(array_info.GetChild());
    }
    default:
      return false;
  }
}

static bool TableHasViewTypes(const arrow_column_map_t& column_info) {
  for (const auto& col : column_info) {
    if (HasViewType(*col.second)) {
      return true;
    }
  }
  return false;
}

bool ArrowTableFunction::ArrowPushdownType(const FunctionData& bind_data,
                                           idx_t col_idx) {
  auto& arrow_bind_data = downCast<ArrowScanFunctionData>(bind_data);
  const auto& column_info = arrow_bind_data.arrow_table.GetColumns();
  // PyArrow's array_filter kernel doesn't support string_view/binary_view
  // types. The filter is applied to ALL columns in a record batch, so if any
  // column has a view type, we must disable filter pushdown for the entire
  // table. See https://github.com/duckdb/duckdb-python/issues/227
  if (TableHasViewTypes(column_info)) {
    return false;
  }
  const auto column_type = column_info.at(col_idx);
  return CanPushdown(*column_type);
}

void ArrowTableFunction::RegisterFunction(BuiltinFunctions& set) {
  TableFunction arrow("arrow_scan", {}, ArrowScanFunction, ArrowScanBind,
                      ArrowScanInitGlobal, ArrowScanInitLocal);
  arrow.cardinality = ArrowScanCardinality;
  arrow.get_partition_data = ArrowGetPartitionData;
  arrow.projection_pushdown = true;
  arrow.filter_pushdown = true;
  arrow.filter_prune = true;
  arrow.supports_pushdown_type = ArrowPushdownType;
  arrow.parallelism = TableFunctionParallelism::SEQUENTIAL;
  set.AddFunction(arrow);

  TableFunction arrow_dumb("arrow_scan_dumb", {}, ArrowScanFunction,
                           ArrowScanBindDumb, ArrowScanInitGlobal,
                           ArrowScanInitLocal);
  arrow_dumb.cardinality = ArrowScanCardinality;
  arrow_dumb.get_partition_data = ArrowGetPartitionData;
  arrow_dumb.projection_pushdown = false;
  arrow_dumb.filter_pushdown = false;
  arrow_dumb.filter_prune = false;
  arrow_dumb.parallelism = TableFunctionParallelism::SEQUENTIAL;
  set.AddFunction(arrow_dumb);
}

void RegisterArrowFunctions(BuiltinFunctions& builtins) {
  ArrowTableFunction::RegisterFunction(builtins);
}

}  // namespace duckdb
