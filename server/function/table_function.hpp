////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <atomic>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/parallel/operator_result_type.hpp"
#include "iresearch/types/column_index.hpp"
#include "iresearch/types/projection_index.hpp"
#include "iresearch/utils/error/binder_exception.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/scope.hpp"
#include "server/catalog/table_column.hpp"
#include "server/execution/async_result.hpp"
#include "server/execution/context.hpp"
#include "server/execution/explain/value.hpp"
#include "server/execution/operator_states.hpp"
#include "server/execution/order_preservation_type.hpp"
#include "server/function/function.hpp"
#include "server/parser/statement_type.hpp"
#include "server/planner/node_statistics.hpp"

namespace duckdb {

class AdaptiveFilter;
class BaseStatistics;
class Binder;
class BoundTableFunction;
class LogicalGet;
class LogicalOperator;
class MultiFileList;
class SampleOptions;
class Serializer;
class TableFilter;
class TableFilterSet;
class TableFunction;
class TableFunctionRef;
class TableRef;
struct BoundLimitNode;
struct MultiFileReader;
struct OperatorMetrics;
struct OperatorPartitionData;
struct OperatorPartitionInfo;
struct PartitionStatistics;
struct RowGroupOrderOptions;
struct TableFunctionFileBindInfo;
struct TableFunctionFileBindInput;
struct TableFunctionFileInitInput;
enum class TablePartitionInfo : uint8_t;

enum class TableFunctionParallelism : uint8_t {
  SELF_MANAGED_PARALLELISM,
  SEQUENTIAL,
  FORCE_SINGLE_THREADED,
};

enum class TableFunctionInitialization : uint8_t {
  INITIALIZE_ON_EXECUTE,
  INITIALIZE_ON_SCHEDULE,
};

enum class TableFunctionReturnType : uint8_t {
  TABLE_RETURNING_FUNCTION,
  SET_RETURNING_FUNCTION,
};

enum class TableFilterPushdown : uint8_t {
  BeforeLimit,
  AfterLimit,
  Reject,
  Drop,
};

struct TableFunctionInfo : Castable {
  virtual ~TableFunctionInfo() = default;
};

struct LocalTableFunctionState : Castable {
  virtual ~LocalTableFunctionState() = default;
};

struct GlobalTableFunctionState : Castable {
  static constexpr int64_t MAX_THREADS = 999999999;

  virtual ~GlobalTableFunctionState() = default;

  virtual idx_t MaxThreads() const { return 1; }
};

struct TableFunctionBindInput {
  std::vector<Value>& inputs;
  named_argument_map_t& named_parameters;
  std::vector<LogicalType>& input_table_types;
  std::vector<Identifier>& input_table_names;
  optional_ptr<TableFunctionInfo> info;
  optional_ptr<Binder> binder;
  BoundTableFunction& table_function;
  const TableFunctionRef& ref;
  optional_ptr<std::unique_ptr<LogicalOperator>> input_plan;
  optional_ptr<const TableFunctionFileBindInput> multi_file_input;
  optional_ptr<TableFunctionFileBindInfo> file_info;
  std::shared_ptr<MultiFileList> file_list;
  bool add_generated_columns = true;
  TableIndex table_index;
};

struct TableFunctionInitInput {
  TableFunctionInitInput(optional_ptr<const FunctionData> bind_data,
                         std::vector<column_t> column_ids,
                         const std::vector<idx_t>& projection_ids,
                         optional_ptr<TableFilterSet> filters,
                         optional_ptr<SampleOptions> sample_options = nullptr,
                         optional_ptr<const PhysicalOperator> op = nullptr);
  TableFunctionInitInput(optional_ptr<const FunctionData> bind_data,
                         std::vector<ColumnIndex> column_indexes,
                         const std::vector<idx_t>& projection_ids,
                         optional_ptr<TableFilterSet> filters,
                         optional_ptr<SampleOptions> sample_options = nullptr,
                         optional_ptr<const PhysicalOperator> op = nullptr);

  bool CanRemoveFilterColumns() const;

  optional_ptr<const FunctionData> bind_data;
  std::vector<column_t> column_ids;
  std::vector<ColumnIndex> column_indexes;
  const std::vector<idx_t> projection_ids;
  optional_ptr<TableFilterSet> filters;
  optional_ptr<SampleOptions> sample_options;
  optional_ptr<const PhysicalOperator> op;
  optional_ptr<const TableFunctionFileInitInput> multi_file_input;
  optional_ptr<const OperatorPartitionInfo> partition_info;
  const sdb::catalog::RunScope* scope = nullptr;
  optional_idx row_limit;
};

struct TableFunctionInput {
  bool HandleBlocked(AsyncResult& blocked);

  optional_ptr<const FunctionData> bind_data;
  optional_ptr<LocalTableFunctionState> local_state;
  optional_ptr<GlobalTableFunctionState> global_state;
  AsyncResult async_result;
  AsyncResultsExecutionMode results_execution_mode =
    AsyncResultsExecutionMode::SYNCHRONOUS;
  optional_ptr<const InterruptState> interrupt_state;
  optional_ptr<StateWithBlockableTasks> blockable;
  optional_ptr<const std::atomic<bool>> enough_rows;
  optional_ptr<BoundKeeper> bound_keeper;
  optional_ptr<AdaptiveFilter> filter_order;
  std::span<const int64_t> pk_lookups;
  std::span<idx_t> pk_survivors;
};

struct TableFunctionPartitionInput {
  optional_ptr<const FunctionData> bind_data;
  std::span<const column_t> partition_ids;
};

struct TableFunctionProjectionExpressionInput {
  const LogicalGet& get;
  const Expression& expr;
  ProjectionIndex column_index;
};

struct TableFunctionToStringInput {
  const BoundTableFunction& table_function;
  optional_ptr<const FunctionData> bind_data;
  optional_ptr<const std::vector<ColumnIndex>> projected_column_ids;
  optional_ptr<const std::vector<idx_t>> projection_ids;
  optional_ptr<const std::vector<std::string>> projected_names;
  optional_ptr<const std::vector<LogicalType>> projected_types;
  optional_ptr<const TableFilterSet> filters;
  bool projected_filter_prune = false;
};

struct TableFunctionGetPartitionInput {
  optional_ptr<const FunctionData> bind_data;
  optional_ptr<LocalTableFunctionState> local_state;
  optional_ptr<GlobalTableFunctionState> global_state;
  const OperatorPartitionInfo& partition_info;
};

struct TableFunctionGetStatisticsInput {
  optional_ptr<const FunctionData> bind_data;
  ColumnIndex column_index;
};

struct GetPartitionStatsInput {
  const BoundTableFunction& table_function;
  optional_ptr<const FunctionData> bind_data;
  bool row_groups = false;
  idx_t step = 1;
};

struct TableFunctionGetMetricsInput {
  ClientContext& context;
  optional_ptr<const FunctionData> bind_data;
  optional_ptr<LocalTableFunctionState> local_state;
  optional_ptr<GlobalTableFunctionState> global_state;
  OperatorMetrics& operator_metrics;
};

struct TableFunctionToSQLResult {
  std::unique_ptr<TableRef> source;
  std::string unsupported_reason;
};

struct TableFunctionLookupInfo {
  std::vector<bool> fetchable;
  std::vector<bool> from_source;
  std::vector<column_t> source_row_id_columns;
  std::vector<std::string> row_id_names;
  std::vector<std::string> source_row_id_names;
  bool filters_rows = false;
  bool applies_limit = false;
  bool row_storage = false;
  bool remote = false;
  bool prefer_source_lookup = false;
};

using table_function_bind_t = std::unique_ptr<FunctionData> (*)(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names);
using table_function_bind_replace_t = std::unique_ptr<TableRef> (*)(
  ClientContext& context, TableFunctionBindInput& input);
using table_function_bind_operator_t = std::unique_ptr<LogicalOperator> (*)(
  ClientContext& context, TableFunctionBindInput& input, TableIndex bind_index,
  std::vector<Identifier>& return_names);
using table_function_init_global_t =
  std::unique_ptr<GlobalTableFunctionState> (*)(ClientContext& context,
                                                TableFunctionInitInput& input);
using table_function_init_local_t =
  std::unique_ptr<LocalTableFunctionState> (*)(
    ExecutionContext& context, TableFunctionInitInput& input,
    GlobalTableFunctionState* global_state);
using table_statistics_t = std::unique_ptr<BaseStatistics> (*)(
  ClientContext& context, const FunctionData* bind_data, column_t column_index);
using table_statistics_extended_t = std::unique_ptr<BaseStatistics> (*)(
  ClientContext& context, TableFunctionGetStatisticsInput& input);
using table_function_t = void (*)(ClientContext& context,
                                  TableFunctionInput& data, DataChunk& output);
using table_in_out_function_t =
  OperatorResultType (*)(ExecutionContext& context, TableFunctionInput& data,
                         DataChunk& input, DataChunk& output);
using table_in_out_function_final_t = OperatorFinalizeResultType (*)(
  ExecutionContext& context, TableFunctionInput& data, DataChunk& output);
using table_function_get_partition_data_t = OperatorPartitionData (*)(
  ClientContext& context, TableFunctionGetPartitionInput& input);
using table_function_get_multi_file_reader_t =
  std::unique_ptr<MultiFileReader> (*)(const BoundTableFunction& function);
using table_function_supports_pushdown_type_t =
  bool (*)(const FunctionData& bind_data, idx_t col_idx);
using table_function_supports_pushdown_filter_t = TableFilterPushdown (*)(
  FunctionData& bind_data, idx_t col_idx, TableFilter& filter);
using table_function_supports_pushdown_extract_t =
  bool (*)(const FunctionData& bind_data, const LogicalIndex& col_idx);
using table_function_progress_t =
  double (*)(ClientContext& context, const FunctionData* bind_data,
             const GlobalTableFunctionState* global_state);
using table_function_cardinality_t = std::unique_ptr<NodeStatistics> (*)(
  ClientContext& context, const FunctionData* bind_data);
using table_function_get_metrics_t =
  void (*)(TableFunctionGetMetricsInput& input);
using table_function_pushdown_complex_filter_t =
  void (*)(ClientContext& context, LogicalGet& get, FunctionData* bind_data,
           std::vector<std::unique_ptr<Expression>>& filters);
using table_function_pushdown_expression_t = bool (*)(ClientContext& context,
                                                      const LogicalGet& get,
                                                      Expression& expr);
using table_function_pushdown_remaining_filter_t =
  bool (*)(LogicalGet& get, std::unique_ptr<Expression>& filter);
using table_function_to_string_t = InsertionOrderPreservingMap<std::string> (*)(
  TableFunctionToStringInput& input);
using table_function_to_string_value_t =
  InsertionOrderPreservingMap<ExplainValue> (*)(
    TableFunctionToStringInput& input);
using table_function_to_sql_t =
  TableFunctionToSQLResult (*)(ClientContext& context, const LogicalGet& get);
using table_function_serialize_t =
  void (*)(Serializer& serializer, const optional_ptr<FunctionData> bind_data,
           const BoundTableFunction& function);
using table_function_projection_expression_pushdown_t = bool (*)(
  ClientContext& context, const TableFunctionProjectionExpressionInput& input);
using table_function_get_partition_info_t = TablePartitionInfo (*)(
  ClientContext& context, TableFunctionPartitionInput& input);
using table_function_get_partition_stats_t =
  std::vector<PartitionStatistics> (*)(ClientContext& context,
                                       GetPartitionStatsInput& input);
using table_function_get_virtual_columns_t = virtual_column_map_t (*)(
  ClientContext& context, optional_ptr<FunctionData> bind_data);
using table_function_get_row_id_columns = std::vector<column_t> (*)(
  ClientContext& context, optional_ptr<FunctionData> bind_data);
using table_function_set_scan_order = void (*)(
  ClientContext& context, std::unique_ptr<RowGroupOrderOptions> order_options,
  optional_ptr<FunctionData> bind_data);
using table_function_finds_top_n_t = bool (*)(const FunctionData& bind_data);
using table_function_consume_top_n_t = bool (*)(ClientContext& context,
                                                FunctionData& bind_data,
                                                const BoundLimitNode& limit,
                                                const BoundLimitNode& offset);
using table_function_set_partitions_to_scan_t =
  void (*)(irs::TrackedVector<idx_t> partition_indices,
           optional_ptr<FunctionData> bind_data);
using table_function_supports_lookup_t = bool (*)(
  ClientContext& context, const LogicalGet& get, TableFunctionLookupInfo& info);
using table_function_get_lookup_function_t =
  TableFunction (*)(ClientContext& context, const LogicalGet& source);
using table_function_get_lookup_source_t = std::unique_ptr<LogicalGet> (*)(
  ClientContext& context, const LogicalGet& get,
  std::span<const ProjectionIndex> columns, TableIndex table_index);

class BaseTableFunction {
 public:
  BaseTableFunction() = default;
  BaseTableFunction(table_function_t function, table_function_bind_t bind,
                    table_function_init_global_t init_global,
                    table_function_init_local_t init_local) noexcept
    : bind{bind},
      init_global{init_global},
      init_local{init_local},
      function{function} {}

  bool operator==(const BaseTableFunction&) const = default;

  bool TakesPushedCasts() const noexcept {
    return projection_expression_pushdown && projection_cast_pushdown;
  }

  table_function_bind_t bind = nullptr;
  table_function_bind_replace_t bind_replace = nullptr;
  table_function_bind_operator_t bind_operator = nullptr;
  table_function_init_global_t init_global = nullptr;
  table_function_init_local_t init_local = nullptr;
  table_function_t function = nullptr;
  table_in_out_function_t in_out_function = nullptr;
  table_in_out_function_final_t in_out_function_final = nullptr;
  table_statistics_t statistics = nullptr;
  table_statistics_extended_t statistics_extended = nullptr;
  table_function_cardinality_t cardinality = nullptr;
  table_function_get_metrics_t get_metrics = nullptr;
  table_function_pushdown_complex_filter_t pushdown_complex_filter = nullptr;
  table_function_pushdown_expression_t pushdown_expression = nullptr;
  table_function_pushdown_remaining_filter_t pushdown_remaining_filter =
    nullptr;
  table_function_to_string_t to_string = nullptr;
  table_function_to_string_value_t to_string_value = nullptr;
  table_function_to_sql_t to_sql = nullptr;
  table_function_progress_t table_scan_progress = nullptr;
  table_function_get_partition_data_t get_partition_data = nullptr;
  table_function_projection_expression_pushdown_t
    projection_expression_pushdown = nullptr;
  table_function_get_multi_file_reader_t get_multi_file_reader = nullptr;
  table_function_supports_pushdown_type_t supports_pushdown_type = nullptr;
  table_function_supports_pushdown_filter_t supports_pushdown_filter = nullptr;
  table_function_supports_pushdown_extract_t supports_pushdown_extract =
    nullptr;
  std::optional<FunctionStability> stability;
  table_function_get_partition_info_t get_partition_info = nullptr;
  table_function_get_partition_stats_t get_partition_stats = nullptr;
  table_function_get_virtual_columns_t get_virtual_columns = nullptr;
  table_function_get_row_id_columns get_row_id_columns = nullptr;
  table_function_set_scan_order set_scan_order = nullptr;
  table_function_finds_top_n_t finds_top_n = nullptr;
  table_function_consume_top_n_t consume_top_n = nullptr;
  table_function_set_partitions_to_scan_t set_partitions_to_scan = nullptr;
  table_function_supports_lookup_t supports_lookup = nullptr;
  table_function_get_lookup_function_t get_lookup_function = nullptr;
  table_function_get_lookup_source_t get_lookup_source = nullptr;
  table_function_serialize_t serialize = nullptr;
  std::shared_ptr<TableFunctionInfo> function_info;

  bool verify_serialization = true;
  bool projection_pushdown = false;
  bool filter_pushdown = false;
  bool filter_prune = false;
  bool sampling_pushdown = false;
  bool late_materialization = false;
  bool multi_column_filter_pushdown = false;
  bool ordered_filter_pushdown = false;
  bool projection_cast_pushdown = true;
  bool projection_pushdown_keeps_filters = false;
  TableFunctionReturnType return_type =
    TableFunctionReturnType::TABLE_RETURNING_FUNCTION;
  StatementReturnType call_return_type = StatementReturnType::QUERY_RESULT;
  OrderPreservationType order_preservation_type =
    OrderPreservationType::INSERTION_ORDER;
  TableFunctionInitialization global_initialization =
    TableFunctionInitialization::INITIALIZE_ON_EXECUTE;
  TableFunctionParallelism parallelism =
    TableFunctionParallelism::SELF_MANAGED_PARALLELISM;
};

class TableFunction : public BaseTableFunction, public SimpleFunction {
 public:
  TableFunction() : TableFunction{Identifier{}, FunctionSignature{}, nullptr} {}
  TableFunction(Identifier name, FunctionSignature signature,
                table_function_t function, table_function_bind_t bind = nullptr,
                table_function_init_global_t init_global = nullptr,
                table_function_init_local_t init_local = nullptr)
    : BaseTableFunction{function, bind, init_global, init_local},
      SimpleFunction{std::move(name), std::move(signature)} {}
  TableFunction(FunctionSignature signature, table_function_t function,
                table_function_bind_t bind = nullptr,
                table_function_init_global_t init_global = nullptr,
                table_function_init_local_t init_local = nullptr)
    : TableFunction{Identifier{}, std::move(signature), function,
                    bind,         init_global,          init_local} {}
  TableFunction(Identifier name, std::vector<LogicalType> arguments,
                table_function_t function, table_function_bind_t bind = nullptr,
                table_function_init_global_t init_global = nullptr,
                table_function_init_local_t init_local = nullptr)
    : TableFunction{
        std::move(name),
        FunctionSignature{std::move(arguments), LogicalType::INVALID},
        function,
        bind,
        init_global,
        init_local} {}
  TableFunction(std::vector<LogicalType> arguments, table_function_t function,
                table_function_bind_t bind = nullptr,
                table_function_init_global_t init_global = nullptr,
                table_function_init_local_t init_local = nullptr)
    : TableFunction{Identifier{}, std::move(arguments), function,
                    bind,         init_global,          init_local} {}
  TableFunction(Identifier name, std::initializer_list<LogicalType> arguments,
                table_function_t function, table_function_bind_t bind = nullptr,
                table_function_init_global_t init_global = nullptr,
                table_function_init_local_t init_local = nullptr);
  TableFunction(std::initializer_list<LogicalType> arguments,
                table_function_t function, table_function_bind_t bind = nullptr,
                table_function_init_global_t init_global = nullptr,
                table_function_init_local_t init_local = nullptr);
};

class BoundTableFunction : public BaseTableFunction,
                           public BoundSimpleFunction {
 public:
  BoundTableFunction() = default;
  explicit BoundTableFunction(const TableFunction& function);
  explicit BoundTableFunction(std::shared_ptr<const TableFunction> function);

  bool operator==(const BoundTableFunction& other) const;

  const std::shared_ptr<const TableFunction>& GetDefinition() const noexcept {
    return _definition;
  }
  const FunctionSignature& GetSignature() const noexcept {
    return _definition->GetSignature();
  }
  void SetCallArguments(const std::vector<Value>& parameters,
                        const named_argument_map_t& named_parameters);

 private:
  void TakePositionalTypes();

  std::shared_ptr<const TableFunction> _definition;
};

std::unique_ptr<FunctionData> BindSuccess(ClientContext& context,
                                          TableFunctionBindInput& input,
                                          std::vector<LogicalType>& types,
                                          std::vector<Identifier>& names);

}  // namespace duckdb
