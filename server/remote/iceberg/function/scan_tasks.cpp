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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/context.hpp"
#include "server/execution/thread_context.hpp"
#include "server/remote/iceberg/execution/task_executor.hpp"
#include "server/remote/iceberg/function/functions.hpp"
#include "server/remote/iceberg/function/row_filter.hpp"
#include "server/remote/iceberg/function/scan_task_codec.hpp"

namespace duckdb {

using TaskCodec = IcebergScanTaskCodec;

struct IcebergScanTasksBindData : public TableFunctionData {
  TaskCodec::InputLayout layout;
  Value tasks;
};

struct IcebergScanTasksGlobalState : public GlobalTableFunctionState {
  explicit IcebergScanTasksGlobalState(
    std::vector<ColumnIndex> column_indexes_p)
    : column_indexes(std::move(column_indexes_p)) {}

  const std::vector<ColumnIndex> column_indexes;
  absl::Mutex lock;
  idx_t next_task = 0;
  std::string metadata_json;
  Value schema_id;
  Value snapshot_id;
  std::shared_ptr<IcebergTaskExecutionContext> execution;
  std::shared_ptr<IcebergTaskExecutor> active;
  //! Cache bound filters by SQL text for this execution; all tasks share the
  //! same schema.
  irs::containers::FlatHashMap<std::string, std::unique_ptr<Expression>>
    row_filters;

  idx_t MaxThreads() const override { return MAX_THREADS; }

  // Called with lock held. Only the global state advances the input and
  // publishes tasks.
  std::shared_ptr<IcebergTaskExecutor> GetTask(
    ClientContext& context, const IcebergScanTasksBindData& bind) {
    if (active || bind.tasks.IsNull()) {
      return active;
    }
    auto& tasks = ListValue::GetChildren(bind.tasks);
    if (next_task == tasks.size()) {
      return nullptr;
    }
    auto& descriptor = tasks[next_task];
    if (descriptor.IsNull()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
        ERR_MSG("iceberg_scan_tasks requires non-NULL task structs"));
    }
    auto schema =
      TaskCodec::ReadValue(descriptor, bind.layout, TaskCodec::SCHEMA_ID, true);
    auto snapshot = TaskCodec::ReadValue(descriptor, bind.layout,
                                         TaskCodec::SNAPSHOT_ID, true);
    auto metadata_value =
      TaskCodec::ReadValue(descriptor, bind.layout, TaskCodec::METADATA, true);
    if (metadata_value.IsNull() || schema.IsNull()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
        ERR_MSG("iceberg_scan_tasks metadata and schema_id cannot be NULL"));
    }
    auto json = metadata_value.CastAs(context, LogicalType::JSON());
    auto& text = StringValue::Get(json);
    if (execution) {
      if (text != metadata_json || !Value::NotDistinctFrom(schema, schema_id) ||
          !Value::NotDistinctFrom(snapshot, snapshot_id)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("iceberg_scan_tasks requires one metadata "
                                "document, schema ID, and snapshot ID"));
      }
    } else {
      auto metadata = TaskCodec::ReadMetadata(
        text, IntegerValue::Get(schema), snapshot, bind.layout.schema_type);
      execution = std::make_shared<IcebergTaskExecutionContext>(
        std::move(metadata), IntegerValue::Get(schema));
      metadata_json = text;
      schema_id = std::move(schema);
      snapshot_id = std::move(snapshot);
    }
    auto task = TaskCodec::ReadTask(descriptor, bind.layout,
                                    execution->metadata, execution->schema);
    auto sql = TaskCodec::ReadValue(descriptor, bind.layout,
                                    TaskCodec::ROW_FILTER, true);
    std::unique_ptr<Expression> filter;
    if (!sql.IsNull()) {
      auto& text = StringValue::Get(sql);
      auto entry = row_filters.find(text);
      if (entry == row_filters.end()) {
        //! Parse and bind each distinct predicate once, even when many tasks
        //! carry it.
        entry = row_filters
                  .emplace(text, IcebergRowFilter::Bind(
                                   context, text, bind.layout.schema_type))
                  .first;
      }
      //! The executor rewrites column references to scan positions, so preserve
      //! the cached expression.
      filter = entry->second->Copy();
    }
    active = std::make_shared<IcebergTaskExecutor>(
      context, execution, std::move(task), column_indexes, std::move(filter));
    next_task++;
    return active;
  }
};

struct IcebergScanTasksLocalState : public LocalTableFunctionState {
  // Release the worker's scanner before the shared task it references.
  std::shared_ptr<IcebergTaskExecutor> active;
  std::unique_ptr<LocalTableFunctionState> scanner;
};

static std::unique_ptr<FunctionData> IcebergScanTasksBind(
  ClientContext&, TableFunctionBindInput& input,
  std::vector<LogicalType>& types, std::vector<Identifier>& names) {
  auto& tasks = input.inputs[0];
  if (tasks.type().id() != LogicalTypeId::LIST ||
      ListType::GetChildType(tasks.type()).id() != LogicalTypeId::STRUCT) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("iceberg_scan_tasks requires a list of task structs"));
  }
  auto result = std::make_unique<IcebergScanTasksBindData>();
  result->layout =
    TaskCodec::BindInput(ListType::GetChildType(tasks.type()), types, names);
  result->tasks = tasks;
  return std::move(result);
}

static void IcebergScanTasksFunction(ClientContext& context,
                                     TableFunctionInput& data,
                                     DataChunk& output) {
  auto& bind = downCast<IcebergScanTasksBindData>(*data.bind_data);
  auto& global = downCast<IcebergScanTasksGlobalState>(*data.global_state);
  auto& local = downCast<IcebergScanTasksLocalState>(*data.local_state);
  while (true) {
    context.InterruptCheck();
    if (!local.active) {
      {
        absl::MutexLock guard(global.lock);
        local.active = global.GetTask(context, bind);
      }
      if (!local.active) {
        return;
      }
      ThreadContext thread(context);
      ExecutionContext execution(context, thread, nullptr);
      local.scanner = local.active->InitializeLocal(execution);
    }
    if (local.active->Read(context, *local.scanner, output)) {
      return;
    }
    {
      absl::MutexLock guard(global.lock);
      // Other workers can still drain assigned row groups from this task. Their
      // references keep it alive while the global state advances to the next
      // task.
      if (global.active == local.active) {
        global.active.reset();
      }
    }
    local.scanner.reset();
    local.active.reset();
  }
}

void AddIcebergScanTasks(BuiltinFunctions& loader) {
  TableFunction function("iceberg_scan_tasks", {LogicalType::ANY},
                         IcebergScanTasksFunction, IcebergScanTasksBind);
  function.init_global = [](ClientContext&, TableFunctionInitInput& input)
    -> std::unique_ptr<GlobalTableFunctionState> {
    return std::make_unique<IcebergScanTasksGlobalState>(input.column_indexes);
  };
  function.init_local =
    [](ExecutionContext&, TableFunctionInitInput&,
       GlobalTableFunctionState*) -> std::unique_ptr<LocalTableFunctionState> {
    return std::make_unique<IcebergScanTasksLocalState>();
  };
  function.projection_pushdown = true;
  function.filter_pushdown = false;
  function.order_preservation_type = OrderPreservationType::NO_ORDER;
  loader.AddFunction(std::move(function));
}

}  // namespace duckdb
