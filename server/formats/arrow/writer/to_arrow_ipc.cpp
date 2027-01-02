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

#include "server/formats/arrow/writer/to_arrow_ipc.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/execution/operator.hpp"
#include "server/formats/arrow/appender.hpp"
#include "server/formats/arrow/ipc/codecs.hpp"
#include "server/formats/arrow/writer/column_data_collection_serializer.hpp"
#include "server/formats/arrow/writer/write_arrow_stream.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/function.hpp"
#include "server/function/table_function.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb::ext_arrow {

struct ToArrowIpcFunctionData : public TableFunctionData {
  ToArrowIpcFunctionData() = default;
  ClientProperties options;
  ArrowIpcCompressionOptions compression;
  ArrowSchemaWrapper schema;
  std::vector<LogicalType> logical_types;
  const idx_t chunk_size =
    ToArrowIPCFunction::DEFAULT_CHUNK_SIZE * STANDARD_VECTOR_SIZE;
};

struct ToArrowIpcGlobalState : public GlobalTableFunctionState {
  ToArrowIpcGlobalState() : sent_schema(false) {}
  std::atomic<bool> sent_schema;
  absl::Mutex lock;
};

struct ToArrowIpcLocalState : public LocalTableFunctionState {
  std::unique_ptr<ArrowAppender> appender;
  std::unique_ptr<ColumnDataCollectionSerializer> serializer;
  idx_t current_count = 0;
  bool checked_schema = false;
};

std::unique_ptr<LocalTableFunctionState> ToArrowIPCFunction::InitLocal(
  ExecutionContext& context, TableFunctionInitInput& input,
  GlobalTableFunctionState* global_state) {
  auto local_state = std::make_unique<ToArrowIpcLocalState>();
  auto& data = downCast<ToArrowIpcFunctionData>(*input.bind_data);
  local_state->serializer = std::make_unique<ColumnDataCollectionSerializer>(
    data.options, BufferAllocator::Get(context.client), data.compression);
  local_state->serializer->Init(data.schema.get(), data.logical_types);
  return std::move(local_state);
}

std::unique_ptr<GlobalTableFunctionState> ToArrowIPCFunction::InitGlobal(
  ClientContext& context, TableFunctionInitInput& input) {
  return std::make_unique<ToArrowIpcGlobalState>();
}

std::unique_ptr<FunctionData> ToArrowIPCFunction::Bind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto result = std::make_unique<ToArrowIpcFunctionData>();
  optional_ptr<const Value> compression;
  optional_ptr<const Value> level;
  for (auto& kv : input.named_parameters) {
    if (kv.second.IsNull()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("Cannot use NULL as function argument"));
    }
    if (kv.first == "compression") {
      compression = &kv.second;
    } else if (kv.first == "compression_level") {
      level = &kv.second;
    }
  }
  result->compression = ArrowIpcCompressionOptions::Parse(compression, level);

  return_types.emplace_back(LogicalType::BLOB);
  names.emplace_back("ipc");
  return_types.emplace_back(LogicalType::BOOLEAN);
  names.emplace_back("header");

  result->options = sdb::ConnectionContext::Get(context).GetClientProperties();
  for (auto& type : input.input_table_types) {
    type = TypeVisitor::Replace(type, [&](const LogicalType& part) {
      return ArrowWrittenType(context, part, CopyToType::COPY_TO_FILE);
    });
  }
  result->logical_types = input.input_table_types;
  result->schema = CreateArrowIpcSchema(
    input.input_table_types, input.input_table_names, result->options);
  return std::move(result);
}

void SerializeArray(const ToArrowIpcLocalState& local_state,
                    ArrowIpcBytes& arrow_serialized_ipc_buffer) {
  local_state.serializer->Serialize(*local_state.appender);
  arrow_serialized_ipc_buffer = local_state.serializer->GetMessage();
}

void InsertMessageToChunk(ArrowIpcBytes& arrow_serialized_ipc_buffer,
                          DataChunk& output) {
  const auto ptr =
    reinterpret_cast<const char*>(arrow_serialized_ipc_buffer.data.get());
  const auto len = arrow_serialized_ipc_buffer.size;
  auto& vector = output.data[0];
  auto writer = FlatVector::Writer<string_t>(vector, 1);
  StringVector::AddAuxiliaryData(vector,
                                 std::make_unique<ArrowStringVectorBuffer>(
                                   std::move(arrow_serialized_ipc_buffer)));
  writer.WriteStringRef(string_t(ptr, len));
}

OperatorResultType ToArrowIPCFunction::Function(ExecutionContext& context,
                                                TableFunctionInput& data_p,
                                                DataChunk& input,
                                                DataChunk& output) {
  ArrowIpcBytes arrow_serialized_ipc_buffer;
  auto& data = downCast<ToArrowIpcFunctionData>(*data_p.bind_data);
  auto& local_state = downCast<ToArrowIpcLocalState>(*data_p.local_state);
  auto& global_state = downCast<ToArrowIpcGlobalState>(*data_p.global_state);

  bool sending_schema = false;

  bool caching_disabled = PhysicalOperator::SelectOperatorCachingMode(
                            context) == OperatorCachingMode::NONE;

  if (!local_state.checked_schema) {
    if (!global_state.sent_schema) {
      absl::MutexLock init_lock(global_state.lock);
      if (!global_state.sent_schema) {
        global_state.sent_schema = true;
        sending_schema = true;
      }
    }
    local_state.checked_schema = true;
  }

  if (sending_schema) {
    local_state.serializer->SerializeSchema(data.schema.get());
    arrow_serialized_ipc_buffer = local_state.serializer->GetHeader();
    output.data[1].Append(Value::BOOLEAN(true));
  } else {
    if (!local_state.appender) {
      local_state.appender = std::make_unique<ArrowAppender>(
        input.GetTypes(), data.chunk_size, data.options);
    }

    local_state.appender->Append(input, 0, input.size());
    local_state.current_count += input.size();

    if (caching_disabled || local_state.current_count >= data.chunk_size) {
      SerializeArray(local_state, arrow_serialized_ipc_buffer);
      local_state.appender.reset();
      local_state.current_count = 0;

      output.data[1].Append(Value::BOOLEAN(false));
    } else {
      return OperatorResultType::NEED_MORE_INPUT;
    }
  }
  InsertMessageToChunk(arrow_serialized_ipc_buffer, output);
  if (sending_schema) {
    return OperatorResultType::HAVE_MORE_OUTPUT;
  } else {
    return OperatorResultType::NEED_MORE_INPUT;
  }
}

OperatorFinalizeResultType ToArrowIPCFunction::FunctionFinal(
  ExecutionContext& context, TableFunctionInput& data_p, DataChunk& output) {
  auto& local_state = downCast<ToArrowIpcLocalState>(*data_p.local_state);

  if (local_state.appender) {
    ArrowIpcBytes arrow_serialized_ipc_buffer;
    SerializeArray(local_state, arrow_serialized_ipc_buffer);
    InsertMessageToChunk(arrow_serialized_ipc_buffer, output);

    output.data[1].Append(Value::BOOLEAN(false));
  }

  return OperatorFinalizeResultType::FINISHED;
}

TableFunction ToArrowIPCFunction::GetFunction() {
  TableFunction fun("to_arrow_ipc", {LogicalType::TABLE}, nullptr, Bind,
                    InitGlobal, InitLocal);
  fun.in_out_function = Function;
  fun.in_out_function_final = FunctionFinal;
  fun.GetSignature().WithTypedKwargs("options", [](TypedKwargs& options) {
    options.Add("compression", LogicalType::VARCHAR)
      .Add("compression_level", LogicalType::BIGINT);
  });
  return fun;
}

void ToArrowIPCFunction::RegisterToIPCFunction(BuiltinFunctions& loader) {
  const auto function = GetFunction();
  loader.AddFunction(function);
}

}  // namespace duckdb::ext_arrow
