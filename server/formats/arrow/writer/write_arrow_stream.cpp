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

#include "server/formats/arrow/writer/write_arrow_stream.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <mutex>

#include "iresearch/types/decimal.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/formats/arrow/appender.hpp"
#include "server/formats/arrow/scanner/file_scan.hpp"
#include "server/formats/arrow/scanner/read_arrow.hpp"
#include "server/formats/arrow/writer/stream_writer.hpp"
#include "server/formats/copy/options.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/copy_function.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb::ext_arrow {
namespace {

struct ArrowWriteBindData : public TableFunctionData {
  ClientProperties options;
  std::vector<LogicalType> sql_types;
  ArrowSchemaWrapper schema;
  std::vector<std::pair<std::string, std::string>> kv_metadata;
  std::vector<ArrowFieldMetadata> field_metadata;
  ArrowIpcCompressionOptions compression;
  bool file_format = true;
  bool size_metadata = false;
  idx_t row_group_size = 122880;
  std::string type_metadata_namespace;
};

struct ArrowWriteGlobalState final : public CopyFileGlobalState {
  CopyFileWriter& File() final { return writer->File(); }

  std::unique_ptr<ArrowStreamWriter> writer;
  absl::Mutex combine_lock;
  std::unique_ptr<ColumnDataCollection> combine_buffer;
};

// Reads a STRUCT of column name to STRUCT of key/value pairs
std::vector<ArrowFieldMetadata> ReadFieldMetadata(
  const Value& columns, std::span<const Identifier> names) {
  if (columns.IsNull() || columns.type().id() != LogicalTypeId::STRUCT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Expected field_metadata argument to be a STRUCT"));
  }
  std::vector<ArrowFieldMetadata> result;
  auto& values = StructValue::GetChildren(columns);
  result.reserve(values.size());
  for (idx_t i = 0; i < values.size(); i++) {
    const auto& column =
      StructType::GetChildName(columns.type(), i).GetIdentifierName();
    const auto found = FindListed(names, column);
    if (!found) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
        ERR_MSG("Column \"", column,
                "\" in field_metadata is not among the written columns"));
    }
    auto what =
      absl::StrCat("field_metadata entry for column \"", column, "\"");
    result.push_back(
      {found.position, CopyOptionKeyValues(values[i], what, true)});
  }
  return result;
}

void ArrowListCopyOptions(ClientContext&, CopyOptionsInput& input) {
  auto& copy_options = input.options;
  for (const auto* option :
       {"compression", "codec", "chunk_size", "kv_metadata", "field_metadata",
        "type_metadata_namespace", "size_metadata"}) {
    copy_options[option] =
      CopyOption(LogicalType::ANY, CopyOptionMode::WRITE_ONLY);
  }
  copy_options["utf8_validation"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_ONLY);
  copy_options["file_row_number"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::READ_ONLY);
}

std::unique_ptr<FunctionData> ArrowWriteBind(
  ClientContext& context, CopyFunctionBindInput& input,
  const std::vector<Identifier>& names,
  const std::vector<LogicalType>& sql_types) {
  D_ASSERT(names.size() == sql_types.size());
  auto bind_data = std::make_unique<ArrowWriteBindData>();
  bind_data->options =
    sdb::ConnectionContext::Get(context).GetClientProperties();
  bind_data->schema =
    CreateArrowIpcSchema(sql_types, names, bind_data->options);
  // Arrow recommends .arrow for the file format and .arrows for the stream
  bind_data->file_format = !absl::EqualsIgnoreCase(input.info.format, "arrows");
  bind_data->compression =
    ArrowIpcCompressionOptions::Parse(input.info.options);

  for (auto& option : input.info.options) {
    const auto loption =
      absl::AsciiStrToLower(option.first.GetIdentifierName());
    if (loption == "size_metadata") {
      bind_data->size_metadata = CopyOptionBool(option.second, option.first);
      continue;
    }
    if (option.second.size() != 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG(absl::AsciiStrToUpper(loption),
                              " requires exactly one argument"));
    }

    if (loption == "chunk_size") {
      if (option.second[0].IsNull()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        ERR_MSG(SQLQuotedIdentifier::ToString(option.first),
                                " expects a non-null integer value"));
      }
      bind_data->row_group_size = option.second[0].GetValue<uint64_t>();
    } else if (loption == "kv_metadata") {
      bind_data->kv_metadata =
        CopyOptionKeyValues(option.second[0], "kv_metadata argument", true);
    } else if (loption == "field_metadata") {
      bind_data->field_metadata = ReadFieldMetadata(option.second[0], names);
    } else if (loption == "type_metadata_namespace") {
      if (option.second[0].IsNull()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        ERR_MSG("TYPE_METADATA_NAMESPACE must not be NULL"));
      }
      bind_data->type_metadata_namespace = option.second[0].ToString();
      if (bind_data->type_metadata_namespace.empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("TYPE_METADATA_NAMESPACE must not be empty"));
      }
      // The Arrow format reserves the ARROW namespace of custom_metadata keys
      const auto& type_metadata_namespace = bind_data->type_metadata_namespace;
      if (type_metadata_namespace == "ARROW" ||
          absl::StartsWith(type_metadata_namespace, "ARROW:")) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_RESERVED_NAME),
          ERR_MSG(
            "TYPE_METADATA_NAMESPACE \"", type_metadata_namespace,
            "\" is in the ARROW namespace, which the Arrow format reserves"));
      }
    }
  }
  if (!bind_data->type_metadata_namespace.empty()) {
    const auto& type_metadata_namespace = bind_data->type_metadata_namespace;
    for (const auto& field : bind_data->field_metadata) {
      for (const auto& item : field.metadata) {
        if (ArrowStreamWriter::IsTypeMetadataKey(item.first,
                                                 type_metadata_namespace)) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_RESERVED_NAME),
                          ERR_MSG("FIELD_METADATA key \"", item.first,
                                  "\" is reserved by TYPE_METADATA_NAMESPACE"));
        }
      }
    }
    // DuckDB owns the metadata of the schema it exports, so copy into an owned
    // schema before adding to it. Every output file copies this schema.
    ArrowSchemaWrapper schema;
    ArrowSchemaCopy(*(bind_data->schema.get()), *(schema.get()));
    ArrowStreamWriter::SetTypeMetadata(*schema.get(), sql_types,
                                       type_metadata_namespace);
    bind_data->schema = std::move(schema);
  }

  if (bind_data->size_metadata) {
    if (!bind_data->file_format) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("SIZE_METADATA requires the Arrow IPC file format, use FORMAT "
                "ARROW or the .arrow extension"));
    }
    if (FileSystem::IsRemoteFile(input.info.file_path)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("SIZE_METADATA requires a seekable local output "
                              "to update the schema"));
    }
    for (const auto& item : bind_data->kv_metadata) {
      if (ArrowStreamWriter::IsSizeMetadataKey(item.first)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_RESERVED_NAME),
                        ERR_MSG("KV_METADATA key \"", item.first,
                                "\" is written by SIZE_METADATA"));
      }
    }
  }

  bind_data->sql_types = sql_types;

  return std::move(bind_data);
}

std::unique_ptr<GlobalFunctionData> ArrowWriteInitializeGlobal(
  ClientContext& context, FunctionData& bind_data,
  const std::string& file_path) {
  auto global_state = std::make_unique<ArrowWriteGlobalState>();
  auto& arrow_bind = downCast<ArrowWriteBindData>(bind_data);

  auto& fs = FileSystem::GetFileSystem(context);
  global_state->writer = std::make_unique<ArrowStreamWriter>(
    arrow_bind.options, fs, file_path, arrow_bind.sql_types,
    *arrow_bind.schema.get(), arrow_bind.kv_metadata, arrow_bind.field_metadata,
    arrow_bind.compression, arrow_bind.file_format, arrow_bind.size_metadata);
  global_state->writer->WriteSchema();
  return std::move(global_state);
}

void ArrowWriteFlushCollection(ArrowWriteGlobalState& global_state,
                               ColumnDataCollectionSerializer& serializer,
                               const ColumnDataCollection& collection) {
  if (serializer.Serialize(collection)) {
    global_state.writer->Flush(serializer);
  }
}

void ArrowWriteFinalize(ClientContext& context, FunctionData& bind_data,
                        GlobalFunctionData& gstate) {
  auto& global_state = downCast<ArrowWriteGlobalState>(gstate);
  if (global_state.combine_buffer) {
    ArrowWriteFlushCollection(global_state,
                              *global_state.writer->NewSerializer(),
                              *global_state.combine_buffer);
    global_state.combine_buffer.reset();
  }
  global_state.writer->Finalize();
}

struct ArrowWriteLocalState : public LocalFunctionData {
  std::unique_ptr<ColumnDataCollectionSerializer> serializer;
  std::unique_ptr<ColumnDataCollection> buffer;
  ColumnDataAppendState append_state;
  std::unique_ptr<ArrowAppender> appender;
  std::vector<idx_t> aux_sizes;
};

std::unique_ptr<LocalFunctionData> ArrowWriteInitializeLocal(
  ExecutionContext& context, FunctionData& bind_data_p) {
  return std::make_unique<ArrowWriteLocalState>();
}

idx_t ArrowWriteBatchRows(const ArrowWriteBindData& bind_data) {
  return std::max<idx_t>(bind_data.row_group_size, 1);
}

void ArrowWriteFlushAppender(ArrowWriteGlobalState& global_state,
                             ArrowWriteLocalState& local_state) {
  local_state.aux_sizes = local_state.appender->AuxSizes();
  local_state.serializer->Serialize(*local_state.appender);
  local_state.appender.reset();
  global_state.writer->Flush(*local_state.serializer);
}

void ArrowWriteAppend(ArrowWriteGlobalState& global_state,
                      ArrowWriteLocalState& local_state, DataChunk& input,
                      idx_t batch_rows) {
  for (idx_t offset = 0; offset < input.size();) {
    if (!local_state.appender) {
      local_state.appender = local_state.serializer->NewAppender(batch_rows);
      local_state.appender->ReserveAux(local_state.aux_sizes);
    }
    const auto rows = std::min<idx_t>(
      input.size() - offset, batch_rows - local_state.appender->RowCount());
    local_state.appender->Append(input, offset, offset + rows);
    offset += rows;
    if (local_state.appender->RowCount() == batch_rows) {
      ArrowWriteFlushAppender(global_state, local_state);
    }
  }
}

void ArrowWriteSink(ExecutionContext& context, FunctionData& bind_data_p,
                    GlobalFunctionData& gstate, LocalFunctionData& lstate,
                    DataChunk& input) {
  auto& global_state = downCast<ArrowWriteGlobalState>(gstate);
  auto& local_state = downCast<ArrowWriteLocalState>(lstate);
  const auto batch_rows =
    ArrowWriteBatchRows(downCast<ArrowWriteBindData>(bind_data_p));
  if (!local_state.serializer) {
    local_state.serializer = global_state.writer->NewSerializer();
    local_state.buffer =
      std::make_unique<ColumnDataCollection>(context.client, input.GetTypes());
    local_state.buffer->InitializeAppend(local_state.append_state);
  }
  if (!local_state.buffer) {
    ArrowWriteAppend(global_state, local_state, input, batch_rows);
    return;
  }
  local_state.buffer->Append(local_state.append_state, input);
  if (local_state.buffer->Count() < std::max<idx_t>(batch_rows / 8, 1)) {
    return;
  }
  local_state.append_state.current_chunk_state.handles.clear();
  const auto buffer = std::move(local_state.buffer);
  for (auto& chunk : buffer->Chunks()) {
    ArrowWriteAppend(global_state, local_state, chunk, batch_rows);
  }
}

void ArrowWriteCombine(ExecutionContext& context, FunctionData& bind_data_p,
                       GlobalFunctionData& gstate, LocalFunctionData& lstate) {
  auto& global_state = downCast<ArrowWriteGlobalState>(gstate);
  auto& local_state = downCast<ArrowWriteLocalState>(lstate);
  if (local_state.appender) {
    ArrowWriteFlushAppender(global_state, local_state);
  }
  if (!local_state.buffer) {
    return;
  }
  local_state.append_state.current_chunk_state.handles.clear();
  std::unique_lock<absl::Mutex> guard(global_state.combine_lock);
  if (global_state.combine_buffer) {
    global_state.combine_buffer->Combine(*local_state.buffer);
  } else {
    global_state.combine_buffer = std::move(local_state.buffer);
  }
  const auto batch_rows =
    ArrowWriteBatchRows(downCast<ArrowWriteBindData>(bind_data_p));
  if (global_state.combine_buffer->Count() < batch_rows / 2) {
    return;
  }
  const auto combined = std::move(global_state.combine_buffer);
  guard.unlock();
  ArrowWriteFlushCollection(global_state, *local_state.serializer, *combined);
}

optional_idx ArrowWriteDesiredBatchSize(ClientContext& context,
                                        FunctionData& bind_data_p) {
  auto& bind_data = downCast<ArrowWriteBindData>(bind_data_p);
  return optional_idx(bind_data.row_group_size);
}

struct ArrowWriteBatchData : public PreparedBatchData {
  std::unique_ptr<ColumnDataCollectionSerializer> serializer;
};

// Batch preparation runs concurrently and only reads the shared schema.
std::unique_ptr<PreparedBatchData> ArrowWritePrepareBatch(
  ClientContext& context, FunctionData& bind_data, GlobalFunctionData& gstate,
  std::unique_ptr<ColumnDataCollection> collection) {
  auto& global_state = downCast<ArrowWriteGlobalState>(gstate);

  auto batch = std::make_unique<ArrowWriteBatchData>();
  batch->serializer = global_state.writer->NewSerializer();
  batch->serializer->Serialize(*collection);
  collection->Reset();

  return std::move(batch);
}

void ArrowWriteFlushBatch(ClientContext& context, FunctionData& bind_data,
                          GlobalFunctionData& gstate,
                          PreparedBatchData& batch_p) {
  auto& global_state = downCast<ArrowWriteGlobalState>(gstate);
  auto& batch = downCast<ArrowWriteBatchData>(batch_p);
  global_state.writer->Flush(*batch.serializer);
}

std::optional<LogicalType> ArrowWrittenType(ClientContext& context,
                                            const LogicalType& type,
                                            CopyToType copy_to_type) {
  if (irs::pg::IsWrittenAsText(type) || type.id() == LogicalTypeId::ENUM) {
    return LogicalType(LogicalTypeId::VARCHAR);
  }
  const bool is_export = copy_to_type == CopyToType::EXPORT_DATABASE;
  if (!is_export && Settings::Get<ArrowLosslessConversionSetting>(context)) {
    return std::nullopt;
  }
  switch (type.id()) {
    case LogicalTypeId::BIT:
    case LogicalTypeId::TIME_TZ:
      return LogicalType(LogicalTypeId::VARCHAR);
    case LogicalTypeId::UHUGEINT:
      return is_export ? LogicalType(LogicalTypeId::VARCHAR)
                       : LogicalType::DECIMAL(Decimal::MAX_WIDTH_INT128, 0);
    default:
      return std::nullopt;
  }
}

}  // namespace

void RegisterArrowStreamCopyFunction(BuiltinFunctions& loader) {
  CopyFunction function("arrows");
  function.written_type = ArrowWrittenType;
  function.copy_options = ArrowListCopyOptions;
  function.copy_to_bind = ArrowWriteBind;
  function.copy_to_initialize_global = ArrowWriteInitializeGlobal;
  function.copy_to_initialize_local = ArrowWriteInitializeLocal;
  function.copy_to_sink = ArrowWriteSink;
  function.copy_to_combine = ArrowWriteCombine;
  function.parallel_sink = true;
  function.copy_to_finalize = ArrowWriteFinalize;
  function.execution_mode = CopyFunction::ParallelUnlessOrdered;
  function.copy_from_bind = TableFunctionMultiFileWrapper::MultiFileBindCopy;
  function.copy_from_function = ReadArrowStreamFunction();
  function.prepare_batch = ArrowWritePrepareBatch;
  function.flush_batch = ArrowWriteFlushBatch;
  function.desired_batch_size = ArrowWriteDesiredBatchSize;
  SetCopyFileCallbacks(function);

  function.extension = "arrows";
  loader.AddFunction(function);

  function.name = "arrow";
  function.extension = "arrow";
  loader.AddFunction(function);
}

}  // namespace duckdb::ext_arrow
