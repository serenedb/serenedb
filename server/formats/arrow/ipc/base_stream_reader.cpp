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

#include "server/formats/arrow/ipc/base_stream_reader.hpp"

#include <absl/strings/str_join.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/arrow/schema_util.hpp"

namespace duckdb {
namespace ext_arrow {

const ArrowSchema* IPCStreamReader::GetBaseSchema() {
  if (base_schema->release) {
    return base_schema.get();
  }
  ReadNextMessage({ArrowIpcMessageType::SCHEMA}, /*end_of_stream_ok*/ false);
  DecodeSchema();
  return base_schema.get();
}

void IPCStreamReader::DecodeSchema() {
  SetSchema(ArrowIpcDecodeSchema(message.schema));
}

void IPCStreamReader::SetSchema(ArrowIpcSchema schema) {
  auto new_decoder = std::make_unique<ArrowIpcDecoder>(schema, allocator);
  new_decoder->SetValidation(validation);
  if (decoder) {
    new_decoder->ShareDictionaries(decoder->Dictionaries());
  }
  decoder = std::move(new_decoder);
  big_endian = schema.big_endian;
  base_schema = std::move(schema.schema);
}

bool IPCStreamReader::HasProjection() const {
  return !projected_columns.empty();
}

bool IPCStreamReader::NeedsEndianSwap() const { return big_endian; }

const ArrowSchema* IPCStreamReader::GetOutputSchema() {
  if (HasProjection()) {
    return projected_schema.get();
  }
  return GetBaseSchema();
}

bool IPCStreamReader::GetNextBatch(ArrowArray* out) {
  while (true) {
    const auto message_type =
      ReadNextMessage({ArrowIpcMessageType::RECORD_BATCH,
                       ArrowIpcMessageType::DICTIONARY_BATCH});
    if (message_type == ArrowIpcMessageType::NONE) {
      out->release = nullptr;
      return false;
    }
    if (message_type == ArrowIpcMessageType::RECORD_BATCH) {
      break;
    }
    decoder->DecodeDictionary(message, GetBody());
  }
  decoder->DecodeBatch(message, GetBody(), projected_columns, *out);
  return true;
}

void IPCStreamReader::SetColumnProjection(
  const std::vector<idx_t>& column_indexes) {
  if (column_indexes.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Can't request zero fields projected from IpcStreamReader"));
  }
  // Ensure we have a file schema to work with
  GetBaseSchema();
  ArrowSchemaWrapper schema;
  ArrowSchemaInitOwned(schema.arrow_schema, "+s", std::string(),
                       column_indexes.size());
  for (idx_t i = 0; i < column_indexes.size(); i++) {
    ArrowSchemaCopy(*base_schema->children[column_indexes[i]],
                    *schema->children[i]);
  }
  projected_columns = column_indexes;
  projected_schema = std::move(schema);
}

idx_t IPCStreamReader::DecodeMetadata() {
  // A stream written before Arrow 0.15 has no continuation token: its prefix is
  // the size alone
  if (message_prefix.continuation_token != kContinuationToken) {
    const auto size = static_cast<int32_t>(message_prefix.continuation_token);
    if (size < 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Expected continuation token (0xFFFFFFFF) but got ",
                message_prefix.continuation_token));
    }
    return sizeof(uint32_t) + static_cast<idx_t>(size);
  }
  if (message_prefix.metadata_size < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Arrow IPC message metadata size ",
                            message_prefix.metadata_size, " is negative"));
  }
  return sizeof(message_prefix) +
         static_cast<idx_t>(message_prefix.metadata_size);
}

bool IPCStreamReader::DecodeHeaderBuffer(const_data_ptr_t header, idx_t size) {
  const idx_t prefix = message_prefix.continuation_token == kContinuationToken
                         ? sizeof(message_prefix)
                         : sizeof(uint32_t);
  header_size_bytes = size;
  if (size <= prefix) {
    finished = true;
    return true;
  }
  message = ArrowIpcMessage::Parse(header + prefix, size - prefix);
  return false;
}

ArrowIpcMessageType IPCStreamReader::DecodeMessage() {
  const auto message_header_size = DecodeMetadata();
  if (DecodeHeader(message_header_size)) {
    return ArrowIpcMessageType::NONE;
  }
  DecodeBody();
  return message.type;
}

ArrowIpcMessageType IPCStreamReader::ReadNextMessage(
  std::vector<ArrowIpcMessageType> expected_types, bool end_of_stream_ok) {
  const auto actual_type = ReadNextMessage();
  if (end_of_stream_ok && actual_type == ArrowIpcMessageType::NONE) {
    return actual_type;
  }
  for (const auto expected_type : expected_types) {
    if (expected_type == actual_type) {
      return actual_type;
    }
  }
  const auto expected = absl::StrJoin(
    expected_types, " or ", [](std::string* out, ArrowIpcMessageType type) {
      out->append(MessageTypeString(type));
    });
  const char* actual = actual_type == ArrowIpcMessageType::NONE
                         ? "end of stream"
                         : MessageTypeString(actual_type);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
    ERR_MSG("Expected ", expected, " Arrow IPC message but got ", actual));
}

const char* IPCStreamReader::MessageTypeString(
  ArrowIpcMessageType message_type) {
  switch (message_type) {
    case ArrowIpcMessageType::SCHEMA:
      return "Schema";
    case ArrowIpcMessageType::RECORD_BATCH:
      return "RecordBatch";
    case ArrowIpcMessageType::DICTIONARY_BATCH:
      return "DictionaryBatch";
    case ArrowIpcMessageType::TENSOR:
      return "Tensor";
    case ArrowIpcMessageType::SPARSE_TENSOR:
      return "SparseTensor";
    default:
      return "Uninitialized";
  }
}

}  // namespace ext_arrow
}  // namespace duckdb
