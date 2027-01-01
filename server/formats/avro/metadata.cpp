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

#include "server/formats/avro/metadata.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/formats/avro/reader.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

struct AvroMetadataBindData : public TableFunctionData {
  std::string file_path;
};

struct AvroMetadataGlobalState : public GlobalTableFunctionState {
  std::vector<AvroMetadataEntry> metadata;
  idx_t offset = 0;
};

std::unique_ptr<FunctionData> AvroMetadataBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto result = std::make_unique<AvroMetadataBindData>();
  result->file_path = input.inputs[0].ToString();
  sdb::ConnectionContext::Get(context).CheckFileAccess(
    result->file_path, RoleCapability::ReadServerFiles);
  names.emplace_back("key");
  return_types.emplace_back(LogicalType::VARCHAR);
  names.emplace_back("value");
  return_types.emplace_back(LogicalType::BLOB);
  return std::move(result);
}

std::unique_ptr<GlobalTableFunctionState> AvroMetadataInit(
  ClientContext& context, TableFunctionInitInput& input) {
  auto& bind_data = downCast<AvroMetadataBindData>(*input.bind_data);
  auto result = std::make_unique<AvroMetadataGlobalState>();
  AvroSource source(context, OpenFileInfo(bind_data.file_path));
  result->metadata = std::move(source.header.metadata);
  for (auto& entry : result->metadata) {
    if (!irs::utf8_utils::IsValid(entry.key.data(), entry.key.size())) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
                      ERR_MSG("Avro file \"", bind_data.file_path,
                              "\" has a metadata key that is not valid UTF-8"));
    }
  }
  return std::move(result);
}

void AvroMetadataFunction(ClientContext& context, TableFunctionInput& data_p,
                          DataChunk& output) {
  auto& gstate = downCast<AvroMetadataGlobalState>(*data_p.global_state);
  const idx_t count = std::min<idx_t>(STANDARD_VECTOR_SIZE,
                                      gstate.metadata.size() - gstate.offset);
  auto keys = FlatVector::Writer<string_t>(output.data[0], count);
  auto values = FlatVector::Writer<string_t>(output.data[1], count);
  for (idx_t i = 0; i < count; i++) {
    auto& entry = gstate.metadata[gstate.offset + i];
    keys.WriteValue(string_t(entry.key));
    values.WriteValue(string_t(entry.value));
  }
  gstate.offset += count;
  output.SetChildCardinality(count);
}

}  // namespace

TableFunction AvroMetadata::GetFunction() {
  return TableFunction(
    "avro_metadata",
    FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
    AvroMetadataFunction, AvroMetadataBind, AvroMetadataInit);
}

}  // namespace duckdb
