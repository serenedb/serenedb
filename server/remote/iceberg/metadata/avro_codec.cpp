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

#include "server/remote/iceberg/metadata/avro_codec.hpp"

#include <absl/strings/match.h>

#include <algorithm>
#include <utility>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/info/copy.hpp"
#include "server/remote/iceberg/file_writer.hpp"

namespace duckdb {
namespace iceberg_avro_codec {
namespace {

bool Compresses(std::string_view property_value) {
  if (property_value.empty() ||
      absl::EqualsIgnoreCase(property_value, "gzip") ||
      absl::EqualsIgnoreCase(property_value, "deflate")) {
    return true;
  }
  if (absl::EqualsIgnoreCase(property_value, "none") ||
      absl::EqualsIgnoreCase(property_value, "null") ||
      absl::EqualsIgnoreCase(property_value, "uncompressed")) {
    return false;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("Unsupported value '", property_value,
            "' for 'write.manifest.compression-codec'; supported: "
            "'gzip'/'deflate' and 'none'/'uncompressed'"));
}

}  // namespace

idx_t WriteAvroFile(
  ClientContext& context, const IcebergTableMetadata& table_metadata,
  const std::string& path, const char* root_name,
  std::span<const std::unique_ptr<IcebergColumnDefinition>> schema,
  child_list_t<Value> file_metadata, idx_t count,
  absl::FunctionRef<void(DataChunk& chunk, idx_t offset, idx_t rows)>
    write_rows) {
  std::vector<Identifier> names;
  std::vector<LogicalType> types;
  child_list_t<Value> field_ids;
  names.reserve(schema.size());
  types.reserve(schema.size());
  field_ids.reserve(schema.size());
  for (const auto& column : schema) {
    names.emplace_back(column->name);
    types.push_back(column->type);
    field_ids.emplace_back(column->name, column->GetFieldIds(true));
  }

  CopyInfo info;
  info.format = "avro";
  info.file_path = path;
  info.options["root_name"].push_back(Value(root_name));
  info.options["field_ids"].push_back(Value::STRUCT(std::move(field_ids)));
  info.options["sanitize_field_names"].push_back(Value::BOOLEAN(true));
  if (Compresses(
        table_metadata.GetTableProperty("write.manifest.compression-codec"))) {
    info.options["codec"].push_back(Value("deflate"));
  }
  if (!file_metadata.empty()) {
    info.options["metadata"].push_back(Value::STRUCT(std::move(file_metadata)));
  }

  IcebergFileWriter file{context, info, names, types};
  DataChunk chunk;
  chunk.Initialize(context, types, STANDARD_VECTOR_SIZE);
  for (idx_t offset = 0; offset < count; offset += STANDARD_VECTOR_SIZE) {
    const auto rows = std::min<idx_t>(STANDARD_VECTOR_SIZE, count - offset);
    write_rows(chunk, offset, rows);
    chunk.SetChildCardinality(rows);
    file.Write(chunk);
    chunk.Reset();
  }
  const auto& written = file.Close();
  SDB_ASSERT(written.row_count == count);
  return written.file_size_bytes;
}

}  // namespace iceberg_avro_codec
}  // namespace duckdb
