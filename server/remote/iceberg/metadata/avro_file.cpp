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

#include "server/remote/iceberg/metadata/avro_file.hpp"

#include <absl/strings/match.h>

#include <algorithm>
#include <utility>
#include <vector>

#include "iresearch/utils/error/exception.hpp"
#include "server/formats/field_ids.hpp"
#include "server/remote/iceberg/file_writer.hpp"

namespace duckdb {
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
  throw NotImplementedException(
    "Unsupported value '%s' for 'write.manifest.compression-codec'; supported: "
    "'gzip'/'deflate' and "
    "'none'/'uncompressed'",
    property_value);
}

Value FieldIdOf(const IcebergAvroField& field) {
  child_list_t<Value> id;
  id.reserve(field.children.size() + 2);
  id.emplace_back(FieldID::DUCKDB_FIELD_ID, Value::INTEGER(field.id));
  id.emplace_back(FieldID::DUCKDB_NULLABLE, Value::BOOLEAN(field.nullable));
  for (const auto& child : field.children) {
    id.emplace_back(child.name, FieldIdOf(child));
  }
  return Value::STRUCT(std::move(id));
}

}  // namespace

idx_t WriteAvroFile(
  ClientContext& context, const IcebergTableMetadata& table,
  IcebergAvroFile file, idx_t rows,
  absl::FunctionRef<void(DataChunk& chunk, idx_t offset, idx_t count)> fill) {
  child_list_t<Value> ids;
  std::vector<Identifier> names;
  std::vector<LogicalType> types;
  ids.reserve(file.fields.size());
  names.reserve(file.fields.size());
  types.reserve(file.fields.size());
  for (const auto& field : file.fields) {
    ids.emplace_back(field.name, FieldIdOf(field));
    names.push_back(field.name);
    types.push_back(field.type);
  }
  CopyInfo info;
  info.format = "avro";
  info.file_path = file.path;
  info.options["root_name"].push_back(Value(file.root_name));
  info.options["field_ids"].push_back(Value::STRUCT(std::move(ids)));
  info.options["sanitize_field_names"].push_back(Value::BOOLEAN(true));
  if (Compresses(table.GetTableProperty("write.manifest.compression-codec"))) {
    info.options["codec"].push_back(Value("deflate"));
  }
  if (!file.metadata.empty()) {
    info.options["metadata"].push_back(Value::STRUCT(std::move(file.metadata)));
  }

  IcebergFileWriter writer(context, info, names, types);
  DataChunk chunk;
  chunk.Initialize(context, types, STANDARD_VECTOR_SIZE);
  for (idx_t offset = 0; offset < rows; offset += STANDARD_VECTOR_SIZE) {
    const auto count = std::min<idx_t>(STANDARD_VECTOR_SIZE, rows - offset);
    if (offset != 0) {
      chunk.Reset();
    }
    fill(chunk, offset, count);
    chunk.SetChildCardinality(count);
    writer.Write(chunk);
  }
  const auto& written = writer.Close();
  if (written.row_count != rows) {
    throw InternalException(
      "Avro copy of '%s' failed, expected %d rows written, found only %d",
      file.path, rows, written.row_count);
  }
  return written.file_size_bytes;
}

}  // namespace duckdb
