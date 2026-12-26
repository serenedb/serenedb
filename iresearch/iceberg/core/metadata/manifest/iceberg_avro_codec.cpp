////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/iceberg/core/metadata/manifest/iceberg_avro_codec.hpp"

#include <absl/strings/match.h>

#include "iresearch/common/exception.hpp"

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
  throw NotImplementedException(
    "Unsupported value '%s' for 'write.manifest.compression-codec'; supported: "
    "'gzip'/'deflate' and "
    "'none'/'uncompressed'",
    property_value);
}

}  // namespace

CopyInfo AvroFile(const IcebergTableMetadata& table_metadata,
                  const std::string& path, const char* root_name,
                  child_list_t<Value> field_ids) {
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
  return info;
}

}  // namespace iceberg_avro_codec
}  // namespace duckdb
