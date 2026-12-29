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

#pragma once

#include <absl/functional/function_ref.h>

#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/types/value.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/remote/iceberg/metadata/avro_fields.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"

namespace duckdb {

struct IcebergAvroFile {
  const std::string& path;
  std::string_view root_name;
  std::span<const IcebergAvroField> fields;
  child_list_t<Value> metadata;
};

//! Writes a manifest or a manifest list and returns its size. The property
//! `write.manifest.compression-codec` picks the Avro codec: ""/"gzip"/"deflate"
//! -> "deflate" (Java default), "none"/"null"/"uncompressed" -> no compression.
//! Throws on any other value.
idx_t WriteAvroFile(
  ClientContext& context, const IcebergTableMetadata& table,
  IcebergAvroFile file, idx_t rows,
  absl::FunctionRef<void(DataChunk& chunk, idx_t offset, idx_t count)> fill);

template<typename T, typename V>
void WriteOptional(VectorWriter<T>& writer, const std::optional<V>& value) {
  if (value) {
    writer.WriteValue(T(*value));
  } else {
    writer.WriteNull();
  }
}

inline void WriteBlob(VectorWriter<string_t>& writer, const Value& value) {
  if (value.IsNull()) {
    writer.WriteNull();
  } else {
    writer.WriteValue(value.GetValueUnsafe<string_t>());
  }
}

}  // namespace duckdb
