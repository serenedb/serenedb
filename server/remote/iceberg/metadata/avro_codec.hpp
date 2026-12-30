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

#include <memory>
#include <span>
#include <string>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/remote/iceberg/metadata/column_definition.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"

namespace duckdb {
namespace iceberg_avro_codec {

//! Writes a manifest or a manifest list and returns its size. `write_rows`
//! fills a chunk with `rows` records from `offset` on. The property
//! `write.manifest.compression-codec` picks the Avro codec: ""/"gzip"/"deflate"
//! -> "deflate" (Java default), "none"/"null"/"uncompressed" -> no compression.
//! Throws on any other value.
idx_t WriteAvroFile(
  ClientContext& context, const IcebergTableMetadata& table_metadata,
  const std::string& path, const char* root_name,
  std::span<const std::unique_ptr<IcebergColumnDefinition>> schema,
  child_list_t<Value> file_metadata, idx_t count,
  absl::FunctionRef<void(DataChunk& chunk, idx_t offset, idx_t rows)>
    write_rows);

}  // namespace iceberg_avro_codec
}  // namespace duckdb
