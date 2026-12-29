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

#include <string>

#include "iresearch/types/value.hpp"
#include "server/parser/info/copy.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"

namespace duckdb {
namespace iceberg_avro_codec {

//! How a manifest or a manifest list is written. The property
//! `write.manifest.compression-codec` picks the Avro codec: ""/"gzip"/"deflate"
//! -> "deflate" (Java default), "none"/"null"/"uncompressed" -> no compression.
//! Throws on any other value.
CopyInfo AvroFile(const IcebergTableMetadata& table_metadata,
                  const std::string& path, const char* root_name,
                  child_list_t<Value> field_ids);

}  // namespace iceberg_avro_codec
}  // namespace duckdb
