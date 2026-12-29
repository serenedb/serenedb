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

#include <map>
#include <vector>

#include "iresearch/vector/data_chunk.hpp"
#include "server/remote/iceberg/metadata/manifest_list.hpp"

namespace duckdb {

void ReadManifestChunk(
  DataChunk& chunk,
  const std::map<idx_t, LogicalType>& partition_field_id_to_type,
  const IcebergManifestMetadata& metadata,
  const IcebergPartitionSpec& partition_spec, int32_t table_format_version,
  std::vector<IcebergManifestEntry>& result);

}  // namespace duckdb
