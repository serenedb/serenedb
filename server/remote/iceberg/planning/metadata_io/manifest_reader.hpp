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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"
#include "server/remote/iceberg/metadata/manifest_list.hpp"
#include "server/remote/iceberg/metadata/partition_spec.hpp"

namespace duckdb {

struct IcebergManifestReaderInput {
 public:
  IcebergManifestReaderInput(const IcebergManifestMetadata& metadata,
                             const IcebergPartitionSpec& partition_spec,
                             int32_t table_format_version)
    : metadata(metadata),
      partition_spec(partition_spec),
      table_format_version(table_format_version) {}

 public:
  const IcebergManifestMetadata& metadata;
  const IcebergPartitionSpec& partition_spec;
  const int32_t table_format_version;
};

namespace manifest_file {

void ReadChunk(DataChunk& chunk,
               const std::map<idx_t, LogicalType>& partition_field_id_to_type,
               IcebergManifestReaderInput& reader_input,
               irs::TrackedVector<IcebergManifestEntry>& result);

}  // namespace manifest_file
}  // namespace duckdb
