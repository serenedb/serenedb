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

#include "server/remote/iceberg/planning/metadata_io/base_manifest_reader.hpp"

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

class ManifestReader : public BaseManifestReader {
 public:
  ManifestReader(const AvroScan& scan);
  ~ManifestReader() override;

 public:
  void Read();

 public:
  static void ReadChunk(
    DataChunk& chunk,
    const std::map<idx_t, LogicalType>& partition_field_id_to_type,
    IcebergManifestReaderInput& reader_input,
    std::vector<IcebergManifestEntry>& result);

 private:
  optional_idx current_batch;
};

}  // namespace manifest_file
}  // namespace duckdb
