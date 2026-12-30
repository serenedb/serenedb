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

namespace duckdb::manifest_list {

//! Produces IcebergManifests read, from the 'manifest_list'
class ManifestListReader : public BaseManifestReader {
 public:
  ManifestListReader(const AvroScan& scan) : BaseManifestReader(scan) {}

 public:
  void Read();

 public:
  static void ReadChunk(DataChunk& chunk, int32_t table_format_version,
                        irs::TrackedVector<IcebergManifestListEntry>& result);
};

}  // namespace duckdb::manifest_list
