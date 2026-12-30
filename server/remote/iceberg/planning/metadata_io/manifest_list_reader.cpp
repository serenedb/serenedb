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

#include "server/remote/iceberg/planning/metadata_io/manifest_list_reader.hpp"

#include <span>

#include "server/remote/iceberg/metadata/manifest_list.hpp"
#include "server/remote/iceberg/metadata/record_columns.hpp"

namespace duckdb {
namespace manifest_list {

ManifestListReader::ManifestListReader(const AvroScan& scan)
  : BaseManifestReader(scan) {}

ManifestListReader::~ManifestListReader() = default;

void ManifestListReader::Read() {
  if (finished) {
    return;
  }
  ScanInternal();
}

void ManifestListReader::ReadChunk(
  DataChunk& chunk, int32_t table_format_version,
  std::vector<IcebergManifestListEntry>& result) {
  const auto start = result.size();
  result.resize(start + chunk.size());
  const auto manifests = std::span{result}.subspan(start);
  sdb::remote::ForEachColumn<IcebergManifestFile>(
    table_format_version, [&](const auto& column, size_t i) {
      sdb::remote::ReadColumn(column, chunk.data[i], manifests,
                              &IcebergManifestListEntry::file);
    });
  if (table_format_version < 2) {
    //! SPEC: Manifest list fields sequence-number and min-sequence-number must
    //! default to 0
    for (auto& manifest : manifests) {
      manifest.file.sequence_number = 0;
      manifest.file.min_sequence_number = 0;
    }
  }
}

}  // namespace manifest_list
}  // namespace duckdb
