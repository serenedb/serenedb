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

#include "server/remote/iceberg/metadata/manifest.hpp"
#include "server/remote/iceberg/metadata/manifest_list.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"
#include "server/remote/iceberg/planning/table_filter.hpp"

namespace duckdb {

struct IcebergFilePruner {
 public:
  IcebergFilePruner(ClientContext& context,
                    const IcebergTableMetadata& metadata,
                    const IcebergTableSchema& schema,
                    const IcebergTableFilters& table_filters)
    : context(context),
      metadata(metadata),
      schema(schema),
      table_filters(table_filters) {}

  bool ManifestMatchesFilter(const IcebergManifestFile& manifest);
  bool FileMatchesFilter(const IcebergManifestFile& manifest_file,
                         const IcebergManifestEntry& manifest_entry);
  bool DeleteManifestMatchesDataFile(
    const IcebergManifestFile& delete_manifest,
    const IcebergManifestFile& data_manifest,
    const IcebergManifestEntry& data_manifest_entry) const;
  bool DeleteFileMatchesDataFile(
    const IcebergManifestFile& delete_manifest,
    const IcebergManifestEntry& delete_manifest_entry,
    const IcebergManifestFile& data_manifest,
    const IcebergManifestEntry& data_manifest_entry) const;

 private:
  struct PartitionFilter {
    idx_t field_idx;
    const ColumnIndex& column;
    std::unique_ptr<ExpressionFilter> filter;
  };

  std::span<const PartitionFilter> PartitionFilters(
    const IcebergPartitionSpec& spec);
  bool FilePartitionMatchesFilter(const IcebergDataFile& data_file,
                                  const IcebergManifestFile& manifest_file);
  bool EqualityDeleteMatchesDataFile(const IcebergDataFile& delete_file,
                                     const IcebergDataFile& data_file) const;

 private:
  ClientContext& context;
  const IcebergTableMetadata& metadata;
  const IcebergTableSchema& schema;
  const IcebergTableFilters& table_filters;
  //! The filters on the partition fields of the last partition spec
  const IcebergPartitionSpec* filtered_spec = nullptr;
  std::vector<PartitionFilter> partition_filters;
};

}  // namespace duckdb
