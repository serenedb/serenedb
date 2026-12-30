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

#include <span>

#include "iresearch/utils/memory/tracked.hpp"
#include "server/remote/iceberg/planning/metadata_io/bound_manifest_list_entry.hpp"
#include "server/remote/iceberg/planning/table_filter.hpp"

namespace duckdb {

class FileSystem;
class IcebergScanPlanProvider;
struct IcebergTableMetadata;
class IcebergTableSchema;
struct IcebergFilePruner;
struct IcebergOptions;

struct IcebergDeletePlanningContext {
  ClientContext& context;
  FileSystem& fs;
  const std::string& table_path;
  const IcebergOptions& options;
  const IcebergTableMetadata& metadata;
  const IcebergTableSchema& schema;
  const IcebergTableFilters& table_filters;
  std::span<const BoundIcebergManifestListEntry> data_manifests;
  std::span<const BoundIcebergManifestListEntry> delete_manifests;
  const std::vector<bool>& delete_manifest_matches;
  IcebergScanPlanProvider& provider;
};

struct IcebergDeletePlanner {
  static irs::TrackedVector<idx_t> GetDeleteManifestsForDataFile(
    const IcebergDeletePlanningContext& context,
    const BoundIcebergManifestEntry& data_manifest_entry);
  static bool DeleteEntryMatchesFilters(
    const IcebergDeletePlanningContext& context, IcebergFilePruner& pruner,
    idx_t delete_manifest_idx,
    const IcebergManifestEntry& delete_manifest_entry);
  static bool DeleteEntryAppliesToDataFile(
    const IcebergDeletePlanningContext& context,
    const IcebergFilePruner& pruner, idx_t delete_manifest_idx,
    const IcebergManifestEntry& delete_manifest_entry,
    const BoundIcebergManifestEntry& data_manifest_entry);
};

}  // namespace duckdb
