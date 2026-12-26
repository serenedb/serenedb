////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/iceberg/planning/metadata_io/manifest_list/bound_iceberg_manifest_list_entry.hpp"
#include "iresearch/iceberg/planning/pruning/iceberg_table_filter.hpp"

namespace duckdb {

class FileSystem;
class IcebergScanPlanProvider;
struct IcebergTableMetadata;
class IcebergTableSchema;
struct IcebergFilePruner;
struct IcebergOptions;

struct IcebergDeletePlanningContext {
	ClientContext &context;
	FileSystem &fs;
	const std::string &table_path;
	const IcebergOptions &options;
	const IcebergTableMetadata &metadata;
	const IcebergTableSchema &schema;
	const IcebergTableFilters &table_filters;
	const std::vector<BoundIcebergManifestListEntry> &data_manifests;
	const std::vector<BoundIcebergManifestListEntry> &delete_manifests;
	const std::vector<bool> &delete_manifest_matches;
	IcebergScanPlanProvider &provider;
};

struct IcebergDeletePlanner {
	static std::vector<idx_t> GetDeleteManifestsForDataFile(const IcebergDeletePlanningContext &context,
	                                                   const BoundIcebergManifestEntry &data_manifest_entry);
	static bool DeleteEntryMatchesFilters(const IcebergDeletePlanningContext &context, idx_t delete_manifest_idx,
	                                      const IcebergManifestEntry &delete_manifest_entry);
	static bool DeleteEntryAppliesToDataFile(const IcebergDeletePlanningContext &context, idx_t delete_manifest_idx,
	                                         const IcebergManifestEntry &delete_manifest_entry,
	                                         const BoundIcebergManifestEntry &data_manifest_entry,
	                                         const partition_value_map_t &data_partition_values);
};

} // namespace duckdb
