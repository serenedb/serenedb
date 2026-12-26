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

namespace duckdb {

//! Count policy for a pruned manifest view. Does not load manifests or advance scan cursors.
//! Estimates may account for delete counts; exact counts require no matching delete manifests.
class IcebergScanStatistics {
public:
	IcebergScanStatistics(const std::vector<BoundIcebergManifestListEntry> &data_manifests,
	                      const std::vector<bool> &data_manifest_matches,
	                      const std::vector<BoundIcebergManifestListEntry> &delete_manifests,
	                      const std::vector<bool> &delete_manifest_matches);

	std::optional<idx_t> EstimateCardinality() const;
	std::optional<idx_t> ExactRowCount() const;

private:
	std::optional<idx_t> CountDataRows() const;

	const std::vector<BoundIcebergManifestListEntry> &data_manifests;
	const std::vector<bool> &data_manifest_matches;
	const std::vector<BoundIcebergManifestListEntry> &delete_manifests;
	const std::vector<bool> &delete_manifest_matches;
};

} // namespace duckdb
