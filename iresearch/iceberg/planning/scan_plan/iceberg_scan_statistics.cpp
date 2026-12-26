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

#include "iresearch/iceberg/planning/scan_plan/iceberg_scan_statistics.hpp"

namespace duckdb {

IcebergScanStatistics::IcebergScanStatistics(const std::vector<BoundIcebergManifestListEntry> &data_manifests_p,
                                             const std::vector<bool> &data_manifest_matches_p,
                                             const std::vector<BoundIcebergManifestListEntry> &delete_manifests_p,
                                             const std::vector<bool> &delete_manifest_matches_p)
    : data_manifests(data_manifests_p), data_manifest_matches(data_manifest_matches_p),
      delete_manifests(delete_manifests_p), delete_manifest_matches(delete_manifest_matches_p) {
	D_ASSERT(data_manifests.size() == data_manifest_matches.size());
	D_ASSERT(delete_manifests.size() == delete_manifest_matches.size());
}

std::optional<idx_t> IcebergScanStatistics::CountDataRows() const {
	idx_t count = 0;
	for (idx_t i = 0; i < data_manifests.size(); i++) {
		if (!data_manifest_matches[i]) {
			continue;
		}
		auto &counts = data_manifests[i].entry.file.counts;
		if (!counts || !counts->added_rows_count || !counts->existing_rows_count) {
			return std::nullopt;
		}
		count += *counts->added_rows_count + *counts->existing_rows_count;
	}
	return count;
}

std::optional<idx_t> IcebergScanStatistics::EstimateCardinality() const {
	auto cardinality = CountDataRows();
	if (!cardinality) {
		return std::nullopt;
	}
	for (idx_t i = 0; i < delete_manifests.size(); i++) {
		if (!delete_manifest_matches[i]) {
			continue;
		}
		auto &counts = delete_manifests[i].entry.file.counts;
		if (!counts || !counts->added_rows_count || !counts->existing_rows_count) {
			return std::nullopt;
		}
		// Both added and existing delete files are live. Deletes can overlap, so clamp the estimate at zero.
		*cardinality -= std::min(*cardinality, *counts->added_rows_count);
		*cardinality -= std::min(*cardinality, *counts->existing_rows_count);
	}
	return cardinality;
}

std::optional<idx_t> IcebergScanStatistics::ExactRowCount() const {
	for (auto matches : delete_manifest_matches) {
		if (matches) {
			return std::nullopt;
		}
	}
	return CountDataRows();
}

} // namespace duckdb
