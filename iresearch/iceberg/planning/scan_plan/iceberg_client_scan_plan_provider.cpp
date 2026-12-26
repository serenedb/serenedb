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

#include "iresearch/iceberg/planning/scan_plan/iceberg_scan_plan_provider.hpp"
#include "iresearch/iceberg/planning/scan_plan/iceberg_manifest_store.hpp"

namespace duckdb {

ClientSideScanPlanProvider::ClientSideScanPlanProvider(IcebergScanPlanState &shared_state,
                                                       IcebergScanPlanContext context)
    : store(shared_state.GetManifestStore(std::move(context))) {
}

void ClientSideScanPlanProvider::LoadManifestList() {
	store.LoadManifestList();
}

void ClientSideScanPlanProvider::StartDataManifestScan(const std::vector<bool> &matching_manifests, idx_t filter_count) {
	store.StartDataManifestScan(matching_manifests, filter_count);
}

void ClientSideScanPlanProvider::ReadDeleteManifests(const std::vector<idx_t> &manifest_indexes, idx_t filter_count) {
	store.ReadDeleteManifests(manifest_indexes, filter_count);
}

std::vector<IcebergDeleteFileReference> ClientSideScanPlanProvider::GetDeleteFiles(const std::vector<idx_t> &manifest_indexes) {
	return store.GetDeleteFiles(manifest_indexes);
}

bool ClientSideScanPlanProvider::TryGetNextBatch(IcebergDataViewCursor &cursor) {
	return store.TryGetNextBatch(cursor);
}

void ClientSideScanPlanProvider::FinishScanTasks() {
	store.FinishScanTasks();
}

const std::vector<IcebergManifestListEntry> &ClientSideScanPlanProvider::DataManifests() {
	return store.DataManifests();
}

const std::vector<IcebergManifestListEntry> &ClientSideScanPlanProvider::DeleteManifests() {
	return store.DeleteManifests();
}

std::vector<std::reference_wrapper<const IcebergManifestListEntry>> ClientSideScanPlanProvider::TransactionDataManifests() {
	return store.TransactionDataManifests();
}

std::vector<std::reference_wrapper<const IcebergManifestListEntry>> ClientSideScanPlanProvider::TransactionDeleteManifests() {
	return store.TransactionDeleteManifests();
}

bool ClientSideScanPlanProvider::DeleteFileAppliesToDataFile(const std::string &data_file_path,
                                                             const IcebergFileIdentity &delete_file) const {
	return true;
}

} // namespace duckdb
