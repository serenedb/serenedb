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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/remote/iceberg/planning/scan_plan_provider.hpp"

namespace duckdb {

void ServerSideScanPlanProvider::StartDataManifestScan(
  const std::vector<bool>& matching_manifests, idx_t filter_count) {
  if (data_manifest_scan_started) {
    return;
  }
  data_manifest_scan_started = true;
  for (idx_t i = 0; i < plan.data_manifests.size(); i++) {
    auto& entries = plan.data_manifests[i].GetManifestEntries();
    read_state.PushBatch(
      ManifestReadBatch{i, 0, entries.size(), entries.data()});
  }
}

irs::TrackedVector<IcebergDeleteFileReference>
ServerSideScanPlanProvider::GetDeleteFiles(
  std::span<const idx_t> manifest_indexes) {
  irs::TrackedVector<IcebergDeleteFileReference> result;
  for (auto manifest_idx : manifest_indexes) {
    if (manifest_idx >= plan.delete_manifests.size()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Selected server-side delete manifest index ",
                              manifest_idx, " is out of bounds"));
    }
    auto& manifest_list_entry = plan.delete_manifests[manifest_idx];
    auto& manifest_entries = manifest_list_entry.GetManifestEntries();
    for (idx_t entry_idx = 0; entry_idx < manifest_entries.size();
         entry_idx++) {
      auto& manifest_entry = manifest_entries[entry_idx];
      if (manifest_entry.status != IcebergManifestEntryStatusType::DELETED) {
        result.push_back({manifest_idx, entry_idx});
      }
    }
  }
  return result;
}

bool ServerSideScanPlanProvider::DeleteFileAppliesToDataFile(
  const std::string& data_file_path,
  const IcebergFileIdentity& delete_file) const {
  auto refs = plan.delete_files_by_data_file.find(data_file_path);
  return refs != plan.delete_files_by_data_file.end() &&
         refs->second.count(delete_file);
}

}  // namespace duckdb
