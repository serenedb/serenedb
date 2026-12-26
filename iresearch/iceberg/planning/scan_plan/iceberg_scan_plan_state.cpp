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

#include "iresearch/iceberg/planning/scan_plan/iceberg_scan_plan_state.hpp"

#include "iresearch/iceberg/planning/iceberg_multi_file_reader.hpp"
#include "iresearch/iceberg/planning/scan_plan/iceberg_manifest_store.hpp"
#include "iresearch/iceberg/planning/scan_plan/iceberg_scan_plan_provider.hpp"

namespace duckdb {

IcebergScanPlanState::IcebergScanPlanState(
  ClientContext& context_p, std::shared_ptr<const IcebergScanInfo> scan_info_p)
  : context(context_p),
    fs(FileSystem::GetFileSystem(context)),
    scan_info(std::move(scan_info_p)) {}

void IcebergScanPlanState::NoteReadColumns(
  const std::vector<ColumnIndex>& columns) {
  columns_known = true;
  for (auto& column : columns) {
    if (!column.IsVirtualColumn()) {
      continue;
    }
    row_ids_required |= column.GetPrimaryIndex() == COLUMN_IDENTIFIER_ROW_ID;
    sequence_numbers_required |=
      column.GetPrimaryIndex() ==
      IcebergMultiFileReader::COLUMN_IDENTIFIER_LAST_SEQUENCE_NUMBER;
  }
}

IcebergScanPlanState::~IcebergScanPlanState() = default;

IcebergScanPlanProvider& IcebergScanPlanState::GetScanPlanProvider(
  const IcebergTableFilters& filters, const IcebergScanOrder& scan_order) {
  if (!scan_plan_provider) {
    IcebergScanPlanContext plan_context{context,
                                        fs,
                                        scan_info->location,
                                        scan_info->options,
                                        scan_info->snapshot_info,
                                        scan_info->metadata,
                                        scan_info->schema,
                                        scan_info->pending};
    scan_plan_provider = IcebergScanPlanProvider::Create(
      *this, std::move(plan_context), filters, scan_order);
  }
  return *scan_plan_provider;
}

IcebergManifestStore& IcebergScanPlanState::GetManifestStore(
  IcebergScanPlanContext context) {
  if (!manifest_store) {
    manifest_store =
      std::make_unique<IcebergManifestStore>(lock, std::move(context));
  }
  return *manifest_store;
}

}  // namespace duckdb
