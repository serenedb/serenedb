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

#include "server/remote/iceberg/planning/scan_plan_provider.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_join.h>

#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "server/catalog/view.hpp"
#include "server/execution/scan/row_group_reorderer.hpp"
#include "server/remote/iceberg/catalog/session.hpp"
#include "server/remote/iceberg/logging.hpp"
#include "server/remote/iceberg/planning/expression.hpp"
#include "server/remote/iceberg/planning/scan_order.hpp"
#include "server/remote/iceberg/planning/table_filter.hpp"
#include "server/remote/source.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

enum class ScanPlanningMode : uint8_t {
  UNSPECIFIED,
  SERVER_SIDE_ONLY,
  CLIENT_SIDE_ONLY,
};

ScanPlanningMode GetScanPlanningMode(const IcebergScanInfo& scan_info) {
  if (!scan_info.table) {
    return ScanPlanningMode::CLIENT_SIDE_ONLY;
  }
  auto& config = sdb::remote::TableOf(*scan_info.table).config;
  auto it = config.find("scan-planning-mode");
  if (it == config.end()) {
    return ScanPlanningMode::UNSPECIFIED;
  }
  auto& mode = it->second;
  if (absl::EqualsIgnoreCase(mode, "client")) {
    return ScanPlanningMode::CLIENT_SIDE_ONLY;
  }
  if (absl::EqualsIgnoreCase(mode, "server")) {
    return ScanPlanningMode::SERVER_SIDE_ONLY;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Table's config 'scan-planning-mode' has unrecognized option: ",
            mode));
}

rest_api_objects::PlanTableScanRequest BuildRequest(
  const IcebergScanPlanContext& context,
  const IcebergTableFilters& table_filters,
  const IcebergScanOrder& scan_order) {
  auto& columns = context.schema.columns;
  rest_api_objects::PlanTableScanRequest request;
  request.snapshot_id = context.snapshot.snapshot->snapshot_id;
  request.case_sensitive = true;
  request.use_snapshot_schema = context.snapshot.snapshot->snapshot_id !=
                                context.metadata.current_snapshot_id;
  for (auto& filter : table_filters) {
    auto primary_index = filter.first.GetPrimaryIndex();
    if (primary_index < columns.size() && !filter.first.HasChildren()) {
      request.filter = IcebergExpression::JoinExpressions(
        "and", std::move(request.filter),
        IcebergExpression::TryConvertFilter(*filter.second->expr,
                                            columns[primary_index]->name));
    }
  }
  auto order = scan_order.GetOptions();
  if (!order) {
    return request;
  }
  if (order->row_limit.IsValid()) {
    request.min_rows_requested = NumericCast<int64_t>(
      order->row_limit.GetIndex() + order->row_group_offset);
  }
  if (order->column_idx.HasPrimaryIndex() &&
      order->column_idx.GetPrimaryIndex() < columns.size()) {
    rest_api_objects::FieldName stats_field;
    stats_field.value = columns[order->column_idx.GetPrimaryIndex()]->name;
    request.stats_fields.emplace().push_back(std::move(stats_field));
  }
  return request;
}

void RequireRowIds(const IcebergServerSideScanPlan& plan) {
  // Without inspecting Parquet we cannot know whether all row IDs are
  // materialized. Fall back rather than silently replacing inherited IDs.
  for (auto& manifest : plan.data_manifests) {
    for (auto& entry : manifest.GetManifestEntries()) {
      if (!entry.data_file.HasFirstRowId()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FDW_ERROR),
          ERR_MSG("Server scan plan is missing first-row-id for file '",
                  entry.data_file.file_path,
                  "', but this scan requires row IDs"));
      }
    }
  }
}

std::unique_ptr<IcebergScanPlanProvider> TryPlanOnServer(
  const IcebergScanInfo& scan_info, const IcebergScanPlanContext& context,
  bool row_ids_required, const IcebergTableFilters& table_filters,
  const IcebergScanOrder& scan_order) {
  try {
    sdb::remote::IcebergCall iceberg{context.context, scan_info.server};
    auto& rest = iceberg.session.Rest();
    if (!rest.Can(sdb::remote::IcebergCan::PlanScan)) {
      return nullptr;
    }
    auto plan =
      PlanOnServer(iceberg.call, rest, scan_info.table->path, context.metadata,
                   BuildRequest(context, table_filters, scan_order));
    if (!plan) {
      return nullptr;
    }
    if (row_ids_required && context.metadata.iceberg_version >= 3) {
      RequireRowIds(*plan);
    }
    if (!plan->storage_credentials.empty()) {
      iceberg.session.TakeKeys(iceberg.call, *scan_info.table,
                               std::move(plan->storage_credentials));
    }
    return std::make_unique<ServerSideScanPlanProvider>(std::move(*plan));
  } catch (const irs::SqlError& error) {
    context.context.InterruptCheck();
    DUCKDB_LOG_WARNING(context.context,
                       "Scan planning failed, Plan resulted in error: %s",
                       irs::pg::FullMessage(error.Error()));
    return nullptr;
  }
}

}  // namespace

std::unique_ptr<IcebergScanPlanProvider> IcebergScanPlanProvider::Create(
  IcebergScanPlanState& shared_state, IcebergScanPlanContext context,
  const IcebergTableFilters& table_filters,
  const IcebergScanOrder& scan_order) {
  if (!context.snapshot.snapshot) {
    return std::make_unique<ClientSideScanPlanProvider>(shared_state, context);
  }
  auto& scan_info = *shared_state.scan_info;
  auto mode = GetScanPlanningMode(scan_info);
  if (mode == ScanPlanningMode::UNSPECIFIED &&
      !Settings::Get<IcebergUseServerSideScanPlanningSetting>(
        context.context)) {
    mode = ScanPlanningMode::CLIENT_SIDE_ONLY;
  }
  if (mode == ScanPlanningMode::CLIENT_SIDE_ONLY) {
    return std::make_unique<ClientSideScanPlanProvider>(shared_state, context);
  }
  if (shared_state.ServerMayPlan() &&
      !sdb::remote::TableOf(*scan_info.table).changed) {
    if (auto provider =
          TryPlanOnServer(scan_info, context, shared_state.RowIdsRequired(),
                          table_filters, scan_order)) {
      return provider;
    }
  }
  if (mode == ScanPlanningMode::SERVER_SIDE_ONLY) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Unable to plan scan for table ",
              absl::StrJoin(scan_info.table->path, "."),
              ", but table's config disabled non-server-side scan planning"));
  }
  return std::make_unique<ClientSideScanPlanProvider>(shared_state, context);
}

}  // namespace duckdb
