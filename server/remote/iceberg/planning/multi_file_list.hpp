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

#include "iresearch/io/files/file_list.hpp"
#include "server/formats/multi_file/data.hpp"
#include "server/formats/multi_file/pushdown.hpp"
#include "server/planner/filter/table_filter.hpp"
#include "server/remote/iceberg/planning/delete_file_scanner.hpp"
#include "server/remote/iceberg/planning/scan_planner.hpp"

namespace duckdb {

struct IcebergMultiFileList : public MultiFileList {
 public:
  IcebergMultiFileList(ClientContext& context,
                       std::shared_ptr<const IcebergScanInfo> scan_info);

  std::unique_ptr<MultiFileList> DynamicFilterPushdown(
    MultiFileDynamicPushdownInfo& pushdown_info) const;
  std::unique_ptr<MultiFileList> ComplexFilterPushdown(
    ClientContext& context, MultiFilePushdownInfo& info,
    std::span<const std::unique_ptr<Expression>> filters) const;
  irs::TrackedVector<OpenFileInfo> GetAllFiles() const override;
  FileExpandResult GetExpandResult() const override {
    return FileExpandResult::MULTIPLE_FILES;
  }
  idx_t GetTotalFileCount() const override {
    return planner->GetTotalFileCount();
  }
  OpenFileInfo GetFile(idx_t i) const override;

  void Bind(std::vector<LogicalType>& return_types,
            std::vector<Identifier>& names) const;
  std::shared_ptr<IcebergDeleteData> GetExistingPositionalDeleteData(
    std::string_view file_path) const {
    return delete_execution->GetExistingPositionalDeleteData(file_path);
  }
  IcebergDeletePlan ProcessDeletes(const IcebergFileScanTask& task) const;
  IcebergScanPlanner& GetScanPlanner() { return *planner; }
  const IcebergScanPlanner& GetScanPlanner() const { return *planner; }

 private:
  IcebergMultiFileList(
    std::unique_ptr<IcebergScanPlanner> planner_p,
    std::shared_ptr<IcebergDeleteExecutionState> delete_execution_p)
    : planner(std::move(planner_p)),
      delete_execution(std::move(delete_execution_p)) {}
  std::unique_ptr<IcebergMultiFileList> PushdownInternal(
    TableFilterSet& new_filters,
    std::span<const ColumnIndex> column_indexes) const;

 private:
  std::unique_ptr<IcebergScanPlanner> planner;
  //! Filtered MultiFileList views share execution caches just as they share
  //! metadata planning state.
  std::shared_ptr<IcebergDeleteExecutionState> delete_execution;
};

}  // namespace duckdb
