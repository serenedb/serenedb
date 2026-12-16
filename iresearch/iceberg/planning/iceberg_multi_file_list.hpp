//===----------------------------------------------------------------------===//
//                         DuckDB
//
// planning/iceberg_multi_file_list.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/multi_file/multi_file_list.hpp"
#include "iresearch/common/multi_file/multi_file_data.hpp"
#include "iresearch/planner/table_filter.hpp"

#include "iresearch/iceberg/planning/deletes/iceberg_delete_file_scanner.hpp"
#include "iresearch/iceberg/planning/scan_plan/iceberg_scan_planner.hpp"

namespace duckdb {

struct IcebergMultiFileList : public MultiFileList {
public:
	IcebergMultiFileList(ClientContext &context, std::shared_ptr<IcebergScanInfo> scan_info, const std::string &path,
	                     const IcebergOptions &options);
	~IcebergMultiFileList() override;

	std::unique_ptr<MultiFileList> DynamicFilterPushdown(MultiFileDynamicPushdownInfo &pushdown_info) const override;
	std::unique_ptr<MultiFileList> ComplexFilterPushdown(ClientContext &context, const MultiFileOptions &options,
	                                                MultiFilePushdownInfo &info,
	                                                std::vector<std::unique_ptr<Expression>> &filters) const override;
	std::vector<OpenFileInfo> GetAllFiles() const override;
	FileExpandResult GetExpandResult() const override;
	idx_t GetTotalFileCount() const override;
	std::unique_ptr<NodeStatistics> GetCardinality(ClientContext &context) const override;
	OpenFileInfo GetFile(idx_t i) const override;

	void SetTable(IcebergTableSchemaVersion &table);
	optional_ptr<IcebergTableSchemaVersion> GetTable() const;
	void Bind(std::vector<LogicalType> &return_types, std::vector<Identifier> &names);
	std::shared_ptr<IcebergDeleteData> GetExistingPositionalDeleteData(const std::string &file_path) const;
	IcebergDeletePlan ProcessDeletes(const IcebergFileScanTask &task) const;
	IcebergScanPlanner &GetScanPlanner();
	const IcebergScanPlanner &GetScanPlanner() const;

private:
	IcebergMultiFileList(std::unique_ptr<IcebergScanPlanner> planner,
	                     std::shared_ptr<IcebergDeleteExecutionState> delete_execution);
	std::unique_ptr<IcebergMultiFileList> PushdownInternal(TableFilterSet &new_filters,
	                                                  const std::vector<ColumnIndex> &column_indexes) const;
	OpenFileInfo GetFileInternal(idx_t file_id) const;

private:
	std::unique_ptr<IcebergScanPlanner> planner;
	bool have_bound = false;
	std::vector<std::string> names;
	std::vector<LogicalType> types;
	//! Filtered MultiFileList views share execution caches just as they share metadata planning state.
	std::shared_ptr<IcebergDeleteExecutionState> delete_execution;
};

} // namespace duckdb
