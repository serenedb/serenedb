#include "iresearch/iceberg/planning/iceberg_multi_file_list.hpp"
#include "iresearch/iceberg/planning/iceberg_multi_file_reader.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/optimizer/filter_combiner.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/table_filter_set.hpp"
#include "iresearch/storage/table/row_group_reorderer.hpp"

#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"
#include "iresearch/utils/containers/reserve.hpp"

namespace duckdb {

IcebergMultiFileList::IcebergMultiFileList(ClientContext &context, std::shared_ptr<IcebergScanInfo> scan_info,
                                           const std::string &path, const IcebergOptions &options)
    : planner(std::make_unique<IcebergScanPlanner>(context, std::move(scan_info), path, options)),
      delete_execution(std::make_shared<IcebergDeleteExecutionState>()) {
}

IcebergMultiFileList::IcebergMultiFileList(std::unique_ptr<IcebergScanPlanner> planner_p,
                                           std::shared_ptr<IcebergDeleteExecutionState> delete_execution_p)
    : planner(std::move(planner_p)), delete_execution(std::move(delete_execution_p)) {
}

IcebergMultiFileList::~IcebergMultiFileList() {
}

IcebergScanPlanner &IcebergMultiFileList::GetScanPlanner() {
	return *planner;
}

const IcebergScanPlanner &IcebergMultiFileList::GetScanPlanner() const {
	return *planner;
}

void IcebergMultiFileList::SetTable(IcebergTableSchemaVersion &table) {
	planner->SetTable(table);
}

optional_ptr<IcebergTableSchemaVersion> IcebergMultiFileList::GetTable() const {
	return planner->GetTable();
}

void IcebergMultiFileList::Bind(std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	if (have_bound) {
		names = StringsToIdentifiers(this->names);
		return_types = types;
		return;
	}
	if (!planner->HasScanInfo()) {
		D_ASSERT(!planner->GetPath().empty());
		CatalogEntryRetriever retriever(planner->GetContext());
		auto resolved_metadata =
		    IcebergUtils::ResolveTableMetadata(retriever, planner->GetPath(), planner->GetOptions());
		auto temp_data = std::make_unique<IcebergScanTemporaryData>(std::move(resolved_metadata.metadata));
		auto &metadata = temp_data->metadata;
		auto snapshot_info = metadata.GetSnapshot(*planner->GetOptions().snapshot_lookup);
		auto &schema = metadata.GetSchemaFromId(snapshot_info.schema_id);
		planner->SetScanInfo(std::make_shared<IcebergScanInfo>(resolved_metadata.table_location, std::move(temp_data),
		                                                      snapshot_info, schema));
	}
	irs::containers::ReserveMore(names, planner->GetSchema().columns.size());
	irs::containers::ReserveMore(return_types, planner->GetSchema().columns.size());
	for (auto &schema_entry : planner->GetSchema().columns) {
		names.push_back(Identifier(schema_entry->name));
		return_types.push_back(schema_entry->type);
	}
	QueryResult::DeduplicateColumns(names);
	have_bound = true;
	this->names = IdentifiersToStrings(names);
	types = return_types;
}

std::shared_ptr<IcebergDeleteData> IcebergMultiFileList::GetExistingPositionalDeleteData(const std::string &file_path) const {
	return delete_execution->GetExistingPositionalDeleteData(file_path);
}

IcebergDeletePlan IcebergMultiFileList::ProcessDeletes(const IcebergFileScanTask &task) const {
	IcebergDeleteExecutionContext execution {planner->GetContext(), FileSystem::GetFileSystem(planner->GetContext()),
	                                         planner->GetPath(), planner->GetOptions(), planner->GetMetadata()};
	return delete_execution->ProcessDeletes(execution, task.original_file_path, task.delete_files);
}

std::unique_ptr<IcebergMultiFileList>
IcebergMultiFileList::PushdownInternal(TableFilterSet &new_filters, const std::vector<ColumnIndex> &column_indexes) const {
	IcebergTableFilters result_filter_set;
	for (auto &entry : new_filters) {
		auto projection_index = ProjectionIndex(entry.GetIndex().GetIndex());
		auto &column_index = column_indexes[projection_index];
		auto primary_index = column_index.GetPrimaryIndex();
		if (primary_index >= names.size()) {
			continue;
		}
		auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "IcebergMultiFileList::PushdownInternal");
		result_filter_set.PushFilter(column_index, filter.Copy());
	}
	auto result = std::unique_ptr<IcebergMultiFileList>(
	    new IcebergMultiFileList(planner->CreateView(std::move(result_filter_set)), delete_execution));
	result->have_bound = true;
	result->names = names;
	result->types = types;
	return result;
}

std::unique_ptr<MultiFileList>
IcebergMultiFileList::DynamicFilterPushdown(MultiFileDynamicPushdownInfo &pushdown_info) const {
	auto &column_indexes = pushdown_info.column_indexes;
	auto &filters = pushdown_info.filters;
	if (!filters.HasFilters()) {
		return nullptr;
	}

	auto filters_copy = filters.Copy();
	D_ASSERT(filters_copy->FilterCount() >= planner->Filters().FilterCount());
	bool filters_changed = false;
	for (auto &entry : filters) {
		auto &filter =
		    ExpressionFilter::GetExpressionFilter(entry.Filter(), "IcebergMultiFileList::DynamicFilterPushdown");
		auto column_id = column_indexes[entry.GetIndex().GetIndex()];
		auto previous = planner->Filters().TryGetFilterByColumnIndex(column_id);
		if (!previous || !filter.Equals(*previous)) {
			filters_changed = true;
		}
	}
	return filters_changed ? PushdownInternal(*filters_copy, column_indexes) : nullptr;
}

std::unique_ptr<MultiFileList> IcebergMultiFileList::ComplexFilterPushdown(ClientContext &context, const MultiFileOptions &,
                                                                      MultiFilePushdownInfo &info,
                                                                      std::vector<std::unique_ptr<Expression>> &filters) const {
	if (filters.empty()) {
		return nullptr;
	}
	FilterCombiner combiner(context);
	for (const auto &filter : filters) {
		combiner.AddFilter(filter->Copy());
	}
	std::vector<FilterPushdownResult> unused;
	auto filter_set = combiner.GenerateTableScanFilters(info.column_indexes, unused);
	if (!filter_set.HasFilters()) {
		return nullptr;
	}
	return PushdownInternal(filter_set, info.column_indexes);
}

OpenFileInfo IcebergMultiFileList::GetFileInternal(idx_t file_id) const {
	auto task = planner->GetDataFileDescriptor(file_id);
	if (!task) {
		return OpenFileInfo();
	}
	return IcebergMultiFileReader::FileInfo(task->file_path, task->file_format, task->file_size_in_bytes,
	                                        task->first_row_id, task->sequence_number);
}

std::vector<OpenFileInfo> IcebergMultiFileList::GetAllFiles() const {
	std::vector<OpenFileInfo> result;
	for (idx_t i = 0;; i++) {
		auto file = GetFileInternal(i);
		if (file.path.empty()) {
			break;
		}
		result.push_back(std::move(file));
	}
	return result;
}

FileExpandResult IcebergMultiFileList::GetExpandResult() const {
	if (have_bound) {
		GetFileInternal(1);
	}
	return FileExpandResult::MULTIPLE_FILES;
}

idx_t IcebergMultiFileList::GetTotalFileCount() const {
	return planner->GetTotalFileCount();
}

std::unique_ptr<NodeStatistics> IcebergMultiFileList::GetCardinality(ClientContext &) const {
	return planner->GetCardinality();
}

OpenFileInfo IcebergMultiFileList::GetFile(idx_t file_id) const {
	return GetFileInternal(file_id);
}

} // namespace duckdb
