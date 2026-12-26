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

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/common/types/batched_data_collection.hpp"
#include "iresearch/common/multi_file/multi_file_data.hpp"
#include <list>
#include <absl/synchronization/mutex.h>
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/planner/table_filter.hpp"

#include "iresearch/iceberg/planning/iceberg_multi_file_list.hpp"
#include "iresearch/iceberg/planning/deletes/iceberg_equality_delete_fast_filter.hpp"
#include "iresearch/iceberg/planning/metadata_io/manifest/iceberg_manifest_reader.hpp"

namespace duckdb {

struct IcebergEqualityDeleteReadColumn {
	int32_t field_id;
	idx_t expression_index;
	LogicalType type;
};

struct IcebergEqualityDeleteReadState {
	explicit IcebergEqualityDeleteReadState(std::vector<IcebergEqualityDeleteReadColumn> columns_p)
	    : columns(std::move(columns_p)) {
		irs::containers::ReserveMore(types, columns.size());
		for (idx_t i = 0; i < columns.size(); i++) {
			field_indexes.emplace(columns[i].field_id, i);
			types.push_back(columns[i].type);
		}
	}

	std::vector<IcebergEqualityDeleteReadColumn> columns;
	std::vector<LogicalType> types;
	irs::containers::NodeHashMap<int32_t, idx_t> field_indexes;
	std::unique_ptr<Expression> expression;
	std::shared_ptr<const IcebergEqualityDeleteFastFilter> fast_filter;
};

struct IcebergMultiFileReaderGlobalState : public MultiFileReaderGlobalState {
public:
	explicit IcebergMultiFileReaderGlobalState(const MultiFileList &file_list_p);
	~IcebergMultiFileReaderGlobalState() override;

	void CacheEqualityDeleteReadState(idx_t file_list_idx, std::unique_ptr<IcebergEqualityDeleteReadState> read_state) {
		absl::MutexLock guard(equality_delete_read_state_lock);
		auto &cached_state = equality_delete_read_states[file_list_idx];
		if (cached_state) {
			throw InternalException("Equality-delete state was initialized twice for file-list index %llu",
			                        file_list_idx);
		}
		cached_state = std::move(read_state);
	}

	const IcebergEqualityDeleteReadState &GetEqualityDeleteReadState(idx_t file_list_idx) const {
		absl::MutexLock guard(equality_delete_read_state_lock);
		auto entry = equality_delete_read_states.find(file_list_idx);
		if (entry == equality_delete_read_states.end()) {
			throw InternalException("Equality-delete state was not initialized for file-list index %llu",
			                        file_list_idx);
		}
		return *entry->second;
	}

	IcebergEqualityDeleteFastFilter::BuildResult
	GetOrCreateEqualityDeleteFastFilter(const std::vector<std::reference_wrapper<const IcebergEqualityDeleteFile>> &delete_files,
	                                    const IcebergEqualityDeleteReadState &read_state,
	                                    const std::set<int32_t> &local_field_ids, ClientContext &context,
	                                    Allocator &allocator);

private:
	mutable absl::Mutex equality_delete_read_state_lock;
	//! The values are heap allocated so references remain stable while other files are initialized in parallel.
	irs::containers::NodeHashMap<idx_t, std::unique_ptr<IcebergEqualityDeleteReadState>> equality_delete_read_states;
	IcebergEqualityDeleteFastFilterCache equality_delete_fast_filter_cache;
};

struct IcebergMultiFileReader : public MultiFileReader {
public:
	static constexpr column_t COLUMN_IDENTIFIER_LAST_SEQUENCE_NUMBER = UINT64_C(10000000000000000000);

public:
	IcebergMultiFileReader(std::shared_ptr<TableFunctionInfo> function_info);

public:
	static std::unique_ptr<MultiFileReader> CreateInstance(const BoundTableFunction &table);
	static OpenFileInfo FileInfo(const std::string &path, const std::string &format, int64_t size, std::optional<int64_t> first_row_id,
	                             std::optional<int64_t> sequence_number);
	static std::vector<PartitionStatistics> IcebergGetPartitionStats(ClientContext &context, GetPartitionStatsInput &input);

public:
	std::shared_ptr<MultiFileList> CreateFileList(ClientContext &context, const std::vector<std::string> &paths,
	                                         const FileGlobInput &glob_input) override;
	bool Bind(MultiFileOptions &options, MultiFileList &files, std::vector<LogicalType> &return_types,
	          std::vector<Identifier> &names, MultiFileReaderBindData &bind_data) override;
	void BindOptions(MultiFileOptions &options, MultiFileList &files, std::vector<LogicalType> &return_types,
	                 std::vector<Identifier> &names, MultiFileReaderBindData &bind_data) override;
	std::unique_ptr<MultiFileReaderGlobalState>
	InitializeGlobalState(ClientContext &context, const MultiFileOptions &file_options,
	                      const MultiFileReaderBindData &bind_data, const MultiFileList &file_list,
	                      const std::vector<MultiFileColumnDefinition> &global_columns,
	                      const std::vector<ColumnIndex> &global_column_ids) override;
	ReaderInitializeType InitializeReader(MultiFileReaderData &reader_data, const MultiFileBindData &bind_data,
	                                      const std::vector<MultiFileColumnDefinition> &global_columns,
	                                      const std::vector<ColumnIndex> &global_column_ids,
	                                      optional_ptr<TableFilterSet> table_filters, ClientContext &context,
	                                      MultiFileGlobalState &gstate) override;
	void FinalizeBind(MultiFileReaderData &reader_data, const MultiFileOptions &file_options,
	                  const MultiFileReaderBindData &options, const std::vector<MultiFileColumnDefinition> &global_columns,
	                  const std::vector<ColumnIndex> &global_column_ids, ClientContext &context,
	                  optional_ptr<MultiFileReaderGlobalState> global_state) override;
	void FinalizeChunk(ClientContext &context, const MultiFileBindData &bind_data, BaseFileReader &reader,
	                   const MultiFileReaderData &reader_data, DataChunk &input_chunk, DataChunk &output_chunk,
	                   ExpressionExecutor &executor, optional_ptr<MultiFileReaderGlobalState> global_state) override;
	bool ParseOption(const Identifier &key, const Value &val, MultiFileOptions &options,
	                 ClientContext &context) override;

	MultiFileReaderVirtualColumnBinding
	GetVirtualColumnExpression(ClientContext &context, MultiFileReaderData &reader_data,
	                           const std::vector<MultiFileColumnDefinition> &local_columns, const idx_t column_id,
	                           const LogicalType &type, MultiFileLocalIndex local_idx) override;

protected:
	ReaderInitializeType InitializeTaskReader(MultiFileReaderData &reader_data, const MultiFileBindData &bind_data,
	                                          const std::vector<MultiFileColumnDefinition> &global_columns,
	                                          const std::vector<ColumnIndex> &global_column_ids,
	                                          optional_ptr<TableFilterSet> table_filters, ClientContext &context,
	                                          MultiFileGlobalState &gstate, const IcebergTableMetadataSchemas &schemas,
	                                          const std::vector<IcebergFieldMapping> &mappings,
	                                          IcebergDeletePlan delete_plan,
	                                          const irs::containers::NodeHashMap<int32_t, Value> &partition_constants);

private:
	static std::unique_ptr<Expression>
	CreateEqualityDeleteExpression(const std::vector<std::reference_wrapper<const IcebergEqualityDeleteFile>> &delete_files,
	                               const std::vector<MultiFileColumnDefinition> &local_columns,
	                               const IcebergEqualityDeleteReadState &read_state,
	                               const std::vector<bool> &accelerated_files);
	static std::vector<IcebergEqualityDeleteReadColumn>
	AddEqualityDeleteColumns(const IcebergTableMetadataSchemas &schemas,
	                         const std::vector<std::reference_wrapper<const IcebergEqualityDeleteFile>> &delete_files,
	                         std::vector<MultiFileColumnDefinition> &scan_columns, std::vector<ColumnIndex> &scan_column_ids,
	                         MultiFileReaderData &reader_data, ClientContext &context);
	static IcebergEqualityDeleteReadColumn
	AddEqualityDeleteColumn(const IcebergTableMetadataSchemas &schemas, int32_t field_id,
	                        std::vector<MultiFileColumnDefinition> &scan_columns, std::vector<ColumnIndex> &scan_column_ids,
	                        MultiFileReaderData &reader_data, ClientContext &context);
	static void ApplyPartitionConstants(const irs::containers::NodeHashMap<int32_t, Value> &constants,
	                                    MultiFileReaderData &reader_data,
	                                    const std::vector<MultiFileColumnDefinition> &global_columns,
	                                    const std::vector<ColumnIndex> &global_column_ids);

public:
	std::shared_ptr<TableFunctionInfo> function_info;

private:
	std::unique_ptr<MultiFileColumnDefinition> row_id_column;
	std::unique_ptr<MultiFileColumnDefinition> last_updated_sequence_number_column;
};

} // namespace duckdb
