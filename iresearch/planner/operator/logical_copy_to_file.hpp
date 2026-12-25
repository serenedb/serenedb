//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_copy_to_file.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/copy_overwrite_mode.hpp"
#include "iresearch/common/filename_pattern.hpp"
#include "iresearch/common/local_file_system.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/function/copy_function.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/common/enums/preserve_order.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"

namespace duckdb {

class LogicalCopyToFile : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_COPY_TO_FILE;

public:
	LogicalCopyToFile(CopyFunction function, std::unique_ptr<FunctionData> bind_data, std::unique_ptr<CopyInfo> copy_info,
	                  TableIndex table_index)
	    : LogicalOperator(LogicalOperatorType::LOGICAL_COPY_TO_FILE), function(std::move(function)),
	      bind_data(std::move(bind_data)), copy_info(std::move(copy_info)), table_index(table_index) {
	}

public:
	CopyFunction function;
	std::unique_ptr<FunctionData> bind_data;
	std::unique_ptr<CopyInfo> copy_info;
	TableIndex table_index;

	std::string file_path;
	bool use_tmp_file;
	FilenamePattern filename_pattern;
	std::string file_extension;
	CopyOverwriteMode overwrite_mode;
	bool per_thread_output;
	optional_idx batch_size;
	optional_idx batch_size_bytes;
	optional_idx batches_per_file;
	optional_idx file_size_bytes;
	bool rotate;
	CopyFunctionReturnType return_type;

	bool partition_output;
	bool write_partition_columns;
	bool write_empty_file = true;
	bool hive_file_pattern = true;
	PreserveOrderType preserve_order = PreserveOrderType::AUTOMATIC;
	std::vector<idx_t> partition_columns;
	std::vector<BoundOrderByNode> order_columns;
	//! Directory of a partition's files relative to file_path (see PhysicalCopyToFile)
	std::unique_ptr<Expression> partition_path_expression;

	std::vector<Identifier> names;
	std::vector<Identifier> query_names;
	std::vector<LogicalType> expected_types;

public:
	std::vector<ColumnBinding> GetColumnBindings() override;
	idx_t EstimateCardinality(ClientContext &context) override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);
	static std::vector<LogicalType> GetTypesWithoutPartitions(const std::vector<LogicalType> &col_types,
	                                                     const std::vector<idx_t> &part_cols, bool write_part_cols);
	static std::vector<Identifier> GetNamesWithoutPartitions(const std::vector<Identifier> &col_names,
	                                                    const std::vector<column_t> &part_cols, bool write_part_cols);
	std::vector<TableIndex> GetTableIndex() const override;

protected:
	void ResolveTypes() override {
		types = GetCopyFunctionReturnLogicalTypes(return_type);
	}
};
} // namespace duckdb
