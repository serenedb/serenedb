#pragma once

#include "iresearch/function/copy_function.hpp"
#include "iresearch/common/file_system.hpp"

#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"
#include "iresearch/iceberg/core/metadata/schema/iceberg_table_schema.hpp"

namespace duckdb {

struct CopyIcebergBindData : public FunctionData {
public:
	CopyIcebergBindData(const CopyInfo &info, std::vector<std::string> &&names, std::vector<LogicalType> &&types,
	                    ClientContext &context);
	CopyIcebergBindData(const std::vector<std::string> &names, const std::vector<LogicalType> &types, const std::string &file_path,
	                    std::unique_ptr<IcebergTableMetadata> table_metadata, std::unique_ptr<IcebergTableSchema> table_schema);

public:
	std::unique_ptr<FunctionData> Copy() const;
	bool Equals(const FunctionData &other) const;

public:
	std::vector<std::string> names;
	std::vector<LogicalType> types;
	std::string file_path;

	// Metadata and schema created during binding
	std::unique_ptr<IcebergTableMetadata> table_metadata;
	std::shared_ptr<IcebergTableSchema> table_schema;
};

struct IcebergCopyFunction {
	static CopyFunction Create();
};

} // namespace duckdb
