//===----------------------------------------------------------------------===//
//                         DuckDB
//
// iceberg_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/create_copy_function_info.hpp"
#include "iresearch/parser/parsed_data/create_scalar_function_info.hpp"
#include "iresearch/parser/parsed_data/create_table_function_info.hpp"

namespace duckdb {
class BuiltinFunctions;

class IcebergFunctions {
public:
	static std::vector<TableFunctionSet> GetTableFunctions(BuiltinFunctions &loader);
	static std::vector<ScalarFunctionSet> GetScalarFunctions();
	static TableFunctionSet GetIcebergDeletesScanFunction(ClientContext &context);

private:
	static ScalarFunctionSet GetIcebergBucketFunction();
	static ScalarFunctionSet GetIcebergTruncateFunction();

	static TableFunctionSet GetIcebergScanPlanFunction();
	static TableFunctionSet GetIcebergScanTasksFunction();
	static TableFunctionSet GetIcebergSnapshotsFunction();
	static TableFunctionSet GetIcebergScanFunction(BuiltinFunctions &loader);
	static TableFunctionSet GetIcebergMetadataFunction();
	static TableFunctionSet GetIcebergLoadTableResponseFunction();
	static TableFunctionSet GetIcebergViewMetadataFunction();
	static TableFunctionSet GetIcebergColumnStatsFunction();
	static TableFunctionSet GetIcebergPartitionStatsFunction();
	static TableFunctionSet GetIcebergToDuckLakeFunction();
	static TableFunctionSet GetIcebergTablePropertiesFunctions();
	static TableFunctionSet SetIcebergTablePropertiesFunctions();
	static TableFunctionSet RemoveIcebergTablePropertiesFunctions();
	static TableFunctionSet GetIcebergSchemaPropertiesFunctions();
	static TableFunctionSet SetIcebergSchemaPropertiesFunctions();
	static TableFunctionSet RemoveIcebergSchemaPropertiesFunctions();
	static TableFunctionSet GetIcebergRewriteDataFilesFunction();
	static TableFunctionSet GetIcebergRollbackToSnapshotFunction();
};

} // namespace duckdb
