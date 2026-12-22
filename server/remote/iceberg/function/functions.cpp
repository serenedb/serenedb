#include "server/remote/iceberg/function/functions.hpp"

#include "server/execution/expression/executor.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/cast/default.hpp"
#include "server/parser/expression/function.hpp"

class BuiltinFunctions;

namespace duckdb {
std::vector<TableFunctionSet> IcebergFunctions::GetTableFunctions(BuiltinFunctions &loader) {
	std::vector<TableFunctionSet> functions;

	functions.push_back(GetIcebergSnapshotsFunction());
	functions.push_back(GetIcebergScanFunction(loader));
	functions.push_back(GetIcebergScanPlanFunction());
	functions.push_back(GetIcebergScanTasksFunction());
	functions.push_back(GetIcebergMetadataFunction());
	functions.push_back(GetIcebergColumnStatsFunction());
	functions.push_back(GetIcebergPartitionStatsFunction());
	functions.push_back(GetIcebergTablePropertiesFunctions());
	functions.push_back(SetIcebergTablePropertiesFunctions());
	functions.push_back(RemoveIcebergTablePropertiesFunctions());
	functions.push_back(GetIcebergSchemaPropertiesFunctions());
	functions.push_back(SetIcebergSchemaPropertiesFunctions());
	functions.push_back(RemoveIcebergSchemaPropertiesFunctions());
	functions.push_back(GetIcebergToDuckLakeFunction());
	functions.push_back(GetIcebergLoadTableResponseFunction());
	functions.push_back(GetIcebergRewriteDataFilesFunction());
	functions.push_back(GetIcebergRollbackToSnapshotFunction());
	functions.push_back(GetIcebergViewMetadataFunction());

	return functions;
}

std::vector<ScalarFunctionSet> IcebergFunctions::GetScalarFunctions() {
	std::vector<ScalarFunctionSet> functions;

	functions.push_back(GetIcebergBucketFunction());
	functions.push_back(GetIcebergTruncateFunction());

	return functions;
}

} // namespace duckdb
