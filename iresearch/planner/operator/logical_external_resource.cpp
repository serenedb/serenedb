#include "iresearch/planner/operator/logical_external_resource.hpp"

namespace duckdb {

LogicalExternalResource::LogicalExternalResource(BoundExternalResource data_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_EXTERNAL_RESOURCE), data(std::move(data_p)) {
}

idx_t LogicalExternalResource::EstimateCardinality(ClientContext &context) {
	return 1;
}

void LogicalExternalResource::ResolveTypes() {
	if (data.operation == ExternalResourceOperation::SHOW) {
		// SHOW is handled as a table-function scan, not this operator.
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("LogicalExternalResource does not handle SHOW"));
	}
	types = {LogicalType::BOOLEAN};
}

} // namespace duckdb
