#include "server/execution/command/execute_job.hpp"

#include "server/catalog/catalog.hpp"

namespace duckdb {

SourceResultType PhysicalExecuteJob::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                     OperatorSourceInput &input) const {
	job.ParentCatalog().ExecuteJob(context.client, job);
	return SourceResultType::FINISHED;
}

} // namespace duckdb
