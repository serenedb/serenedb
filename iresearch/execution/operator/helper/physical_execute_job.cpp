#include "iresearch/execution/operator/helper/physical_execute_job.hpp"

#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

SourceResultType PhysicalExecuteJob::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                     OperatorSourceInput &input) const {
	job.ParentCatalog().ExecuteJob(context.client, job);
	return SourceResultType::FINISHED;
}

} // namespace duckdb
