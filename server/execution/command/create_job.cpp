#include "server/execution/command/create_job.hpp"

#include "server/catalog/catalog.hpp"

namespace duckdb {

SourceResultType PhysicalCreateJob::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                    OperatorSourceInput &input) const {
	auto &catalog = Catalog::GetCatalog(context.client, info->GetQualifiedName().Catalog());
	catalog.CreateJob(context.client, *info);
	return SourceResultType::FINISHED;
}

} // namespace duckdb
