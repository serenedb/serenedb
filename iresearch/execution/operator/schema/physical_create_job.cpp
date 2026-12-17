#include "iresearch/execution/operator/schema/physical_create_job.hpp"

#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

SourceResultType PhysicalCreateJob::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                    OperatorSourceInput &input) const {
	auto &catalog = Catalog::GetCatalog(context.client, info->GetQualifiedName().Catalog());
	Catalog::NoticeSkippedCreate(context.client, *info, catalog.CreateJob(context.client, *info),
	                             info->GetQualifiedName().Name());
	return SourceResultType::FINISHED;
}

} // namespace duckdb
