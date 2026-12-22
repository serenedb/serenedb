#include "iresearch/execution/operator/schema/physical_create_foreign_server.hpp"

#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

SourceResultType PhysicalCreateForeignServer::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                              OperatorSourceInput &input) const {
	auto &catalog = Catalog::GetCatalog(context.client, info->GetQualifiedName().Catalog());
	Catalog::NoticeSkippedCreate(context.client, *info,
	                             catalog.CreateForeignServer(catalog.GetCatalogTransaction(context.client), *info),
	                             info->GetQualifiedName().Name());
	return SourceResultType::FINISHED;
}

} // namespace duckdb
