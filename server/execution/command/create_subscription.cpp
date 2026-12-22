#include "server/execution/command/create_subscription.hpp"

#include "server/catalog/catalog.hpp"

namespace duckdb {

SourceResultType PhysicalCreateSubscription::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                             OperatorSourceInput &input) const {
	auto &catalog = Catalog::GetCatalog(context.client, info->GetQualifiedName().Catalog());
	catalog.CreateSubscription(catalog.GetCatalogTransaction(context.client), *info);
	return SourceResultType::FINISHED;
}

} // namespace duckdb
