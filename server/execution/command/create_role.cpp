#include "server/execution/command/create_role.hpp"

#include "server/catalog/catalog.hpp"

namespace duckdb {

SourceResultType PhysicalCreateRole::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                     OperatorSourceInput &input) const {
	auto &catalog = Catalog::GetSystemCatalog(context.client);
	catalog.CreateRole(catalog.GetCatalogTransaction(context.client), *info);
	return SourceResultType::FINISHED;
}

} // namespace duckdb
