#include "server/execution/command/create_tablespace.hpp"

#include "server/catalog/catalog.hpp"

namespace duckdb {

SourceResultType PhysicalCreateTablespace::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                           OperatorSourceInput &input) const {
	auto &catalog = Catalog::GetSystemCatalog(context.client);
	catalog.CreateTablespace(catalog.GetCatalogTransaction(context.client), *info);
	return SourceResultType::FINISHED;
}

} // namespace duckdb
