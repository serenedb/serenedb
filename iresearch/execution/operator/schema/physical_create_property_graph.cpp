#include "iresearch/execution/operator/schema/physical_create_property_graph.hpp"

#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

SourceResultType PhysicalCreatePropertyGraph::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                              OperatorSourceInput &input) const {
	auto &catalog = Catalog::GetCatalog(context.client, info->GetQualifiedName().Catalog());
	catalog.CreatePropertyGraph(context.client, *info);
	return SourceResultType::FINISHED;
}

} // namespace duckdb
