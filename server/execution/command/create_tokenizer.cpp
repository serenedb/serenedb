#include "server/execution/command/create_tokenizer.hpp"

#include "server/catalog/catalog.hpp"

namespace duckdb {

SourceResultType PhysicalCreateTokenizer::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                          OperatorSourceInput &input) const {
	auto &catalog = Catalog::GetCatalog(context.client, info->GetQualifiedName().Catalog());
	catalog.CreateTokenizer(context.client, *info);
	return SourceResultType::FINISHED;
}

} // namespace duckdb
