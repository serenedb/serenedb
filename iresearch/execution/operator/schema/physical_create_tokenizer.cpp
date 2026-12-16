#include "iresearch/execution/operator/schema/physical_create_tokenizer.hpp"

#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

SourceResultType PhysicalCreateTokenizer::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                          OperatorSourceInput &input) const {
	auto &catalog = Catalog::GetCatalog(context.client, info->GetQualifiedName().Catalog());
	Catalog::NoticeSkippedCreate(context.client, *info, catalog.CreateTokenizer(context.client, *info),
	                             info->GetQualifiedName().Name());
	return SourceResultType::FINISHED;
}

} // namespace duckdb
