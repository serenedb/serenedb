#include "iresearch/execution/operator/schema/physical_create_sequence.hpp"
#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
SourceResultType PhysicalCreateSequence::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                         OperatorSourceInput &input) const {
	auto &catalog = Catalog::GetCatalog(context.client, info->GetQualifiedName().Catalog());
	Catalog::NoticeSkippedCreate(context.client, *info, catalog.CreateSequence(context.client, *info),
	                             info->GetQualifiedName().Name());

	return SourceResultType::FINISHED;
}

} // namespace duckdb
