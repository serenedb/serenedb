#include "iresearch/execution/operator/schema/physical_create_view.hpp"
#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
SourceResultType PhysicalCreateView::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                     OperatorSourceInput &input) const {
	auto &catalog = Catalog::GetCatalog(context.client, info->GetQualifiedName().Catalog());
	Catalog::NoticeSkippedCreate(context.client, *info, catalog.CreateView(context.client, *info),
	                             info->GetViewName());

	return SourceResultType::FINISHED;
}

} // namespace duckdb
