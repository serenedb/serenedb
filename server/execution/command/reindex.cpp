#include "iresearch/execution/operator/helper/physical_reindex.hpp"

#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

SourceResultType PhysicalReindex::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                  OperatorSourceInput &input) const {
	catalog.Reindex(context.client, index);
	return SourceResultType::FINISHED;
}

} // namespace duckdb
