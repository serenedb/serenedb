#include "iresearch/common/box_renderer_context.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"

namespace duckdb {

void BoxRendererContext::CastToVarchar(const Vector &source, Vector &result, idx_t count) {
	DataChunk source_chunk;
	source_chunk.InitializeEmpty({source.GetType()});
	source_chunk.data[0].Reference(source);
	source_chunk.SetChildCardinality(count);

	DataChunk result_chunk;
	result_chunk.Initialize(GetAllocator(), {LogicalType::VARCHAR});

	CastToVarchar(source_chunk, result_chunk, count);

	VectorOperations::Copy(result_chunk.data[0], result, count, 0, 0);
}

} // namespace duckdb
