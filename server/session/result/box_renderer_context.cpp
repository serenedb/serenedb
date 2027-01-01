////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/session/result/box_renderer_context.hpp"

#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

void BoxRendererContext::CastToVarchar(const Vector& source, Vector& result,
                                       idx_t count) {
  DataChunk source_chunk;
  source_chunk.InitializeEmpty({source.GetType()});
  source_chunk.data[0].Reference(source);
  source_chunk.SetChildCardinality(count);

  DataChunk result_chunk;
  result_chunk.Initialize(GetAllocator(), {LogicalType::VARCHAR});

  CastToVarchar(source_chunk, result_chunk, count);

  VectorOperations::Copy(result_chunk.data[0], result, count, 0, 0);
}

}  // namespace duckdb
