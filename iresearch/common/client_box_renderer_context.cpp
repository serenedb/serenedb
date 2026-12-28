////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/box_renderer_context.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {

ClientBoxRendererContext::ClientBoxRendererContext(ClientContext& context)
  : context(context) {}

bool ClientBoxRendererContext::IsInterrupted() const {
  return context.IsInterrupted();
}

void ClientBoxRendererContext::CastToVarchar(DataChunk& source,
                                             DataChunk& result, idx_t count) {
  for (idx_t c = 0; c < source.ColumnCount(); c++) {
    VectorOperations::TryCast(context, source.data[c], result.data[c], count,
                              nullptr, false);
  }
}

Allocator& ClientBoxRendererContext::GetAllocator() {
  return Allocator::Get(context);
}

}  // namespace duckdb
