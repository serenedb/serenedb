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

#include "server/session/result/unit.hpp"

namespace duckdb {

ChunkUnit::ChunkUnit(std::unique_ptr<DataChunk> chunk_p)
  : ResultUnit(chunk_p->size(), chunk_p->GetDataSize()),
    chunk(std::move(chunk_p)) {}

}  // namespace duckdb
