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

#include "server/session/result/column_data_collection_render_interface.hpp"

#include "server/execution/collection/column_data_collection.hpp"

namespace duckdb {

ColumnDataCollectionWrapper::ColumnDataCollectionWrapper(
  const ColumnDataCollection& collection)
  : collection(collection) {}

const std::vector<LogicalType>& ColumnDataCollectionWrapper::Types() const {
  return collection.Types();
}

idx_t ColumnDataCollectionWrapper::Count() const { return collection.Count(); }

idx_t ColumnDataCollectionWrapper::ColumnCount() const {
  return collection.ColumnCount();
}

idx_t ColumnDataCollectionWrapper::ChunkCount() const {
  return collection.ChunkCount();
}

void ColumnDataCollectionWrapper::FetchChunk(idx_t chunk_idx,
                                             DataChunk& result) const {
  collection.FetchChunk(chunk_idx, result);
}

}  // namespace duckdb
