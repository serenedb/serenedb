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

#include "iresearch/common/column_data_collection_render_interface.hpp"

#include "iresearch/common/types/column/column_data_collection.hpp"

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
