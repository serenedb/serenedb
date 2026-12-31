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

#pragma once

#include "server/execution/collection/tuple_data_collection.hpp"

namespace duckdb {

class TupleDataChunkIterator {
 public:
  //! Creates a TupleDataChunkIterator that iterates over all DataChunks in the
  //! TupleDataCollection
  TupleDataChunkIterator(TupleDataCollection& collection,
                         TupleDataPinProperties properties, bool init_heap);
  //! Creates a TupleDataChunkIterator that iterates over the specified
  //! DataChunk range in the TupleDataCollection
  TupleDataChunkIterator(TupleDataCollection& collection,
                         TupleDataPinProperties properties,
                         idx_t chunk_idx_from, idx_t chunk_idx_to,
                         bool init_heap);

 public:
  //! Whether the iterator is done
  bool Done() const;
  //! Fetches the next STANDARD_VECTOR_SIZE row locations (and heap
  //! locations/sizes if init_heap is true)
  bool Next();
  //! Resets the scan indices to the start
  void Reset();
  //! Get the count of the current "DataChunk"
  idx_t GetCurrentChunkCount() const;
  idx_t GetCurrentChunkIndex() const;
  //! Get the Chunk state of the scan state of this iterator
  TupleDataChunkState& GetChunkState() { return state.chunk_state; }
  //! Get the array holding the row locations
  data_ptr_t* GetRowLocations();
  //! Fill the array with the row locations of all chunks that are left, and
  //! return their number
  idx_t CollectRowLocations(data_ptr_t locations[]);

 private:
  //! Initializes the row locations (and heap locations/sizes if init_heap is
  //! true) at the current scan indices
  void InitializeCurrentChunk();

 private:
  //! The collection being iterated over
  TupleDataCollection& collection;
  //! Whether or not to fetch the heap locations/sizes while iterating
  bool init_heap;

  //! Start indices
  idx_t start_segment_idx;
  idx_t start_chunk_idx;
  //! End indices
  idx_t end_segment_idx;
  idx_t end_chunk_idx;

  //! Current scan state and scan indices
  TupleDataScanState state;
  idx_t current_segment_idx;
  idx_t current_chunk_idx;
};

}  // namespace duckdb
