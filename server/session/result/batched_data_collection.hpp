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

#include <map>

#include "iresearch/utils/memory/tracked.hpp"
#include "server/execution/collection/column_data_collection.hpp"

namespace duckdb {

class BufferManager;

using batch_map_t =
  std::map<idx_t, std::unique_ptr<ColumnDataCollection>, std::less<>,
           irs::TrackedAllocator<
             std::pair<const idx_t, std::unique_ptr<ColumnDataCollection>>>>;
using batch_iterator_t = batch_map_t::iterator;

struct BatchedChunkIteratorRange {
  batch_iterator_t begin;
  batch_iterator_t end;
};

struct BatchedChunkScanState {
  BatchedChunkIteratorRange range;
  ColumnDataScanState scan_state;
};

//!  A BatchedDataCollection holds a number of data entries that are partitioned
//!  by batch index
//! Scans over a BatchedDataCollection are ordered by batch index
class BatchedDataCollection {
 public:
  explicit BatchedDataCollection(
    std::vector<LogicalType> types_p,
    optional_ptr<BufferManager> buffer_manager_p = nullptr)
    : types(std::move(types_p)), buffer_manager(buffer_manager_p) {}

  //! Appends a datachunk with the given batch index to the batched collection
  void Append(DataChunk& input, idx_t batch_index);

  //! Merge the other batched chunk collection into this batched collection
  void Merge(BatchedDataCollection& other);

  // Initialize a scan over a range of batches of the batched chunk collection
  void InitializeScan(BatchedChunkScanState& state,
                      const BatchedChunkIteratorRange& range);

  //! Initialize a scan over the batched chunk collection
  void InitializeScan(BatchedChunkScanState& state);

  //! Scan a chunk from the batched chunk collection, in-order of batch index
  void Scan(BatchedChunkScanState& state, DataChunk& output);

  //! Fetch a column data collection from the batched data collection - this
  //! consumes all of the data stored within
  std::unique_ptr<ColumnDataCollection> FetchCollection();

  //! Inspect how many tuples this batched data collection contains
  idx_t Count() const;

  //! Create an iterator range from the provided indices
  BatchedChunkIteratorRange BatchRange(idx_t begin = 0,
                                       idx_t end = DConstants::INVALID_INDEX);

 private:
  std::unique_ptr<ColumnDataCollection> CreateCollection() const;

  struct CachedCollection {
    idx_t batch_index = DConstants::INVALID_INDEX;
    ColumnDataCollection* collection = nullptr;
    ColumnDataAppendState append_state;
  };

  std::vector<LogicalType> types;
  optional_ptr<BufferManager> buffer_manager;
  //! The data of the batched chunk collection - a set of batch_index ->
  //! ColumnDataCollection pointers
  batch_map_t data;
  //! The last batch collection that was inserted into
  CachedCollection last_collection;
};

}  // namespace duckdb
