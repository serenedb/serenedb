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

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/collection/column_data_collection_segment.hpp"
#include "server/execution/collection/column_data_scan_states.hpp"

namespace duckdb {

struct ColumnDataConsumerScanState {
  ColumnDataAllocator* allocator = nullptr;
  ChunkManagementState current_chunk_state;
  idx_t chunk_index;
};

//! ColumnDataConsumer can scan a ColumnDataCollection, and consume it in the
//! process, i.e., read blocks are deleted
class ColumnDataConsumer {
 public:
  struct ChunkReference {
   public:
    ChunkReference(ColumnDataCollectionSegment* segment_p,
                   uint32_t chunk_index_p)
      : segment(segment_p), chunk_index_in_segment(chunk_index_p) {}
    uint32_t GetMinimumBlockID() const;
    friend bool operator<(const ChunkReference& lhs,
                          const ChunkReference& rhs) {
      // Sort by allocator first
      if (lhs.segment->allocator.get() != rhs.segment->allocator.get()) {
        return lhs.segment->allocator.get() < rhs.segment->allocator.get();
      }
      // Then by minimum block id
      return lhs.GetMinimumBlockID() < rhs.GetMinimumBlockID();
    }

   public:
    ColumnDataCollectionSegment* segment;
    uint32_t chunk_index_in_segment;
  };

 public:
  ColumnDataConsumer(ColumnDataCollection& collection_p,
                     std::vector<column_t> column_ids)
    : collection(collection_p), column_ids(std::move(column_ids)) {}

  idx_t Count() const { return collection.Count(); }

  idx_t ChunkCount() const { return chunk_count; }

 public:
  //! Initialize the scan of the ColumnDataCollection
  void InitializeScan();
  //! Assign a chunk to the scan state
  bool AssignChunk(ColumnDataConsumerScanState& state);
  //! Scan the assigned chunk
  void ScanChunk(ColumnDataConsumerScanState& state, DataChunk& chunk) const;
  //! Indicate that scanning the chunk is done
  void FinishChunk(ColumnDataConsumerScanState& state);

 private:
  void ConsumeChunks(idx_t delete_index_start, idx_t delete_index_end);

 private:
  absl::Mutex lock;
  //! The collection being scanned
  ColumnDataCollection& collection;
  //! The column ids to scan
  std::vector<column_t> column_ids;
  //! The number of chunk references
  idx_t chunk_count;
  //! The chunks (in order) to be scanned
  irs::TrackedVector<ChunkReference> chunk_references;
  //! Current index into "chunks"
  idx_t current_chunk_index;
  //! Chunks currently in progress
  irs::containers::FlatHashSet<idx_t> chunks_in_progress;
  //! The data has been consumed up to this chunk index
  idx_t chunk_delete_index;
};

}  // namespace duckdb
