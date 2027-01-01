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

#include <absl/synchronization/mutex.h>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/data_chunk.hpp"

namespace duckdb {

enum class ColumnDataAllocatorType : uint8_t {
  //! Use a buffer manager to allocate large chunks of memory that vectors then
  //! use
  BUFFER_MANAGER_ALLOCATOR,
  //! Use an in-memory allocator, allocating data for every chunk
  //! This causes the column data collection to allocate blocks that are not
  //! tied to a buffer manager
  IN_MEMORY_ALLOCATOR,
  //! Use a buffer manager to allocate vectors, but use a StringHeap for strings
  HYBRID,
};

enum class ColumnDataScanProperties : uint8_t {
  INVALID,
  //! Allow zero copy scans - this introduces a dependency on the resulting
  //! vector on the scan state of the column data collection, which means
  //! vectors might not be valid anymore after the next chunk is scanned.
  ALLOW_ZERO_COPY,
  //! Disallow zero-copy scans, always copying data into the target vector
  //! As a result, data scanned will be valid even after the column data
  //! collection is destroyed
  DISALLOW_ZERO_COPY,
};

struct ChunkManagementState {
  irs::TrackedFlatHashMap<idx_t, BufferHandle> handles;
  ColumnDataScanProperties properties = ColumnDataScanProperties::INVALID;
  irs::TrackedVector<uint32_t> needed;
};

struct ColumnDataAppendState {
  ChunkManagementState current_chunk_state;
  std::vector<UnifiedVectorFormat> vector_data;
};

struct ColumnDataScanState {
  ChunkManagementState current_chunk_state;
  idx_t segment_index;
  idx_t chunk_index;
  idx_t current_row_index;
  idx_t next_row_index;
  ColumnDataScanProperties properties;
  std::vector<column_t> column_ids;

  bool Contains(idx_t row_idx) const {
    return current_row_index <= row_idx && row_idx < next_row_index;
  }
};

struct ColumnDataParallelScanState {
  ColumnDataScanState scan_state;
  absl::Mutex lock;
};

struct ColumnDataLocalScanState {
  ChunkManagementState current_chunk_state;
  idx_t current_segment_index = DConstants::INVALID_INDEX;
  idx_t current_row_index;
};

class ColumnDataRow {
 public:
  ColumnDataRow(DataChunk& chunk_p, idx_t row_index, idx_t base_index)
    : chunk(chunk_p), row_index(row_index), base_index(base_index) {}

  DataChunk& chunk;
  idx_t row_index;
  idx_t base_index;

 public:
  Value GetValue(idx_t column_index) const;
};

}  // namespace duckdb
