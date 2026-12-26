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

#pragma once

#include <absl/synchronization/mutex.h>

#include "iresearch/common/sorting/sort_key.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/row/string_references.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/types/vector_cache.hpp"
#include "iresearch/utils/containers/reserve.hpp"

namespace duckdb {

struct TupleDataChunkPart;

enum class TupleDataPinProperties : uint8_t {
  INVALID,
  //! Keeps all passed blocks pinned while scanning/iterating over the chunks
  //! (for both reading/writing)
  KEEP_EVERYTHING_PINNED,
  //! Unpins blocks after they are done (for both reading/writing)
  UNPIN_AFTER_DONE,
  //! Destroys blocks after they are done (for reading only)
  DESTROY_AFTER_DONE,
  //! Assumes all blocks are already pinned (for reading only)
  ALREADY_PINNED,
};

//! Instead of an unordered_map from uint32 -> BufferHandle, we have a vector.
//! The lookup speed is OK since these maps should be very small.
//! The benefit of this is that we aren't doing any other heap allocations than
//! the one vector. For unordered_map, we would get a heap allocation for every
//! inserted entry.
class buffer_handle_map_t {
  using iterator = std::vector<std::pair<uint32_t, BufferHandle>>::iterator;

 public:
  buffer_handle_map_t() {}

 public:
  std::pair<iterator, bool> emplace(const uint32_t& id, BufferHandle&& handle) {
    D_ASSERT(find(id) == end());  // Should have been checked by the caller
    handles.emplace_back(id, std::move(handle));
    return std::make_pair(--end(), true);
  }

  iterator erase(const iterator& it) { return handles.erase(it); }

  iterator find(const uint32_t& id) {
    auto it = handles.begin();
    for (; it != handles.end(); it++) {
      if (it->first == id) {
        break;
      }
    }
    return it;
  }

  iterator begin() { return handles.begin(); }

  iterator end() { return handles.end(); }

  bool empty() const { return handles.empty(); }

  void clear() { handles.clear(); }

  void acquire_handles(std::vector<BufferHandle>& pins) {
    irs::containers::ReserveMore(pins, handles.size());
    for (auto& handle : handles) {
      pins.emplace_back(std::move(handle.second));
    }
    handles.clear();
  }

 private:
  std::vector<std::pair<uint32_t, BufferHandle>> handles;
};

struct TupleDataPinState {
  buffer_handle_map_t row_handles;
  buffer_handle_map_t heap_handles;
  TupleDataPinProperties properties = TupleDataPinProperties::INVALID;

  void Reset() {
    row_handles.clear();
    heap_handles.clear();
    properties = TupleDataPinProperties::INVALID;
  }
};

struct CombinedListData {
  CombinedListData() : combined_validity(STANDARD_VECTOR_SIZE) {}
  UnifiedVectorFormat combined_data;
  std::shared_ptr<SelectionData> selection_data;
  list_entry_t combined_list_entries[STANDARD_VECTOR_SIZE];
  ValidityMask combined_validity;
};

struct TupleDataVectorFormat {
  const SelectionVector* original_sel;
  SelectionVector original_owned_sel;

  UnifiedVectorFormat unified;
  std::vector<TupleDataVectorFormat> children;
  std::unique_ptr<CombinedListData> combined_list_data;

  // Optional: only used for ArrayVector to fake being a list vector
  std::unique_ptr<list_entry_t[]> array_list_entries;
};

struct TupleDataChunkState {
  std::vector<TupleDataVectorFormat> vector_data;
  std::vector<column_t> column_ids;

  Vector row_locations = Vector(LogicalType::POINTER);
  Vector heap_locations = Vector(LogicalType::POINTER);
  Vector heap_sizes = Vector(LogicalType::UBIGINT);

  optional_ptr<absl::Mutex> chunk_lock;

  optional_ptr<StringReferences> string_references;
  bool refers_to_strings = false;

  SelectionVector utility = SelectionVector(STANDARD_VECTOR_SIZE);

  std::vector<std::unique_ptr<Vector>> cached_cast_vectors;
  std::vector<std::unique_ptr<VectorCache>> cached_cast_vector_cache;

  std::vector<std::reference_wrapper<TupleDataChunkPart>> chunk_parts;

  void ResetForScan() {
    column_ids.clear();
    chunk_lock = nullptr;
    cached_cast_vectors.clear();
    cached_cast_vector_cache.clear();
    chunk_parts.clear();
  }
};

struct SortKeyPayloadState {
  TupleDataChunkState& sort_key_chunk_state;
  SortKeyType sort_key_type;
};

struct TupleDataCursorSpace {
  void Assign(const data_ptr_t begin, const idx_t size) {
    next = begin;
    limit = begin + size;
    committed_end = begin;
  }
  data_ptr_t Take(const idx_t size) {
    D_ASSERT(next + size <= limit);
    const auto result = next;
    next += size;
    return result;
  }
  idx_t Free() const { return idx_t(limit - next); }
  idx_t Uncommitted() const { return idx_t(next - committed_end); }

  data_ptr_t next = nullptr;
  data_ptr_t limit = nullptr;
  data_ptr_t committed_end = nullptr;
};

struct TupleDataCursor {
  bool Fits(const idx_t heap_size) const {
    return rows.next != rows.limit && heap_size <= heap.Free();
  }
  idx_t UncommittedBytes() const {
    return rows.Uncommitted() + heap.Uncommitted();
  }

  TupleDataCursorSpace rows;
  TupleDataCursorSpace heap;
};

struct TupleDataAppendState {
  TupleDataPinState pin_state;
  TupleDataChunkState chunk_state;
  TupleDataCursor cursor;
};

struct TupleDataScanState {
  TupleDataPinState pin_state;
  TupleDataChunkState chunk_state;
  idx_t segment_index = DConstants::INVALID_INDEX;
  idx_t chunk_index = DConstants::INVALID_INDEX;

  void Reset() {
    pin_state.Reset();
    chunk_state.ResetForScan();
    segment_index = DConstants::INVALID_INDEX;
    chunk_index = DConstants::INVALID_INDEX;
  }
};

struct TupleDataParallelScanState {
  TupleDataScanState scan_state;
  absl::Mutex lock;
};

using TupleDataLocalScanState = TupleDataScanState;

}  // namespace duckdb
