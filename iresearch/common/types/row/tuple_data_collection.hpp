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

#include "iresearch/common/query_context.hpp"
#include "iresearch/common/types/row/tuple_data_layout.hpp"
#include "iresearch/common/types/row/tuple_data_segment.hpp"
#include "iresearch/common/types/row/tuple_data_states.hpp"

namespace duckdb {

class TaskScheduler;

class TupleDataAllocator;
struct TupleDataScatterFunction;
struct TupleDataGatherFunction;
struct RowOperationsState;

typedef void (*tuple_data_scatter_function_t)(
  const Vector& source, const TupleDataVectorFormat& source_format,
  const SelectionVector& append_sel, const idx_t append_count,
  const TupleDataLayout& layout, Vector& row_locations, Vector& heap_locations,
  const idx_t col_idx, const UnifiedVectorFormat& list_format,
  const std::vector<TupleDataScatterFunction>& child_functions);

struct TupleDataScatterFunction {
  tuple_data_scatter_function_t function;
  std::vector<TupleDataScatterFunction> child_functions;
};

typedef void (*tuple_data_gather_function_t)(
  const TupleDataLayout& layout, Vector& row_locations, const idx_t col_idx,
  const SelectionVector& scan_sel, const idx_t scan_count, Vector& target,
  const SelectionVector& target_sel, optional_ptr<Vector> list_vector,
  const std::vector<TupleDataGatherFunction>& child_functions);

struct TupleDataGatherFunction {
 public:
  explicit TupleDataGatherFunction(tuple_data_gather_function_t function);
  TupleDataGatherFunction(tuple_data_gather_function_t function,
                          std::vector<TupleDataGatherFunction> child_functions);

  void Gather(const TupleDataLayout& layout, Vector& row_locations,
              const idx_t col_idx, const SelectionVector& scan_sel,
              const idx_t scan_count, Vector& target,
              const SelectionVector& target_sel,
              optional_ptr<Vector> list_vector) const;

 private:
  tuple_data_gather_function_t function;
  std::vector<TupleDataGatherFunction> child_functions;
};

//! TupleDataCollection represents a set of buffer-managed data stored in row
//! format
//! FIXME: rename to RowDataCollection after we phase it out
class TupleDataCollection {
  friend class TupleDataChunkIterator;
  friend class PartitionedTupleData;

 public:
  //! Constructs a TupleDataCollection with the specified layout
  TupleDataCollection(BufferManager& buffer_manager,
                      std::shared_ptr<TupleDataLayout> layout_ptr,
                      MemoryTag tag,
                      std::shared_ptr<ArenaAllocator> stl_allocator = nullptr,
                      QueryContext context = QueryContext());
  TupleDataCollection(ClientContext& context,
                      std::shared_ptr<TupleDataLayout> layout_ptr,
                      MemoryTag tag,
                      std::shared_ptr<ArenaAllocator> stl_allocator = nullptr);

  ~TupleDataCollection();

  //! Create a TupleDataCollection with the same layout
  std::unique_ptr<TupleDataCollection> CreateUnique() const;

 public:
  //! Get the layout (shared pointer) of the rows
  std::shared_ptr<TupleDataLayout> GetLayoutPtr() const;
  //! The layout of the stored rows
  const TupleDataLayout& GetLayout() const;
  //! How many tuples fit per block
  idx_t TuplesPerBlock() const;
  //! The number of rows stored in the tuple data collection
  const idx_t& Count() const;
  //! The number of chunks stored in the tuple data collection
  idx_t ChunkCount() const;
  //! The size (in bytes) of the blocks held by this tuple data collection
  idx_t SizeInBytes() const;
  //! Bytes of the blocks of every allocator the segments use, including unused
  //! capacity
  idx_t GetBlockAllocationSize() const;
  //! Unpins all held pins
  void Unpin();
  //! Sets the partition index of this tuple data collection
  void SetPartitionIndex(idx_t index);
  //! Get chunk ranges that belong to a specific partition index
  std::vector<std::pair<idx_t, idx_t>> GetChunkRangesForPartition(
    idx_t partition_idx) const;
  //! Gets the pointers to the start of every block
  std::vector<data_ptr_t> GetRowBlockPointers();
  //! Destroy the blocks corresponding to the chunk indices
  void DestroyChunks(idx_t chunk_idx_begin, idx_t chunk_idx_end);
  void RemoveFirstChunks(idx_t chunk_count);

  //! Gets the scatter function for the given type
  static TupleDataScatterFunction GetScatterFunction(
    const LogicalType& type, bool within_collection = false);
  //! Gets the gather function for the given type
  static TupleDataGatherFunction GetGatherFunction(const LogicalType& type);

  //! Gets the scatter function for the given sort key type
  static TupleDataScatterFunction GetSortKeyScatterFunction(
    const LogicalType& type, SortKeyType sort_key_type);
  //! Gets the gather function for the given sort key type
  static TupleDataGatherFunction GetSortKeyGatherFunction(
    const LogicalType& type, SortKeyType sort_key_type);

  //! Initializes an Append state - useful for optimizing many appends made to
  //! the same tuple data collection
  void InitializeAppend(TupleDataAppendState& append_state,
                        TupleDataPinProperties properties =
                          TupleDataPinProperties::UNPIN_AFTER_DONE);
  //! Initializes an Append state - useful for optimizing many appends made to
  //! the same tuple data collection
  void InitializeAppend(TupleDataAppendState& append_state,
                        std::vector<column_t> column_ids,
                        TupleDataPinProperties properties =
                          TupleDataPinProperties::UNPIN_AFTER_DONE);
  //! Initializes the Pin state of an Append state
  //! - Useful for optimizing many appends made to the same tuple data
  //! collection
  void InitializeAppend(
    TupleDataPinState& pin_state,
    TupleDataPinProperties = TupleDataPinProperties::UNPIN_AFTER_DONE);
  //! Initializes the Chunk state of an Append state
  //! - Useful for optimizing many appends made to the same tuple data
  //! collection
  void InitializeChunkState(TupleDataChunkState& chunk_state,
                            std::vector<column_t> column_ids = {});
  //! Initializes the Chunk state of an Append state
  //! - Useful for optimizing many appends made to the same tuple data
  //! collection
  static void InitializeChunkState(TupleDataChunkState& chunk_state,
                                   const std::vector<LogicalType>& types,
                                   std::vector<column_t> column_ids = {});
  //! Append a DataChunk to this TupleDataCollection using the specified Append
  //! state
  void Append(TupleDataAppendState& append_state, DataChunk& new_chunk,
              const SelectionVector& append_sel =
                *FlatVector::IncrementalSelectionVector(),
              const idx_t append_count = DConstants::INVALID_INDEX);
  //! - ToUnifiedFormat has already been called
  void AppendUnified(TupleDataAppendState& append_state, DataChunk& new_chunk,
                     const SelectionVector& append_sel =
                       *FlatVector::IncrementalSelectionVector(),
                     const idx_t append_count = DConstants::INVALID_INDEX);

  //! Creates a UnifiedVectorFormat in the given Chunk state for the given
  //! DataChunk
  static void ToUnifiedFormat(TupleDataChunkState& chunk_state,
                              DataChunk& new_chunk);
  //! Resets the cached cache vectors (used for ARRAY/LIST casts)
  static void ResetCachedCastVectors(TupleDataChunkState& chunk_state,
                                     const std::vector<column_t>& column_ids);
  //! Computes heap sizes for the columns selected in chunk_state
  static void ComputeHeapSizes(TupleDataChunkState& chunk_state,
                               const DataChunk& new_chunk,
                               const SelectionVector& append_sel,
                               const idx_t append_count);
  //! Computes the heap sizes for a SortKey layout
  static void SortKeyComputeHeapSizes(TupleDataChunkState& chunk_state,
                                      const DataChunk& new_chunk,
                                      const SelectionVector& append_sel,
                                      const idx_t append_count,
                                      const SortKeyType sort_key_type);
  static idx_t TotalHeapSize(const TupleDataLayout& layout,
                             const idx_t heap_sizes[], idx_t count);

  void TakeRows(TupleDataAppendState& append_state, idx_t count);
  void CommitCursor(TupleDataCursor& cursor);
  void AdvanceCursor(TupleDataPinState& pin_state, TupleDataCursor& cursor,
                     idx_t heap_size);
  void ReleasePreviousBlocks(TupleDataPinState& pin_state);
  void FinishAppend(TupleDataPinState& pin_state, TupleDataCursor& cursor);
  void FinishAppend(TupleDataAppendState& append_state);

  template<bool HEAP, bool DESTRUCTOR, typename ADVANCE>
  static void TakeContiguousRows(const TupleDataLayout& layout,
                                 TupleDataCursor& cursor, data_ptr_t rows[],
                                 data_ptr_t heaps[], const idx_t heap_sizes[],
                                 const idx_t count, ADVANCE&& advance) {
    const auto row_width = layout.GetRowWidth();
    for (idx_t i = 0; i < count;) {
      if (!cursor.Fits(HEAP ? heap_sizes[i] : 0)) [[unlikely]] {
        advance(HEAP ? heap_sizes[i] : 0);
      }
      auto row = cursor.rows.next;
      auto heap = cursor.heap.next;
      const auto heap_limit = cursor.heap.limit;
      const auto run_end = std::min(count, i + cursor.rows.Free() / row_width);
      for (; i < run_end; i++, row += row_width) {
        if (HEAP) {
          if (heap_sizes[i] > idx_t(heap_limit - heap)) {
            break;
          }
          heaps[i] = heap;
          heap += heap_sizes[i];
        }
        rows[i] = row;
        if (DESTRUCTOR) {
          layout.ClearDestructorStates(row);
        }
      }
      cursor.rows.next = row;
      cursor.heap.next = heap;
    }
  }
  //! Scatters the given DataChunk to the rows in the specified Chunk state
  void Scatter(TupleDataChunkState& chunk_state, const DataChunk& new_chunk,
               const SelectionVector& append_sel,
               const idx_t append_count) const;
  //! Scatters the given Vector to the given column id to the rows in the
  //! specified Chunk state
  void Scatter(TupleDataChunkState& chunk_state, const Vector& source,
               const column_t column_id, const SelectionVector& append_sel,
               const idx_t append_count) const;
  //! Copy rows from input to the built Chunk state
  void CopyRows(TupleDataChunkState& chunk_state, TupleDataChunkState& input,
                const SelectionVector& append_sel,
                const idx_t append_count) const;
  void ComputeStringHeapSizes(TupleDataChunkState& chunk_state,
                              idx_t count) const;
  void CopyRowsAndStrings(TupleDataChunkState& chunk_state,
                          const TupleDataChunkState& input, idx_t count) const;
  //! Finds the heap pointers of the rows in the given Chunk state
  void FindHeapPointers(TupleDataChunkState& chunk_state,
                        const idx_t chunk_count) const;

  //! Finalizes the Pin state, releasing or storing blocks
  void FinalizePinState(TupleDataPinState& pin_state,
                        TupleDataSegment& segment);
  //! Finalizes the Pin state, releasing or storing blocks
  void FinalizePinState(TupleDataPinState& pin_state);

  //! Appends the other TupleDataCollection to this, destroying the other data
  //! collection
  void Combine(TupleDataCollection& other);
  //! Resets the TupleDataCollection, clearing all data
  void Reset();

  //! Initializes a chunk with the correct types that can be used to call
  //! Append/Scan
  void InitializeChunk(DataChunk& chunk) const;
  //! Initializes a chunk with the correct types that can be used to call
  //! Append/Scan for the given columns
  void InitializeChunk(DataChunk& chunk,
                       const std::vector<column_t>& columns) const;
  //! Initializes a chunk with the correct types for a given scan state
  void InitializeScanChunk(const TupleDataScanState& state,
                           DataChunk& chunk) const;
  //! Initializes a Scan state for scanning all columns
  void InitializeScan(TupleDataScanState& state,
                      TupleDataPinProperties properties =
                        TupleDataPinProperties::UNPIN_AFTER_DONE) const;
  //! Initializes a Scan state for scanning a subset of the columns
  void InitializeScan(TupleDataScanState& state,
                      std::vector<column_t> column_ids,
                      TupleDataPinProperties properties =
                        TupleDataPinProperties::UNPIN_AFTER_DONE) const;
  //! Initialize a parallel scan over the tuple data collection over all columns
  void InitializeScan(TupleDataParallelScanState& state,
                      TupleDataPinProperties properties =
                        TupleDataPinProperties::UNPIN_AFTER_DONE) const;
  //! Initialize a parallel scan over the tuple data collection over a subset of
  //! the columns
  void InitializeScan(TupleDataParallelScanState& gstate,
                      std::vector<column_t> column_ids,
                      TupleDataPinProperties properties =
                        TupleDataPinProperties::UNPIN_AFTER_DONE) const;
  //! Grab the chunk state for the given chunk index, returns the count of the
  //! chunk
  idx_t FetchChunk(
    TupleDataScanState& state, idx_t chunk_idx, bool init_heap,
    optional_ptr<SortKeyPayloadState> sort_key_payload_state = nullptr);
  //! Scans a DataChunk from the TupleDataCollection
  bool Scan(TupleDataScanState& state, DataChunk& result);
  idx_t NextChunk(TupleDataScanState& state);
  void LocateRows(TupleDataScanState& state);
  //! Scans a DataChunk from the TupleDataCollection
  bool Scan(TupleDataParallelScanState& gstate, TupleDataLocalScanState& lstate,
            DataChunk& result);
  //! Seeks to the specified chunk index, returning the total row count before
  //! it
  idx_t Seek(TupleDataScanState& state, const idx_t target_chunk);

  //! Gathers a DataChunk (only the columns given by column_ids) from the
  //! TupleDataCollection, given the specific row locations (requires full pin)
  void Gather(Vector& row_locations, const SelectionVector& scan_sel,
              const idx_t scan_count, const std::vector<column_t>& column_ids,
              DataChunk& result, const SelectionVector& target_sel,
              std::vector<std::unique_ptr<Vector>>& cached_cast_vectors) const;
  //! Gathers a Vector (from the given column id) from the TupleDataCollection
  //! given the specific row locations (requires full pin)
  void Gather(Vector& row_locations, const SelectionVector& sel,
              const idx_t scan_count, const column_t column_id, Vector& result,
              const SelectionVector& target_sel,
              optional_ptr<Vector> cached_cast_vector) const;

  //! Verify that all blocks are pinned
  void VerifyEverythingPinned() const;

 private:
  //! Initializes the TupleDataCollection (called by the constructor)
  void Initialize();
  //! Gets all column ids
  void GetAllColumnIDs(std::vector<column_t>& column_ids);
  //! Adds a segment to this TupleDataCollection
  void AddSegment(arena_ptr<TupleDataSegment> segment);

  //! Computes the heap sizes for the specific Vector that will be appended
  static void ComputeHeapSizes(Vector& heap_sizes_v, const Vector& source_v,
                               TupleDataVectorFormat& source,
                               const SelectionVector& append_sel,
                               const idx_t append_count);
  //! Computes the heap sizes for the specific Vector that will be appended
  //! (within a list)
  static void WithinCollectionComputeHeapSizes(
    Vector& heap_sizes_v, const Vector& source_v,
    TupleDataVectorFormat& source_format, const SelectionVector& append_sel,
    const idx_t append_count, const UnifiedVectorFormat& list_data);
  //! Computes the heap sizes for the fixed-size type Vector that will be
  //! appended (within a list)
  static void ComputeFixedWithinCollectionHeapSizes(
    Vector& heap_sizes_v, const Vector& source_v,
    TupleDataVectorFormat& source_format, const SelectionVector& append_sel,
    const idx_t append_count, const UnifiedVectorFormat& list_data);
  //! Computes the heap sizes for the string Vector that will be appended
  //! (within a list)
  static void StringWithinCollectionComputeHeapSizes(
    Vector& heap_sizes_v, const Vector& source_v,
    TupleDataVectorFormat& source_format, const SelectionVector& append_sel,
    const idx_t append_count, const UnifiedVectorFormat& list_data);
  //! Computes the heap sizes for the struct Vector that will be appended
  //! (within a list)
  static void StructWithinCollectionComputeHeapSizes(
    Vector& heap_sizes_v, const Vector& source_v,
    TupleDataVectorFormat& source_format, const SelectionVector& append_sel,
    const idx_t append_count, const UnifiedVectorFormat& list_data);
  //! Computes the heap sizes for the list Vector that will be appended (within
  //! a list)
  static void CollectionWithinCollectionComputeHeapSizes(
    Vector& heap_sizes_v, const Vector& source_v,
    TupleDataVectorFormat& source_format, const SelectionVector& append_sel,
    const idx_t append_count, const UnifiedVectorFormat& list_data);

  //! Get the next segment/chunk index for the scan
  bool NextScanIndex(TupleDataScanState& scan_state, idx_t& segment_index,
                     idx_t& chunk_index);
  //! Scans the chunk at the given segment/chunk indices
  void ScanAtIndex(TupleDataPinState& pin_state,
                   TupleDataChunkState& chunk_state,
                   const std::vector<column_t>& column_ids, idx_t segment_index,
                   idx_t chunk_index, DataChunk& result);

  //! Verify count/data size of this collection
  void Verify() const;

 private:
  //! Task scheduler for parallel destruction
  TaskScheduler& scheduler;
  //! Shared allocator for STL allocations
  std::shared_ptr<ArenaAllocator> stl_allocator;
  //! The layout of the TupleDataCollection
  std::shared_ptr<TupleDataLayout> layout_ptr;
  const TupleDataLayout& layout;
  //! Memory tag (for keeping track what the allocated memory belongs to)
  const MemoryTag tag;
  //! The TupleDataAllocator
  std::shared_ptr<TupleDataAllocator> allocator;
  //! The number of entries stored in the TupleDataCollection
  idx_t count;
  //! The size (in bytes) of this TupleDataCollection
  idx_t data_size;
  //! The data segments of the TupleDataCollection
  arena_vector<arena_ptr<TupleDataSegment>> segments;
  //! The set of scatter functions
  arena_vector<TupleDataScatterFunction> scatter_functions;
  //! The set of gather functions
  arena_vector<TupleDataGatherFunction> gather_functions;
  //! Partition index (optional, if partitioned)
  optional_idx partition_index;
};

}  // namespace duckdb
