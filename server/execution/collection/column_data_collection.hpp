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

#include "iresearch/utils/memory/tracked.hpp"
#include "server/execution/collection/column_data_collection_iterators.hpp"

namespace duckdb {

class BufferManager;
class ClientContext;
struct ColumnDataCopyFunction;
class ColumnDataAllocator;
class ColumnDataCollection;
class ColumnDataCollectionSegment;
class ColumnDataRowCollection;

//! The ColumnDataCollection represents a set of (buffer-managed) data stored in
//! columnar format It is efficient to read and scan A collection with no
//! columns still stores row counts.
class ColumnDataCollection {
 public:
  //! Constructs an in-memory column data collection from an allocator
  ColumnDataCollection(Allocator& allocator, std::vector<LogicalType> types);
  //! Constructs an empty (but valid) in-memory column data collection from an
  //! allocator
  explicit ColumnDataCollection(Allocator& allocator);
  //! Constructs a buffer-managed column data collection
  ColumnDataCollection(BufferManager& buffer_manager,
                       std::vector<LogicalType> types);
  //! Constructs either an in-memory or a buffer-managed column data collection
  ColumnDataCollection(ClientContext& context, std::vector<LogicalType> types,
                       ColumnDataAllocatorType type =
                         ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);
  //! Creates a column data collection that inherits the blocks to write to.
  //! This allows blocks to be shared between multiple column data collections
  //! and prevents wasting space. Note that after one CDC inherits blocks from
  //! another, the other cannot be written to anymore (i.e. we take ownership of
  //! the half-written blocks).
  ColumnDataCollection(ColumnDataCollection& parent);
  ColumnDataCollection(std::shared_ptr<ColumnDataAllocator> allocator,
                       std::vector<LogicalType> types);
  ~ColumnDataCollection();

 public:
  //! The types of columns in the ColumnDataCollection
  std::vector<LogicalType>& Types() { return types; }
  const std::vector<LogicalType>& Types() const { return types; }

  //! The amount of rows in the ColumnDataCollection
  const idx_t& Count() const { return count; }

  //! The amount of columns in the ColumnDataCollection
  idx_t ColumnCount() const { return types.size(); }

  //! The size (in bytes) of this ColumnDataCollection
  idx_t SizeInBytes() const;
  //! The allocation size (in bytes) of this ColumnDataCollection - this
  //! property is cached
  idx_t AllocationSize() const;
  //! Sets the partition index of this ColumnDataCollection
  void SetPartitionIndex(idx_t index);

  //! Get the allocator
  Allocator& GetAllocator() const;

  //! Initializes an Append state - useful for optimizing many appends made to
  //! the same column data collection
  void InitializeAppend(ColumnDataAppendState& state);
  //! Append a DataChunk to this ColumnDataCollection using the specified append
  //! state
  void Append(ColumnDataAppendState& state, DataChunk& new_chunk);

  //! Initializes a chunk with the correct types that can be used to call Scan
  void InitializeScanChunk(DataChunk& chunk) const;
  void InitializeScanChunk(Allocator& allocator, DataChunk& chunk) const {
    chunk.Initialize(allocator, types);
  }
  //! Initializes a chunk with the correct types for a given scan state
  void InitializeScanChunk(ColumnDataScanState& state, DataChunk& chunk) const;
  //! Initializes a Scan state for scanning all columns
  void InitializeScan(ColumnDataScanState& state,
                      ColumnDataScanProperties properties =
                        ColumnDataScanProperties::ALLOW_ZERO_COPY) const;
  //! Initializes a Scan state for scanning a subset of the columns
  void InitializeScan(ColumnDataScanState& state,
                      std::vector<column_t> column_ids,
                      ColumnDataScanProperties properties =
                        ColumnDataScanProperties::ALLOW_ZERO_COPY) const;
  //! Initialize a parallel scan over the column data collection over all
  //! columns
  void InitializeScan(ColumnDataParallelScanState& state,
                      ColumnDataScanProperties properties =
                        ColumnDataScanProperties::ALLOW_ZERO_COPY) const {
    InitializeScan(state.scan_state, properties);
  }
  //! Initialize a parallel scan over the column data collection over a subset
  //! of the columns
  void InitializeScan(ColumnDataParallelScanState& state,
                      std::vector<column_t> column_ids,
                      ColumnDataScanProperties properties =
                        ColumnDataScanProperties::ALLOW_ZERO_COPY) const {
    InitializeScan(state.scan_state, std::move(column_ids), properties);
  }
  //! Scans a DataChunk from the ColumnDataCollection
  bool Scan(ColumnDataScanState& state, DataChunk& result) const;
  //! Scans a DataChunk from the ColumnDataCollection
  bool Scan(ColumnDataParallelScanState& state,
            ColumnDataLocalScanState& lstate, DataChunk& result) const;

  //! Append a DataChunk directly to this ColumnDataCollection - calls
  //! InitializeAppend and Append internally
  void Append(DataChunk& new_chunk);
  //! Appends a copy of another ColumnDataCollection to this
  void Append(const ColumnDataCollection& other);

  //! Appends the other ColumnDataCollection to this, destroying the other data
  //! collection
  void Combine(ColumnDataCollection& other);
  //! Swaps the contents of two compatible ColumnDataCollections
  void Swap(ColumnDataCollection& other);

  void Verify();

  std::string ToString() const;

  void Reset();
  void ResetForReuse();

  //! Returns the number of data chunks present in the ColumnDataCollection
  idx_t ChunkCount() const;
  //! Fetch an individual chunk from the ColumnDataCollection
  void FetchChunk(idx_t chunk_idx, DataChunk& result) const;

  //! Constructs a class that can be iterated over to fetch individual chunks
  //! Iterating over this is syntactic sugar over just calling Scan
  ColumnDataChunkIterationHelper Chunks() const;
  //! Constructs a class that can be iterated over to fetch individual chunks
  //! Only the column indexes specified in the column_ids list are scanned
  ColumnDataChunkIterationHelper Chunks(
    std::vector<column_t> column_ids) const {
    return ColumnDataChunkIterationHelper(*this, std::move(column_ids));
  }

  //! Returns a materialized set of all of the rows in the column data
  //! collection Note that usage of this is slow - avoid using this unless the
  //! amount of rows is small, or if you do not care about performance
  ColumnDataRowCollection GetRows() const;

  //! Scans the chunk that holds the row on each call, so read many values
  //! through GetRows or a scan instead
  Value GetValue(idx_t column, idx_t index) const;

  //! Whether the collections have equal rows in the same order according to
  //! result equality rules: null values are equal, and approx equality is used
  //! for floating point values.
  static bool ResultEquals(const ColumnDataCollection& left,
                           const ColumnDataCollection& right);

  //! Obtains the next scan index to scan from
  bool NextScanIndex(ColumnDataScanState& state, idx_t& chunk_index,
                     idx_t& segment_index, idx_t& row_index) const;
  //! Obtains the previous scan index to scan from
  bool PrevScanIndex(ColumnDataScanState& state, idx_t& chunk_index,
                     idx_t& segment_index, idx_t& row_index) const;
  //! Scans at the indices (obtained from NextScanIndex)
  void ScanAtIndex(ColumnDataParallelScanState& state,
                   ColumnDataLocalScanState& lstate, DataChunk& result,
                   idx_t chunk_index, idx_t segment_index,
                   idx_t row_index) const;

  //! Seeks to the chunk _containing_ the row. Returns false if it is past the
  //! end. Note that the returned chunk will likely not be aligned to the given
  //! row but the scan state will provide the actual range
  bool Seek(idx_t row_idx, ColumnDataScanState& state, DataChunk& result) const;

  //! Initialize the column data collection
  void Initialize(std::vector<LogicalType> types);

  //! Get the allocator type of this ColumnDataCollection
  ColumnDataAllocatorType GetAllocatorType() const;

  //! Get a vector of the segments in this ColumnDataCollection
  const irs::TrackedVector<std::unique_ptr<ColumnDataCollectionSegment>>&
  GetSegments() const {
    return segments;
  }

  void Serialize(Serializer& serializer) const;
  static std::unique_ptr<ColumnDataCollection> Deserialize(
    Deserializer& deserializer);

 private:
  //! Creates a new segment within the ColumnDataCollection
  void CreateSegment();

  static ColumnDataCopyFunction GetCopyFunction(const LogicalType& type);

 private:
  //! The Column Data Allocator
  std::shared_ptr<ColumnDataAllocator> allocator;
  //! The types of the stored entries
  std::vector<LogicalType> types;
  //! The number of entries stored in the column data collection
  idx_t count;
  //! The data segments of the column data collection
  irs::TrackedVector<std::unique_ptr<ColumnDataCollectionSegment>> segments;
  //! The set of copy functions
  std::vector<ColumnDataCopyFunction> copy_functions;
  //! When the column data collection is marked as finished - new tuples can no
  //! longer be appended to it
  bool finished_append;
  //! Partition index (optional, if partitioned)
  optional_idx partition_index;
};

//! The ColumnDataRowCollection represents a set of materialized rows, as
//! obtained from the ColumnDataCollection
class ColumnDataRowCollection {
 public:
  explicit ColumnDataRowCollection(
    const ColumnDataCollection& collection,
    ColumnDataScanProperties properties =
      ColumnDataScanProperties::DISALLOW_ZERO_COPY);

 public:
  Value GetValue(idx_t column, idx_t index) const {
    return rows[index].GetValue(column);
  }

 public:
  // container API
  bool empty() const {    // NOLINT: match stl API
    return rows.empty();  // NOLINT
  }
  idx_t size() const {  // NOLINT: match stl API
    return rows.size();
  }

  irs::TrackedVector<ColumnDataRow>::iterator
  begin() {  // NOLINT: match stl API
    return rows.begin();
  }
  irs::TrackedVector<ColumnDataRow>::iterator end() {  // NOLINT: match stl API
    return rows.end();
  }
  irs::TrackedVector<ColumnDataRow>::const_iterator cbegin()
    const {  // NOLINT: match stl API
    return rows.cbegin();
  }
  irs::TrackedVector<ColumnDataRow>::const_iterator cend()
    const {  // NOLINT: match stl API
    return rows.cend();
  }
  irs::TrackedVector<ColumnDataRow>::const_iterator begin()
    const {  // NOLINT: match stl API
    return rows.begin();
  }
  irs::TrackedVector<ColumnDataRow>::const_iterator end()
    const {  // NOLINT: match stl API
    return rows.end();
  }

 private:
  irs::TrackedVector<ColumnDataRow> rows;
  irs::TrackedVector<std::unique_ptr<DataChunk>> chunks;
  ColumnDataScanState scan_state;
};

}  // namespace duckdb
