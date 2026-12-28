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

#include <bit>
#include <span>
#include <vector>

#include "iresearch/common/types/column/column_data_allocator.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"

namespace duckdb {

//! Local state for parallel partitioning
struct PartitionedColumnDataAppendState {
 public:
  PartitionedColumnDataAppendState()
    : partition_indices(LogicalType::UBIGINT) {}

  std::span<const idx_t> ChunkPartitions() const {
    return std::span(chunk_partitions).first(chunk_partition_count);
  }

 public:
  Vector partition_indices;
  SelectionVector partition_sel;
  std::vector<list_entry_t> chunk_rows;
  std::vector<idx_t> chunk_partitions;
  idx_t chunk_partition_count = 0;

  DataChunk slice_chunk;

  std::vector<std::unique_ptr<DataChunk>> partition_buffers;
  std::vector<std::unique_ptr<ColumnDataAppendState>> partition_append_states;
};

enum class PartitionedColumnDataType : uint8_t {
  INVALID,
  //! Radix partitioning on a hash column
  RADIX,
};

//! Shared allocators for parallel partitioning
struct PartitionColumnDataAllocators {
  absl::Mutex lock;
  std::vector<std::shared_ptr<ColumnDataAllocator>> allocators;
};

//! PartitionedColumnData represents partitioned columnar data, which serves as
//! an interface for different types of partitioning, e.g., radix, hive
class PartitionedColumnData {
 public:
  std::unique_ptr<PartitionedColumnData> CreateShared();
  virtual ~PartitionedColumnData();

 public:
  //! Initializes a local state for parallel partitioning that can be merged
  //! into this PartitionedColumnData
  void InitializeAppendState(PartitionedColumnDataAppendState& state) const;
  //! Appends a DataChunk to this PartitionedColumnData
  void Append(PartitionedColumnDataAppendState& state, DataChunk& input);
  //! Flushes any remaining data in the append state into this
  //! PartitionedColumnData
  void FlushAppendState(PartitionedColumnDataAppendState& state);
  //! Combine another PartitionedColumnData into this PartitionedColumnData
  void Combine(PartitionedColumnData& other);
  //! Get the partitions in this PartitionedColumnData
  std::vector<std::unique_ptr<ColumnDataCollection>>& GetPartitions();

 protected:
  //===--------------------------------------------------------------------===//
  // Partitioning type implementation interface
  //===--------------------------------------------------------------------===//
  //! Size of the buffers in the append states for this type of partitioning
  //! (default 128)
  virtual idx_t BufferSize() const {
    return std::min<idx_t>(128, STANDARD_VECTOR_SIZE);
  }
  //! Initialize a PartitionedColumnDataAppendState for this type of
  //! partitioning (optional)
  virtual void InitializeAppendStateInternal(
    PartitionedColumnDataAppendState& state) const {}
  //! Compute the partition indices for this type of partitioning for the input
  //! DataChunk and store them in the `partition_data` of the local state. If
  //! this type creates partitions on the fly (for, e.g., hive), this function
  //! is also in charge of creating new partitions and mapping the input data to
  //! a partition index
  virtual void ComputePartitionIndices(PartitionedColumnDataAppendState& state,
                                       DataChunk& input) {
    throw NotImplementedException(
      "ComputePartitionIndices for this type of PartitionedColumnData");
  }

 protected:
  //! PartitionedColumnData can only be instantiated by derived classes
  PartitionedColumnData(PartitionedColumnDataType type, ClientContext& context,
                        std::vector<LogicalType> types);
  PartitionedColumnData(const PartitionedColumnData& other);

  //! If the buffer is half full, we append to the partition
  inline idx_t HalfBufferSize() const {
    D_ASSERT(std::has_single_bit(BufferSize()));
    return BufferSize() / 2;
  }
  //! Create a new shared allocator
  void CreateAllocator();
  //! Builds a selection vector in the Append state for the partitions
  static void BuildPartitionSel(PartitionedColumnDataAppendState& state,
                                idx_t append_count);
  //! Create a collection for a specific a partition
  std::unique_ptr<ColumnDataCollection> CreatePartitionCollection(
    idx_t partition_index) const {
    return std::make_unique<ColumnDataCollection>(
      allocators->allocators[partition_index], types);
  }
  //! Create a DataChunk used for buffering appends to the partition
  std::unique_ptr<DataChunk> CreatePartitionBuffer() const;

 protected:
  PartitionedColumnDataType type;
  ClientContext& context;
  std::vector<LogicalType> types;

  absl::Mutex lock;
  std::shared_ptr<PartitionColumnDataAllocators> allocators;
  std::vector<std::unique_ptr<ColumnDataCollection>> partitions;

 public:
  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }
};

}  // namespace duckdb
