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

#include <vector>

#include "iresearch/io/buffer/handle.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/arena_vector.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/containers/perfect_map_set.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb {

class TupleDataAllocator;
class TupleDataLayout;
struct TupleDataSegment;

struct TupleDataChunkPart {
 public:
  explicit TupleDataChunkPart(absl::Mutex& lock_p) : lock(lock_p) {}

  //! Disable copy constructors
  TupleDataChunkPart(const TupleDataChunkPart& other) = delete;
  TupleDataChunkPart& operator=(const TupleDataChunkPart&) = delete;

  //! Enable move constructors
  TupleDataChunkPart(TupleDataChunkPart&& other) noexcept = default;
  TupleDataChunkPart& operator=(TupleDataChunkPart&&) noexcept = default;

 public:
  //! Mark heap as empty
  void SetHeapEmpty();

 public:
  //! Index/offset of the row block
  uint32_t row_block_index;
  uint32_t row_block_offset;
  //! Pointer/index/offset of the heap block
  uint32_t heap_block_index;
  uint32_t heap_block_offset;
  data_ptr_t base_heap_ptr;
  //! Total heap size for this chunk part
  idx_t total_heap_size;
  //! Tuple count for this chunk part
  uint32_t count;
  //! Lock for recomputing heap pointers
  std::reference_wrapper<absl::Mutex> lock;

 private:
  //! Marker for empty heaps
  static constexpr uint32_t INVALID_INDEX = static_cast<uint32_t>(-1);
};

class ContinuousIdSet {
 public:
  ContinuousIdSet() {}

 public:
  void Insert(const uint32_t& block_id) {
    if (Empty()) {
      min_id = block_id;
      max_id = block_id;
    } else {
      min_id = std::min(min_id, block_id);
      max_id = std::max(max_id, block_id);
    }
  }

  bool Contains(const uint32_t& block_id) const {
    if (Empty()) {
      return false;
    }
    return block_id >= min_id && block_id <= max_id;
  }

  bool Empty() const { return min_id == INVALID_INDEX; }

  uint32_t Start() const {
    D_ASSERT(!Empty());
    return min_id;
  }

  uint32_t End() const {
    D_ASSERT(!Empty());
    return max_id + 1;
  }

  uint32_t Size() const {
    D_ASSERT(!Empty());
    return End() - Start();
  }

 private:
  static constexpr uint32_t INVALID_INDEX = static_cast<uint32_t>(-1);
  uint32_t min_id{INVALID_INDEX};
  uint32_t max_id{INVALID_INDEX};
};

struct TupleDataChunk {
 public:
  explicit TupleDataChunk(absl::Mutex& lock_p) : lock(lock_p) {}

  //! Disable copy constructors
  TupleDataChunk(const TupleDataChunk& other) = delete;
  TupleDataChunk& operator=(const TupleDataChunk&) = delete;

  //! Enable move constructors
  TupleDataChunk(TupleDataChunk&& other) noexcept;
  TupleDataChunk& operator=(TupleDataChunk&&) noexcept;

  //! Add a part to this chunk
  TupleDataChunkPart& AddPart(TupleDataSegment& segment,
                              arena_ptr<TupleDataChunkPart> part_ptr);
  //! Verify counts of the parts in this chunk
  void Verify(const TupleDataSegment& segment) const;

 public:
  //! The parts of this chunk
  ContinuousIdSet part_ids;

  //! The row block ids referenced by the chunk
  ContinuousIdSet row_block_ids;
  //! The heap block ids referenced by the chunk
  ContinuousIdSet heap_block_ids;
  //! Tuple count for this chunk
  idx_t count{0};
  //! Lock for recomputing heap pointers
  std::reference_wrapper<absl::Mutex> lock;
};

struct TupleDataSegment {
  friend struct TupleDataChunkPart;
  friend struct TupleDataChunk;

 public:
  explicit TupleDataSegment(std::shared_ptr<TupleDataAllocator> allocator);

  ~TupleDataSegment();

 public:
  //! The number of chunks in this segment
  idx_t ChunkCount() const { return chunks.size(); }
  //! The size (in bytes) of this segment
  idx_t SizeInBytes() const { return data_size; }
  //! Unpins all held pins
  void Unpin();
  //! Reset this segment for reuse, clearing chunk metadata while keeping the
  //! segment object alive
  void Reset();

  //! Verify counts of the chunks in this segment
  void Verify() const;
  //! Verify that all blocks in this segment are pinned
  void VerifyEverythingPinned() const;

 public:
  //! The allocator and layout for this segment
  std::shared_ptr<TupleDataAllocator> allocator;
  const TupleDataLayout& layout;
  //! The chunks of this segment
  irs::TrackedVector<arena_ptr<TupleDataChunk>> chunks;
  //! The chunk parts of this segment
  irs::TrackedVector<arena_ptr<TupleDataChunkPart>> chunk_parts;
  //! The tuple count of this segment
  idx_t count{0};
  //! The data size of this segment
  idx_t data_size{0};

  //! Lock for modifying pinned_handles
  absl::Mutex pinned_handles_lock;
  //! Where handles to row blocks will be stored with
  //! TupleDataPinProperties::KEEP_EVERYTHING_PINNED
  arena_vector<BufferHandle> pinned_row_handles;
  //! Where handles to heap blocks will be stored with
  //! TupleDataPinProperties::KEEP_EVERYTHING_PINNED
  arena_vector<BufferHandle> pinned_heap_handles;
};

template<>
struct arena_deleter<TupleDataSegment> {
  void operator()(TupleDataSegment* segment);
};

}  // namespace duckdb
