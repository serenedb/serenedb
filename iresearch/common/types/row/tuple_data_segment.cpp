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

#include "iresearch/common/types/row/tuple_data_segment.hpp"

#include "iresearch/common/types/row/tuple_data_allocator.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"

namespace duckdb {

TupleDataChunkPart::TupleDataChunkPart(absl::Mutex& lock_p) : lock(lock_p) {}

void TupleDataChunkPart::SetHeapEmpty() {
  heap_block_index = INVALID_INDEX;
  heap_block_offset = INVALID_INDEX;
  total_heap_size = 0;
  base_heap_ptr = nullptr;
}

TupleDataChunk::TupleDataChunk(absl::Mutex& lock_p) : count(0), lock(lock_p) {}

static inline void SwapTupleDataChunk(TupleDataChunk& a,
                                      TupleDataChunk& b) noexcept {
  std::swap(a.part_ids, b.part_ids);
  std::swap(a.row_block_ids, b.row_block_ids);
  std::swap(a.heap_block_ids, b.heap_block_ids);
  std::swap(a.count, b.count);
  std::swap(a.lock, b.lock);
}

TupleDataChunk::TupleDataChunk(TupleDataChunk&& other) noexcept
  : count(0), lock(other.lock) {
  SwapTupleDataChunk(*this, other);
}

TupleDataChunk& TupleDataChunk::operator=(TupleDataChunk&& other) noexcept {
  SwapTupleDataChunk(*this, other);
  return *this;
}

TupleDataChunkPart& TupleDataChunk::AddPart(
  TupleDataSegment& segment, arena_ptr<TupleDataChunkPart> part_ptr) {
  auto& part = *part_ptr;
  const auto part_id = UnsafeNumericCast<uint32_t>(segment.chunk_parts.size());
  segment.chunk_parts.emplace_back(std::move(part_ptr));
  count += part.count;
  row_block_ids.Insert(part.row_block_index);
  if (!segment.layout.AllConstant() && part.total_heap_size > 0) {
    heap_block_ids.Insert(part.heap_block_index);
  }
  part.lock = lock;
  part_ids.Insert(part_id);
  return part;
}

void TupleDataChunk::Verify(const TupleDataSegment& segment) const {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  idx_t total_count = 0;
  for (auto part_id = part_ids.Start(); part_id < part_ids.End(); part_id++) {
    total_count += segment.chunk_parts[part_id]->count;
  }
  D_ASSERT(this->count == total_count);
  D_ASSERT(this->count <= STANDARD_VECTOR_SIZE);
#endif
}

TupleDataSegment::TupleDataSegment(
  std::shared_ptr<TupleDataAllocator> allocator_p)
  : allocator(std::move(allocator_p)),
    layout(allocator->GetLayout()),
    count(0),
    data_size(0),
    pinned_row_handles(allocator->GetStlAllocator()),
    pinned_heap_handles(allocator->GetStlAllocator()) {}

void arena_deleter<TupleDataSegment>::operator()(TupleDataSegment* segment) {
  auto arena_owner = std::move(segment->allocator);
  if (arena_owner) {
    arena_owner->SetDestroyBufferUponUnpin();
  }
  segment->~TupleDataSegment();
}

TupleDataSegment::~TupleDataSegment() {
  D_ASSERT(!allocator);
  // Avoid triggering the mutex init slow-path (on macOS, first lock on a fresh
  // mutex is expensive). In the destructor we are the sole owner, so checking
  // without the lock is safe.
  if (!pinned_row_handles.empty() || !pinned_heap_handles.empty()) {
    absl::MutexLock guard(pinned_handles_lock);
    pinned_row_handles.clear();
    pinned_heap_handles.clear();
  }
}

void TupleDataSegment::Reset() {
  count = 0;
  data_size = 0;
  // Release any remaining pin handles before clearing. For UNPIN_AFTER_DONE,
  // pinned_row_handles / pinned_heap_handles may be non-empty due to
  // resize-only calls in CreateRowBlock / CreateHeapBlock (actual BufferHandles
  // are in the TupleDataPinState, not here).
  Unpin();
  pinned_row_handles.clear();
  pinned_heap_handles.clear();
  // chunk/chunk_part destructors are trivial (only POD fields), so clear is
  // cheap.
  chunks.clear();
  chunk_parts.clear();
}

idx_t TupleDataSegment::ChunkCount() const { return chunks.size(); }

idx_t TupleDataSegment::SizeInBytes() const { return data_size; }

void TupleDataSegment::Unpin() {
  absl::MutexLock guard(pinned_handles_lock);
  for (auto& handle : pinned_row_handles) {
    handle.Destroy();
  }
  for (auto& handle : pinned_heap_handles) {
    handle.Destroy();
  }
}

void TupleDataSegment::Verify() const {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  const auto& allocator_layout = allocator->GetLayout();

  idx_t total_count = 0;
  idx_t total_size = 0;
  for (const auto& chunk_ptr : chunks) {
    const auto& chunk = *chunk_ptr;
    chunk.Verify(*this);
    total_count += chunk.count;

    total_size += chunk.count * allocator_layout.GetRowWidth();
    if (!allocator_layout.AllConstant()) {
      for (auto part_id = chunk.part_ids.Start();
           part_id < chunk.part_ids.End(); part_id++) {
        total_size += chunk_parts[part_id]->total_heap_size;
      }
    }
  }
  D_ASSERT(total_count == this->count);
  D_ASSERT(total_size == this->data_size);
#endif
}

void TupleDataSegment::VerifyEverythingPinned() const {
#ifdef D_ASSERT_IS_ENABLED
  D_ASSERT(pinned_row_handles.size() == allocator->RowBlockCount());
  D_ASSERT(pinned_heap_handles.size() == allocator->HeapBlockCount());
#endif
}

}  // namespace duckdb
