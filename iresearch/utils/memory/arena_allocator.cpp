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

#include "iresearch/utils/memory/arena_allocator.hpp"

#include <algorithm>
#include <bit>
#include <utility>

#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

ArenaAllocator::ArenaAllocator(Allocator& allocator, idx_t initial_capacity)
  : allocator(allocator), initial_capacity(initial_capacity) {}

ArenaAllocator::ArenaAllocator(ArenaAllocator&& other)
  : ArenaAllocator(other.allocator, other.initial_capacity) {
  other.Move(*this);
}

ArenaAllocator::~ArenaAllocator() { Destroy(); }

bool ArenaAllocator::HasRoomBehindLargeBlock(idx_t size) {
  if (!head || !head->next ||
      head->maximum_size <= ARENA_ALLOCATOR_MAX_CAPACITY) {
    return false;
  }
  head->used = static_cast<idx_t>(position - head->Data());
  auto* const large = std::exchange(head, head->next);
  large->next = std::exchange(head->next, large);
  position = head->Data() + AlignValue(head->used);
  end = head->Data() + head->maximum_size;
  return size <= static_cast<idx_t>(end - position);
}

idx_t ArenaAllocator::NextBlockSize() const {
  // start off with either (1) initial capacity (if we have no block) or (2)
  // capacity of the previous block
  idx_t capacity = head
                     ? std::bit_floor(head->maximum_size + sizeof(ArenaChunk))
                     : initial_capacity;
  // capacity of the previous block can be bigger than the max capacity if we
  // allocate len > max capacity for new blocks - try to set it back to the max
  // capacity
  if (capacity > ARENA_ALLOCATOR_MAX_CAPACITY) {
    capacity = ARENA_ALLOCATOR_MAX_CAPACITY;
  }
  // if we are below the max capacity - double the size of the block
  if (capacity < ARENA_ALLOCATOR_MAX_CAPACITY) {
    capacity *= 2;
  }
  return capacity;
}

void ArenaAllocator::AllocateNewBlock(idx_t min_size) {
  Allocator::CheckAllocationSize(min_size);
  if (HasRoomBehindLargeBlock(min_size)) {
    return;
  }
  const bool is_exact =
    initial_capacity == 0 || min_size > ARENA_ALLOCATOR_MAX_CAPACITY;
  idx_t capacity =
    is_exact ? min_size : std::max(NextBlockSize(), std::bit_ceil(min_size));
  if (capacity < min_size + sizeof(ArenaChunk)) {
    capacity += sizeof(ArenaChunk);
  }
  capacity = AlignValue(capacity);
  auto* chunk = new (allocator.AllocateData(capacity)) ArenaChunk{
    .next = head, .maximum_size = capacity - sizeof(ArenaChunk), .used = 0};
  if (head) {
    head->used = static_cast<idx_t>(position - head->Data());
  }
  head = chunk;
  position = head->Data();
  end = position + head->maximum_size;
  allocated_size += capacity;
}

void ArenaAllocator::FreeChunks(ArenaChunk* chunk) {
  while (chunk) {
    const auto size = sizeof(ArenaChunk) + chunk->maximum_size;
    ASAN_UNPOISON_MEMORY_REGION(chunk, size);
    const auto next = chunk->next;
    allocator.FreeData(data_ptr_cast(chunk), size);
    chunk = next;
  }
}

data_ptr_t ArenaAllocator::Reallocate(data_ptr_t pointer, idx_t old_size,
                                      idx_t size) {
  if (!pointer) {
    D_ASSERT(old_size == 0);
    return Allocate(size);
  }
  if (old_size == size) {
    // nothing to do
    return pointer;
  }

  if (pointer + old_size == position &&
      (size < old_size ||
       size - old_size <= static_cast<idx_t>(end - position))) {
    // passed pointer is the head pointer, and the diff fits on the current
    // chunk
    position = pointer + size;
    ASAN_UNPOISON_MEMORY_REGION(pointer, size);
    return pointer;
  }
  // The allocation may belong to an earlier chunk or another arena.
  auto result = Allocate(size);
  memcpy(result, pointer, std::min(old_size, size));
  return result;
}

data_ptr_t ArenaAllocator::ReallocateAligned(data_ptr_t pointer, idx_t old_size,
                                             idx_t size) {
  return Reallocate(pointer, old_size, AlignAllocation(size));
}

void ArenaAllocator::FreeOlderChunks() {
  FreeChunks(std::exchange(head->next, nullptr));
  allocated_size = sizeof(ArenaChunk) + head->maximum_size;
}

void ArenaAllocator::Destroy() {
  FreeChunks(std::exchange(head, nullptr));
  position = EMPTY;
  end = EMPTY;
  allocated_size = 0;
}

void ArenaAllocator::Move(ArenaAllocator& other) {
  D_ASSERT(allocator.Budget() == other.allocator.Budget());
  if (!head) {
    return;
  }
  if (other.head) {
    head->used = static_cast<idx_t>(position - head->Data());
    auto* oldest = head;
    while (oldest->next) {
      oldest = oldest->next;
    }
    oldest->next = std::exchange(other.head->next, head);
  } else {
    other.position = position;
    other.end = end;
    other.head = head;
  }
  head = nullptr;
  position = EMPTY;
  end = EMPTY;
  other.allocated_size += std::exchange(allocated_size, 0);
}

idx_t ArenaAllocator::SizeInBytes() const {
  if (!head) {
    return 0;
  }
  auto total_size = static_cast<idx_t>(position - head->Data());
  for (const auto* chunk = head->next; chunk; chunk = chunk->next) {
    total_size += chunk->used;
  }
  return total_size;
}

}  // namespace duckdb
