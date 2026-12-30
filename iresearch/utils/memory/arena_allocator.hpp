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

#include <sanitizer/asan_interface.h>

#include <cstring>
#include <string_view>
#include <vector>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/arena_ptr.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"

namespace duckdb {

struct alignas(16) ArenaChunk {
  ArenaChunk* next;
  idx_t maximum_size;
  idx_t used;

  data_ptr_t Data() { return data_ptr_cast(this + 1); }
};

class ArenaAllocator final : public AllocatorBase {
 public:
  static constexpr const idx_t ARENA_ALLOCATOR_INITIAL_CAPACITY = 2048;
  static constexpr const idx_t ARENA_ALLOCATOR_MAX_CAPACITY = 1ULL
                                                              << 24ULL;  // 16MB

 public:
  explicit ArenaAllocator(
    const Allocator& allocator,
    idx_t initial_capacity = ARENA_ALLOCATOR_INITIAL_CAPACITY)
    : allocator(allocator), initial_capacity(initial_capacity) {}
  ArenaAllocator(ArenaAllocator&& other) noexcept;
  ~ArenaAllocator();
  ArenaAllocator(const ArenaAllocator&) = delete;
  ArenaAllocator& operator=(const ArenaAllocator&) = delete;

  data_ptr_t AllocateData(idx_t size) final { return Allocate(size); }
  void FreeData(data_ptr_t, idx_t) final {}

  data_ptr_t Allocate(idx_t len) {
    if (len > static_cast<idx_t>(end - position)) [[unlikely]] {
      AllocateNewBlock(len);
    }
    auto result = position;
    position += len;
    ASAN_UNPOISON_MEMORY_REGION(result, len);
    return result;
  }
  //! Resize in place when possible, otherwise copy into this arena. The source
  //! may belong to another live arena. Equal sizes return the source unchanged.
  data_ptr_t Reallocate(data_ptr_t pointer, idx_t old_size, idx_t size);

  data_ptr_t AllocateAligned(idx_t size) {
    return Allocate(AlignAllocation(size));
  }
  data_ptr_t ReallocateAligned(data_ptr_t pointer, idx_t old_size, idx_t size) {
    return Reallocate(pointer, old_size, AlignAllocation(size));
  }

  //! Increment the internal cursor (if required) so the next allocation is
  //! guaranteed to be aligned to 8 bytes
  void AlignNext() {
    const auto cursor = reinterpret_cast<uintptr_t>(position);
    position += AlignValue(cursor) - cursor;
  }

  //! This shrinks the LAST allocation that was made using the allocator
  //! Note that we can ONLY safely call this method if Allocate has been called
  //! previously with a size >= shrink_size
  void ShrinkHead(idx_t shrink_size) {
    D_ASSERT(
      shrink_size == 0 ||
      (head && static_cast<idx_t>(position - head->Data()) >= shrink_size));
    position -= shrink_size;
  }

  //! Resets the current head and destroys all previous arena chunks
  void Reset() {
    if (!head) {
      return;
    }
    if (head->next) [[unlikely]] {
      FreeOlderChunks();
    }
    position = head->Data();
    ASAN_POISON_MEMORY_REGION(position, head->maximum_size);
  }
  //! Like Reset, but also destroys the current chunk, so no memory stays
  //! allocated
  void Destroy();
  void Move(ArenaAllocator& allocator);

  Allocator& GetAllocator() { return allocator; }
  ArenaChunk* GetHead() { return head; }
  const_data_ptr_t GetPosition() const { return position; }

  bool IsEmpty() const { return !head; }
  //! Get the total *used* size (not cached)
  idx_t SizeInBytes() const;
  //! Get the currently allocated size in bytes (cached, read from
  //! "allocated_size")
  idx_t AllocationSize() const { return allocated_size; }

  template<typename T, typename... ARGS>
  T* Make(ARGS&&... args) {
    auto mem = AllocateAligned(sizeof(T));
    return new (mem) T(std::forward<ARGS>(args)...);
  }

  template<typename T, typename... ARGS>
  arena_ptr<T> MakePtr(ARGS&&... args) {
    return arena_ptr<T>(Make<T>(std::forward<ARGS>(args)...));
  }

  string_t MakeString(std::string_view data) {
    if (data.size() <= string_t::INLINE_LENGTH) {
      return string_t{data};
    }
    return CopyLongString(string_t::Safe(data));
  }

  string_t EmptyString(idx_t len) {
    if (len <= string_t::INLINE_LENGTH) {
      return string_t{UnsafeNumericCast<uint32_t>(len)};
    }
    if (len > string_t::MAX_STRING_SIZE) {
      string_t::ThrowTooLarge(len);
    }
    string_t result{UnsafeNumericCast<uint32_t>(len)};
    result.SetPointer(char_ptr_cast(Allocate(len)));
    return result;
  }

  string_t CopyString(string_t value) {
    return value.IsInlined() ? value : CopyLongString(value);
  }

  IRS_NO_INLINE string_t CopyLongString(string_t value) {
    const auto size = value.GetSize();
    auto* copy = char_ptr_cast(Allocate(size));
    std::memcpy(copy, value.GetPointer(), size);
    value.SetPointer(copy);
    return value;
  }

 private:
  idx_t AlignAllocation(idx_t size) {
    if (size) {
      Allocator::CheckAllocationSize(size);
    }
    AlignNext();
    return AlignValue(size);
  }

  void AllocateNewBlock(idx_t min_size);
  bool HasRoomBehindLargeBlock(idx_t size);
  void FreeChunks(ArenaChunk* chunk);
  void FreeOlderChunks();

 private:
  alignas(16) inline static data_t EMPTY[1];

  data_ptr_t position = EMPTY;
  data_ptr_t end = EMPTY;
  ArenaChunk* head = nullptr;
  //! The total allocated size
  idx_t allocated_size = 0;
  //! Internal allocator that is used by the arena allocator
  Allocator allocator;
  idx_t initial_capacity;
};

}  // namespace duckdb
