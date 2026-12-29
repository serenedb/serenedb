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

#include "iresearch/utils/memory/allocator.hpp"

#include <cstdint>
#include <string_view>
#include <utility>

#include "iresearch/io/buffer/block_allocator.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/buffer/session_memory.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

#if defined(__linux__) && INTPTR_MAX == INT64_MAX
#include <fast_float/fast_float.h>
#include <sys/mman.h>
#include <unistd.h>

#include <cstdio>
#endif

#include <absl/cleanup/cleanup.h>

namespace duckdb {

AllocatedData::AllocatedData(Allocator& allocator, data_ptr_t pointer,
                             idx_t allocated_size)
  : budget(allocator.Budget()),
    pointer(pointer),
    size{.bytes = allocated_size, .tag = static_cast<idx_t>(allocator.Tag())} {
  SDB_ASSERT(pointer);
}
AllocatedData::~AllocatedData() { Reset(); }

AllocatedData::AllocatedData(AllocatedData&& other) noexcept
  : budget(std::exchange(other.budget, nullptr)),
    pointer(std::exchange(other.pointer, nullptr)),
    size(std::exchange(other.size, {})) {}

AllocatedData& AllocatedData::operator=(AllocatedData&& other) noexcept {
  std::swap(budget, other.budget);
  std::swap(pointer, other.pointer);
  std::swap(size, other.size);
  return *this;
}

void AllocatedData::Reset() {
  if (!pointer) {
    return;
  }
  GetAllocator().FreeData(pointer, size.bytes);
  budget = nullptr;
  size = {};
  pointer = nullptr;
}

void AllocatedData::Reallocate(idx_t new_size) {
  SDB_ASSERT(pointer);
  pointer = GetAllocator().ReallocateData(pointer, size.bytes, new_size);
  size.bytes = new_size;
}

//===--------------------------------------------------------------------===//
// Allocator
//===--------------------------------------------------------------------===//
#if defined(__linux__) && INTPTR_MAX == INT64_MAX && defined(MADV_HUGEPAGE)
static idx_t GetHugePageSize() {
  auto file = fopen("/sys/kernel/mm/transparent_hugepage/hpage_pmd_size", "r");
  if (!file) {
    return 0;
  }
  char buffer[32];
  const std::string_view text(buffer, fread(buffer, 1, sizeof(buffer), file));
  fclose(file);
  int64_t huge_page_size = 0;
  const auto parsed = fast_float::from_chars(
    text.data(), text.data() + text.size(), huge_page_size);
  auto page_size = sysconf(_SC_PAGESIZE);
  if (parsed.ec != std::errc{} || page_size <= 0 ||
      huge_page_size < page_size ||
      (huge_page_size & (huge_page_size - 1)) != 0 ||
      huge_page_size % page_size != 0) {
    return 0;
  }
  return NumericCast<idx_t>(huge_page_size);
}
#endif

AllocatedData Allocator::TryAllocateHuge(idx_t size) {
  auto result = Allocate(size);
#if defined(__linux__) && INTPTR_MAX == INT64_MAX && defined(MADV_HUGEPAGE)
  static constexpr idx_t MIN_ADVISE_SIZE = 8ULL * 1024 * 1024;
  if (size >= MIN_ADVISE_SIZE) {
    static const idx_t huge_page_size = GetHugePageSize();
    if (huge_page_size != 0 && size / huge_page_size >= 4) {
      const auto base = reinterpret_cast<uintptr_t>(result.get());
      const auto offset =
        (huge_page_size - base % huge_page_size) % huge_page_size;
      const auto length = ((size - offset) / huge_page_size) * huge_page_size;
      // Only advise complete huge pages contained in this allocation.
      madvise(result.get() + offset, length, MADV_HUGEPAGE);
    }
  }
#endif
  return result;
}

void Allocator::ThrowAllocationSizeError(idx_t size) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("Requested allocation size of ", size, " is out of range [1, ",
            MAXIMUM_ALLOC_SIZE - 1, "]"));
}

data_ptr_t Allocator::AllocateData(idx_t size) {
  return budget ? Resize(nullptr, 0, size)
                : BlockAllocator::AllocateUnpooled(size);
}

void Allocator::FreeData(data_ptr_t pointer, idx_t size) {
  if (!pointer) {
    return;
  }
  D_ASSERT(size > 0);
  if (!budget) {
    BlockAllocator::FreeUnpooled(pointer);
    return;
  }
  BlockAllocator::Get().FreeData(pointer, size);
  BufferPool::Get().Free(*budget, tag, size);
}

data_ptr_t Allocator::ReallocateData(data_ptr_t pointer, idx_t old_size,
                                     idx_t size) {
  if (!pointer) {
    return nullptr;
  }
  return budget ? Resize(pointer, old_size, size)
                : BlockAllocator::ReallocateUnpooled(pointer, size);
}

data_ptr_t Allocator::Resize(data_ptr_t pointer, idx_t old_size, idx_t size) {
  CheckAllocationSize(size);
  auto& blocks = BlockAllocator::Get();
  auto& pool = BufferPool::Get();
  if (size <= old_size) {
    const auto result = blocks.ReallocateData(pointer, old_size, size);
    pool.Free(*budget, tag, old_size - size);
    return result;
  }
  const auto growth = size - old_size;
  pool.FlushOnBulkDeallocation();
  pool.Charge(*budget, tag, growth);
  absl::Cleanup release = [&] { pool.Free(*budget, tag, growth); };
  pool.FlushAfterAllocation(growth);
  const auto result = pointer ? blocks.ReallocateData(pointer, old_size, size)
                              : blocks.AllocateData(size);
  std::move(release).Cancel();
  return result;
}

Allocator& Allocator::DefaultAllocator() {
  static Allocator allocator;
  return allocator;
}

Allocator& Allocator::Get(const ClientContext& context) {
  return context.memory->allocator;
}

}  // namespace duckdb
