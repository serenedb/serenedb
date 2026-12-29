////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/tracked.hpp"

#include <cstdlib>
#include <iresearch/storage/buffer/buffer_pool.hpp>

namespace irs {
namespace {

duckdb::Allocator Charging(duckdb::SharedBudget* budget) noexcept {
  return budget ? duckdb::Allocator{budget}
                : duckdb::Allocator::DefaultAllocator();
}

}  // namespace

void* AllocateTracked(duckdb::SharedBudget* budget, size_t bytes,
                      size_t alignment) {
  auto allocator = Charging(budget);
  if (alignment <= __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
    return allocator.AllocateData(bytes);
  }
  auto& pool = duckdb::BufferPool::Get();
  pool.Charge(*allocator.Budget(), allocator.Tag(), bytes);
  void* memory;
  if (posix_memalign(&memory, alignment, bytes) != 0) [[unlikely]] {
    pool.Free(*allocator.Budget(), allocator.Tag(), bytes);
    throw std::bad_alloc{};
  }
  return memory;
}

void FreeTracked(duckdb::SharedBudget* budget, void* memory, size_t bytes,
                 size_t alignment) noexcept {
  auto allocator = Charging(budget);
  if (alignment <= __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
    allocator.FreeData(static_cast<duckdb::data_ptr_t>(memory), bytes);
    return;
  }
  std::free(memory);
  duckdb::BufferPool::Get().Free(*allocator.Budget(), allocator.Tag(), bytes);
}

}  // namespace irs
