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

#pragma once

#include <cstddef>
#include <deque>
#include <new>
#include <string>
#include <type_traits>
#include <vector>

#include "iresearch/io/buffer/memory_budget.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs {

void* AllocateTracked(duckdb::SharedBudget* budget, size_t bytes,
                      size_t alignment = __STDCPP_DEFAULT_NEW_ALIGNMENT__);
void FreeTracked(duckdb::SharedBudget* budget, void* memory, size_t bytes,
                 size_t alignment = __STDCPP_DEFAULT_NEW_ALIGNMENT__) noexcept;

// NOLINTBEGIN(readability-identifier-naming)
template<typename T>
class TrackedAllocator {
 public:
  using value_type = T;
  using propagate_on_container_move_assignment = std::true_type;
  using propagate_on_container_swap = std::true_type;

  TrackedAllocator() noexcept = default;
  TrackedAllocator(const duckdb::Allocator& allocator) noexcept
    : _budget{allocator.Budget()} {}
  template<typename U>
  TrackedAllocator(const TrackedAllocator<U>& other) noexcept
    : _budget{other.Budget()} {}

  T* allocate(size_t n) {
    return static_cast<T*>(AllocateTracked(_budget, n * sizeof(T), alignof(T)));
  }

  void deallocate(T* memory, size_t n) noexcept {
    FreeTracked(_budget, memory, n * sizeof(T), alignof(T));
  }

  duckdb::SharedBudget* Budget() const noexcept { return _budget; }

  template<typename U>
  bool operator==(const TrackedAllocator<U>& other) const noexcept {
    return _budget == other.Budget();
  }

 private:
  duckdb::SharedBudget* _budget = nullptr;
};

// NOLINTEND(readability-identifier-naming)

template<typename T>
using TrackedVector = std::vector<T, TrackedAllocator<T>>;

template<typename T>
using TrackedDeque = std::deque<T, TrackedAllocator<T>>;

using TrackedString =
  std::basic_string<char, std::char_traits<char>, TrackedAllocator<char>>;

using TrackedBytes = basic_string<byte_type, TrackedAllocator<byte_type>>;

}  // namespace irs
