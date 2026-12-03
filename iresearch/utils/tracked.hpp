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

#include <absl/cleanup/cleanup.h>

#include <cstddef>
#include <cstdint>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/enums/memory_tag.hpp>
#include <duckdb/storage/buffer/memory_account.hpp>
#include <limits>
#include <memory>
#include <new>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/string.hpp"

namespace irs {

inline constexpr duckdb::MemoryTag kMemoryTag = duckdb::MemoryTag::ALLOCATOR;

class MemoryBudget final : public duckdb::MemoryAccount {
 public:
  static constexpr size_t kUnlimited = duckdb::MemoryAccount::UNLIMITED;

  constexpr MemoryBudget() noexcept = default;
  explicit MemoryBudget(size_t limit) noexcept : MemoryAccount{limit} {}

  void Charge(size_t bytes);
  void Free(size_t bytes) noexcept;
  void Admit(size_t bytes) const;

 private:
  [[noreturn]] void Exceeded(size_t bytes, size_t used) const;
};

inline constinit MemoryBudget gRootBudget;

template<typename T = void, typename Base = std::allocator<T>>
class TrackedAllocator;

class LocalBudget {
 public:
  constexpr LocalBudget() noexcept : _parent{&gRootBudget} {}
  constexpr explicit LocalBudget(MemoryBudget& parent) noexcept
    : _parent{&parent} {}
  explicit LocalBudget(TrackedAllocator<> same_account) noexcept;
  ~LocalBudget();

  LocalBudget(LocalBudget&& other) noexcept
    : _parent{other._parent},
      _held{std::exchange(other._held, 0)},
      _used{std::exchange(other._used, 0)} {}
  LocalBudget& operator=(LocalBudget&& other) noexcept;

  void Charge(size_t bytes) {
    if (bytes > Available()) [[unlikely]] {
      Grow(bytes - Available());
    }
    _used += bytes;
  }

  void Free(size_t bytes) noexcept {
    SDB_ASSERT(bytes <= _used);
    _used -= bytes;
    if (Available() > kMaxSpare) [[unlikely]] {
      Trim();
    }
  }

  void Trim() noexcept;

 private:
  static constexpr size_t kMaxReserveStep = size_t{8} << 20;
  static constexpr size_t kMaxSpare = 2 * kMaxReserveStep;

  size_t Available() const noexcept { return _held - _used; }
  void Grow(size_t shortfall);
  void Take(size_t bytes);

  MemoryBudget* _parent;
  size_t _held = 0;
  size_t _used = 0;
};

// NOLINTBEGIN
template<typename T, typename Base>
class TrackedAllocator {
 public:
  using value_type = T;
  using propagate_on_container_copy_assignment = std::false_type;
  using propagate_on_container_move_assignment = std::false_type;
  using propagate_on_container_swap = std::false_type;
  using is_always_equal = std::false_type;

  template<typename U>
  struct rebind {
    using other = TrackedAllocator<
      U, typename std::allocator_traits<Base>::template rebind_alloc<U>>;
  };

  explicit TrackedAllocator(LocalBudget& budget) noexcept : _budget{&budget} {}

  template<typename U, typename Other>
  TrackedAllocator(const TrackedAllocator<U, Other>& other) noexcept
    : _budget{&other.Budget()} {}

  T* allocate(size_t n) {
    static_assert(std::is_empty_v<Base>);
    const auto bytes = n * sizeof(T);
    _budget->Charge(bytes);
    absl::Cleanup release = [&] { _budget->Free(bytes); };
    auto* p = Base{}.allocate(n);
    std::move(release).Cancel();
    return p;
  }

  void deallocate(T* p, size_t n) noexcept {
    Base{}.deallocate(p, n);
    _budget->Free(n * sizeof(T));
  }

  template<typename U, typename... Args>
  void construct(U* p, Args&&... args) {
    Base base;
    std::allocator_traits<Base>::construct(base, p,
                                           std::forward<Args>(args)...);
  }

  LocalBudget& Budget() const noexcept {
    SDB_ASSERT(_budget);
    return *_budget;
  }

  friend bool operator==(const TrackedAllocator& lhs,
                         const TrackedAllocator& rhs) noexcept {
    return lhs._budget == rhs._budget;
  }

 private:
  LocalBudget* _budget;
};
// NOLINTEND

inline LocalBudget::LocalBudget(TrackedAllocator<> same_account) noexcept
  : _parent{same_account.Budget()._parent} {}

duckdb::Allocator DuckAllocator(TrackedAllocator<> alloc);

void* TrackedMalloc(TrackedAllocator<> alloc, size_t size) noexcept;
void* TrackedAlignedMalloc(TrackedAllocator<> alloc, size_t size,
                           size_t alignment) noexcept;
void TrackedFree(TrackedAllocator<> alloc, void* p) noexcept;

void* TrackedMallocHook(void* budget, size_t size) noexcept;
void TrackedFreeHook(void* budget, void* p) noexcept;

[[noreturn]] void ThrowAllocationFailure(std::string_view message);

template<typename T>
T* Created(T* created, std::string_view message) {
  if (!created) [[unlikely]] {
    ThrowAllocationFailure(message);
  }
  return created;
}

template<typename T>
using TrackedVector = std::vector<T, TrackedAllocator<T>>;

using TrackedString =
  std::basic_string<char, std::char_traits<char>, TrackedAllocator<char>>;

using TrackedBstring = basic_string<byte_type, TrackedAllocator<byte_type>>;

struct TrackedDelete {
  LocalBudget* budget = nullptr;
  uint32_t size = 0;
  uint32_t alignment = __STDCPP_DEFAULT_NEW_ALIGNMENT__;

  template<typename T>
  void operator()(T* p) const noexcept {
    std::destroy_at(p);
    if (alignment > __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
      ::operator delete(static_cast<void*>(p), size,
                        std::align_val_t{alignment});
    } else {
      ::operator delete(static_cast<void*>(p), size);
    }
    budget->Free(size);
  }
};

struct TrackedArrayDelete {
  LocalBudget* budget = nullptr;
  size_t count = 0;

  template<typename T>
  void operator()(T* p) const noexcept {
    std::destroy_n(p, count);
    TrackedAllocator<T>{*budget}.deallocate(p, count);
  }
};

template<typename T>
using TrackedUniquePtr =
  std::unique_ptr<T, std::conditional_t<std::is_unbounded_array_v<T>,
                                        TrackedArrayDelete, TrackedDelete>>;

namespace detail {

template<typename T>
TrackedUniquePtr<T> MakeTracked(TrackedAllocator<> alloc, auto construct) {
  static_assert(sizeof(T) <= std::numeric_limits<uint32_t>::max());
  TrackedAllocator<T> typed{alloc};
  auto* p = typed.allocate(1);
  absl::Cleanup release = [&] { typed.deallocate(p, 1); };
  construct(p);
  std::move(release).Cancel();
  return TrackedUniquePtr<T>{p, TrackedDelete{.budget = &alloc.Budget(),
                                              .size = sizeof(T),
                                              .alignment = alignof(T)}};
}

}  // namespace detail

template<typename T, typename... Args>
TrackedUniquePtr<T> MakeTrackedUnique(TrackedAllocator<> alloc,
                                      Args&&... args) {
  return detail::MakeTracked<T>(
    alloc, [&](T* p) { std::construct_at(p, std::forward<Args>(args)...); });
}

template<typename T>
TrackedUniquePtr<T> MakeTrackedUniqueForOverwrite(TrackedAllocator<> alloc) {
  return detail::MakeTracked<T>(alloc,
                                [](T* p) { ::new (static_cast<void*>(p)) T; });
}

template<typename T>
TrackedUniquePtr<T> MakeTrackedUniqueForOverwrite(TrackedAllocator<> alloc,
                                                  size_t count) {
  static_assert(std::is_unbounded_array_v<T>);
  using Element = std::remove_extent_t<T>;
  TrackedAllocator<Element> typed{alloc};
  auto* p = typed.allocate(count);
  absl::Cleanup release = [&] { typed.deallocate(p, count); };
  std::uninitialized_default_construct_n(p, count);
  std::move(release).Cancel();
  return TrackedUniquePtr<T>{
    p, TrackedArrayDelete{.budget = &alloc.Budget(), .count = count}};
}

}  // namespace irs
