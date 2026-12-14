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

#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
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

class SharedBudget {
 public:
  static constexpr size_t kUnlimited = std::numeric_limits<size_t>::max();

  constexpr SharedBudget() noexcept = default;
  explicit SharedBudget(size_t limit) noexcept;
  SharedBudget(SharedBudget& parent, size_t limit) noexcept
    : _parent{&parent}, _limit{limit} {}
  virtual ~SharedBudget() = default;

  SharedBudget(const SharedBudget&) = delete;
  SharedBudget& operator=(const SharedBudget&) = delete;

  void Charge(size_t bytes);
  void Free(size_t bytes) noexcept;

  size_t Used() const noexcept;
  size_t Limit() const noexcept {
    return _limit.load(std::memory_order_relaxed);
  }
  void SetLimit(size_t limit) noexcept {
    _limit.store(limit, std::memory_order_relaxed);
  }

 protected:
  void Overdraw(size_t bytes) noexcept;
  size_t Estimate() const noexcept;

  virtual bool Reclaim(size_t) { return false; }

 private:
  static constexpr size_t kSlots = 64;
  static constexpr int64_t kSlotFlush = int64_t{32} << 10;
  static constexpr size_t kSlack = kSlots * static_cast<size_t>(kSlotFlush);

  static size_t SlotIndex() noexcept;

  void Attach(size_t bytes, size_t slot);
  void Cache(int64_t delta, size_t slot) noexcept;
  void Settle() noexcept;
  void CheckFaultPoint(size_t bytes) const;
  [[noreturn]] void Exceeded(size_t bytes, size_t used) const;

  static bool Fits(size_t bytes, size_t used, size_t limit) noexcept {
    return bytes <= limit && used <= limit - bytes;
  }

  struct alignas(64) Slot {
    std::atomic<int64_t> bytes{0};
  };

  SharedBudget* _parent = nullptr;
  std::atomic_size_t _used{0};
  std::atomic_size_t _limit{kUnlimited};
  std::array<Slot, kSlots> _slots;
};

inline constinit SharedBudget gRootBudget;

inline SharedBudget::SharedBudget(size_t limit) noexcept
  : _parent{&gRootBudget}, _limit{limit} {}

template<typename T = void, typename Base = std::allocator<T>>
class TrackedAllocator;

class LocalBudget {
 public:
  constexpr explicit LocalBudget(SharedBudget& parent) noexcept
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

  SharedBudget& Parent() const noexcept { return *_parent; }

 private:
  static constexpr size_t kMaxReserveStep = size_t{1} << 20;
  static constexpr size_t kMaxSpare = 2 * kMaxReserveStep;

  size_t Available() const noexcept { return _held - _used; }
  void Grow(size_t shortfall);
  void Take(size_t bytes);

  SharedBudget* _parent;
  size_t _held = 0;
  size_t _used = 0;
};

class AllocatorBackend {
 public:
  explicit AllocatorBackend(SharedBudget& account) noexcept
    : _account{&account} {}

  virtual byte_type* AllocateData(size_t size) = 0;
  virtual void FreeData(byte_type* p, size_t size) noexcept = 0;
  virtual byte_type* ReallocateData(byte_type* p, size_t old_size,
                                    size_t size) = 0;

  SharedBudget& Account() const noexcept { return *_account; }

 protected:
  ~AllocatorBackend() = default;

 private:
  SharedBudget* _account;
};

class BudgetRef {
 public:
  BudgetRef(LocalBudget& budget) noexcept
    : _bits{std::bit_cast<uintptr_t>(&budget)} {}
  BudgetRef(SharedBudget& budget) noexcept
    : _bits{std::bit_cast<uintptr_t>(&budget) | kShared} {}
  BudgetRef(AllocatorBackend& backend) noexcept
    : _bits{std::bit_cast<uintptr_t>(&backend) | kBackend} {}

  void Charge(size_t bytes) const {
    if (IsLocal()) {
      Local().Charge(bytes);
    } else {
      Account().Charge(bytes);
    }
  }

  void Free(size_t bytes) const noexcept {
    if (IsLocal()) {
      Local().Free(bytes);
    } else {
      Account().Free(bytes);
    }
  }

  bool IsLocal() const noexcept { return (_bits & kKinds) == 0; }
  bool IsShared() const noexcept { return (_bits & kKinds) == kShared; }
  bool IsBackend() const noexcept { return (_bits & kKinds) == kBackend; }

  LocalBudget& Local() const noexcept {
    SDB_ASSERT(IsLocal());
    return *std::bit_cast<LocalBudget*>(_bits);
  }

  SharedBudget& Shared() const noexcept {
    SDB_ASSERT(IsShared());
    return *std::bit_cast<SharedBudget*>(_bits & ~kKinds);
  }

  AllocatorBackend& Backend() const noexcept {
    SDB_ASSERT(IsBackend());
    return *std::bit_cast<AllocatorBackend*>(_bits & ~kKinds);
  }

  SharedBudget& Account() const noexcept {
    if (IsShared()) {
      return Shared();
    }
    return IsBackend() ? Backend().Account() : Local().Parent();
  }

  void* Opaque() const noexcept { return std::bit_cast<void*>(_bits); }

  static BudgetRef FromOpaque(void* opaque) noexcept {
    return BudgetRef{std::bit_cast<uintptr_t>(opaque)};
  }

  friend bool operator==(BudgetRef, BudgetRef) noexcept = default;

 private:
  static constexpr uintptr_t kShared = 1;
  static constexpr uintptr_t kBackend = 2;
  static constexpr uintptr_t kKinds = kShared | kBackend;
  static_assert(alignof(LocalBudget) > kKinds);
  static_assert(alignof(SharedBudget) > kKinds);
  static_assert(alignof(AllocatorBackend) > kKinds);

  explicit BudgetRef(uintptr_t bits) noexcept : _bits{bits} {}

  uintptr_t _bits;
};

byte_type* AllocateBytes(BudgetRef budget, size_t size);
void FreeBytes(BudgetRef budget, byte_type* p, size_t size) noexcept;
byte_type* ReallocateBytes(BudgetRef budget, byte_type* p, size_t old_size,
                           size_t size);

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

  explicit TrackedAllocator(BudgetRef budget) noexcept : _budget{budget} {}
  explicit TrackedAllocator(LocalBudget& budget) noexcept : _budget{budget} {}
  explicit TrackedAllocator(SharedBudget& budget) noexcept : _budget{budget} {}
  explicit TrackedAllocator(AllocatorBackend& backend) noexcept
    : _budget{backend} {}

  template<typename U, typename Other>
  TrackedAllocator(const TrackedAllocator<U, Other>& other) noexcept
    : _budget{other.Budget()} {}

  T* allocate(size_t n) {
    static_assert(std::is_empty_v<Base>);
    const auto bytes = n * sizeof(T);
    _budget.Charge(bytes);
    absl::Cleanup release = [&] { _budget.Free(bytes); };
    auto* p = Base{}.allocate(n);
    std::move(release).Cancel();
    return p;
  }

  void deallocate(T* p, size_t n) noexcept {
    Base{}.deallocate(p, n);
    _budget.Free(n * sizeof(T));
  }

  template<typename U, typename... Args>
    requires(!std::is_same_v<Base, std::allocator<T>>)
  void construct(U* p, Args&&... args) {
    Base base;
    std::allocator_traits<Base>::construct(base, p,
                                           std::forward<Args>(args)...);
  }

  byte_type* AllocateData(size_t size) const {
    return AllocateBytes(_budget, size);
  }

  void FreeData(byte_type* p, size_t size) const noexcept {
    FreeBytes(_budget, p, size);
  }

  byte_type* ReallocateData(byte_type* p, size_t old_size, size_t size) const {
    return ReallocateBytes(_budget, p, old_size, size);
  }

  BudgetRef Budget() const noexcept { return _budget; }

  friend bool operator==(const TrackedAllocator& lhs,
                         const TrackedAllocator& rhs) noexcept {
    return lhs._budget == rhs._budget;
  }

 private:
  BudgetRef _budget;
};
// NOLINTEND

inline LocalBudget::LocalBudget(TrackedAllocator<> same_account) noexcept
  : _parent{&same_account.Budget().Account()} {}

inline TrackedAllocator<> GlobalAccount() noexcept {
  return TrackedAllocator<>{gRootBudget};
}

void* TrackedAllocate(TrackedAllocator<> alloc, size_t size);
void* TrackedMalloc(TrackedAllocator<> alloc, size_t size) noexcept;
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
  void* budget = nullptr;
  uint32_t size = 0;
  uint32_t alignment = __STDCPP_DEFAULT_NEW_ALIGNMENT__;

  template<typename T>
  void operator()(T* p) const noexcept {
    void* object = const_cast<void*>(MostDerived(p));
    std::destroy_at(p);
    if (alignment > __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
      ::operator delete(object, size, std::align_val_t{alignment});
    } else {
      ::operator delete(object, size);
    }
    BudgetRef::FromOpaque(budget).Free(size);
  }

 private:
  template<typename T>
  static const volatile void* MostDerived(T* p) noexcept {
    if constexpr (std::is_polymorphic_v<T>) {
      return dynamic_cast<const volatile void*>(p);
    } else {
      return p;
    }
  }
};

struct TrackedArrayDelete {
  void* budget = nullptr;
  size_t count = 0;

  template<typename T>
  void operator()(T* p) const noexcept {
    std::destroy_n(p, count);
    TrackedAllocator<T>{BudgetRef::FromOpaque(budget)}.deallocate(p, count);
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
  return TrackedUniquePtr<T>{p, TrackedDelete{.budget = alloc.Budget().Opaque(),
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

template<typename T, typename... Args>
TrackedUniquePtr<T> MakeTrackedObject(TrackedAllocator<> alloc,
                                      Args&&... args) {
  return MakeTrackedUnique<T>(alloc, alloc, std::forward<Args>(args)...);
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
    p, TrackedArrayDelete{.budget = alloc.Budget().Opaque(), .count = count}};
}

template<typename T, typename... Args>
T* NewTracked(TrackedAllocator<> alloc, Args&&... args) {
  static_assert(!std::is_polymorphic_v<T> || std::is_final_v<T>);
  TrackedAllocator<T> typed{alloc};
  auto* p = typed.allocate(1);
  absl::Cleanup release = [&] { typed.deallocate(p, 1); };
  std::construct_at(p, std::forward<Args>(args)...);
  std::move(release).Cancel();
  return p;
}

template<typename T>
void DeleteTracked(TrackedAllocator<> alloc, T* p) noexcept {
  if (p) {
    std::destroy_at(p);
    TrackedAllocator<T>{alloc}.deallocate(p, 1);
  }
}

struct TrackedOwnDelete {
  template<typename T>
  void operator()(T* p) const noexcept {
    DeleteTracked(TrackedAllocator<>{p->get_allocator()}, p);
  }
};

template<typename T>
using TrackedOwnedPtr = std::unique_ptr<T, TrackedOwnDelete>;

template<typename T, typename... Args>
TrackedOwnedPtr<T> MakeTrackedOwned(TrackedAllocator<> alloc, Args&&... args) {
  TrackedOwnedPtr<T> p{NewTracked<T>(alloc, std::forward<Args>(args)...)};
  SDB_ASSERT(TrackedAllocator<>{p->get_allocator()} == alloc);
  return p;
}

template<typename T, typename... Args>
std::shared_ptr<T> MakeTrackedShared(TrackedAllocator<> alloc, Args&&... args) {
  return std::allocate_shared<T>(TrackedAllocator<>{alloc.Budget().Account()},
                                 std::forward<Args>(args)...);
}

struct Tracked {
  static void* operator new(size_t size, TrackedAllocator<> alloc);
  static void* operator new(size_t size, std::align_val_t alignment,
                            TrackedAllocator<> alloc);
  static void* operator new(size_t, void* p) noexcept { return p; }
  static void operator delete(void* p) noexcept;
  static void operator delete(void* p, std::align_val_t alignment) noexcept;
  static void operator delete(void* p, TrackedAllocator<>) noexcept;
  static void operator delete(void* p, std::align_val_t alignment,
                              TrackedAllocator<>) noexcept;
  static void operator delete(void*, void*) noexcept {}
};

template<typename Base>
struct TrackedOf final : Base, Tracked {
  using Base::Base;
};

}  // namespace irs
