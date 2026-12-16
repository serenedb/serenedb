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

#include <absl/cleanup/cleanup.h>
#include <malloc.h>

#include <algorithm>
#include <cstddef>
#include <cstdlib>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/string_util.hpp>
#include <iresearch/parallel/task_scheduler.hpp>

#include "iresearch/utils/assert.hpp"

namespace irs {
namespace {

[[noreturn]] void ThrowBadAllocation(size_t size) {
  throw duckdb::OutOfMemoryException(
    "Failed to allocate block of %llu bytes (bad allocation)",
    static_cast<unsigned long long>(size));
}

void CheckAllocationSize(size_t size) {
  constexpr size_t kMaxAllocation = size_t{1} << 48;
  if (size >= kMaxAllocation) [[unlikely]] {
    throw duckdb::InternalException(
      "Requested allocation size of %llu is out of range - maximum "
      "allocation size is %llu",
      static_cast<unsigned long long>(size),
      static_cast<unsigned long long>(kMaxAllocation));
  }
}

size_t Clamped(size_t used) noexcept {
  return static_cast<int64_t>(used) < 0 ? 0 : used;
}

}  // namespace

void SharedBudget::Charge(size_t bytes) {
  size_t missing = 0;
  while (auto* full = ChargeParent(bytes, missing)) {
    if (bytes > full->Limit() || !full->Reclaim(missing)) [[unlikely]] {
      full->Exceeded(bytes);
    }
  }
}

size_t SharedBudget::TryCharge(size_t bytes) {
  size_t missing = 0;
  return ChargeParent(bytes, missing) ? missing : 0;
}

SharedBudget* SharedBudget::ChargeParent(size_t bytes, size_t& missing) {
  const auto slot = SlotIndex();
  auto* charged = this;
  absl::Cleanup undo = [&] {
    for (auto* budget = this; budget != charged; budget = budget->_parent) {
      budget->Cache(-static_cast<int64_t>(bytes), slot);
    }
  };
  for (; charged; charged = charged->_parent) {
    missing = charged->Take(bytes, slot);
    if (missing != 0) [[unlikely]] {
      return charged;
    }
  }
  std::move(undo).Cancel();
  return nullptr;
}

void SharedBudget::Overdraw(size_t bytes) noexcept {
  const auto slot = SlotIndex();
  for (auto* budget = this; budget; budget = budget->_parent) {
    budget->Cache(static_cast<int64_t>(bytes), slot);
  }
}

void SharedBudget::Free(size_t bytes) noexcept {
  const auto slot = SlotIndex();
  for (auto* budget = this; budget; budget = budget->_parent) {
    budget->Cache(-static_cast<int64_t>(bytes), slot);
  }
}

size_t SharedBudget::Used() const noexcept {
  auto used = _used.load(std::memory_order_relaxed);
  for (const auto& slot : _slots) {
    used += static_cast<size_t>(slot.bytes.load(std::memory_order_relaxed));
  }
  return Clamped(used);
}

size_t SharedBudget::Estimate() const noexcept {
  return Clamped(_used.load(std::memory_order_relaxed));
}

size_t SharedBudget::SlotIndex() noexcept {
  return duckdb::TaskScheduler::GetEstimatedCPUId() % kSlots;
}

size_t SharedBudget::Take(size_t bytes, size_t slot) {
  CheckFaultPoint(bytes);
  const auto limit = Limit();
  if (limit == kUnlimited || (bytes < static_cast<size_t>(kSlotFlush) &&
                              Fits(bytes, Estimate() + kSlack, limit))) {
    Cache(static_cast<int64_t>(bytes), slot);
    return 0;
  }
  if (TryTake(bytes, kSlack)) {
    return 0;
  }
  Settle();
  if (TryTake(bytes, 0)) {
    return 0;
  }
  const auto needed = Estimate() + bytes;
  return needed > limit ? needed - limit : 1;
}

bool SharedBudget::TryTake(size_t bytes, size_t slack) noexcept {
  auto used = _used.load(std::memory_order_relaxed);
  while (Fits(bytes, Clamped(used) + slack, Limit())) {
    if (_used.compare_exchange_weak(used, used + bytes,
                                    std::memory_order_relaxed)) {
      return true;
    }
  }
  return false;
}

bool SharedBudget::Reclaim(size_t bytes) {
  auto* reclaimer = _reclaimer.load(std::memory_order_acquire);
  return reclaimer && reclaimer->ReclaimMemory(bytes);
}

void SharedBudget::Cache(int64_t delta, size_t slot) noexcept {
  if (delta >= kSlotFlush || delta <= -kSlotFlush) {
    _used.fetch_add(static_cast<size_t>(delta), std::memory_order_relaxed);
    return;
  }
  auto& cache = _slots[slot].bytes;
  const auto cached = cache.fetch_add(delta, std::memory_order_relaxed) + delta;
  if (cached >= kSlotFlush || cached <= -kSlotFlush) {
    _used.fetch_add(
      static_cast<size_t>(cache.exchange(0, std::memory_order_relaxed)),
      std::memory_order_relaxed);
  }
}

void SharedBudget::Settle() noexcept {
  for (auto& slot : _slots) {
    if (slot.bytes.load(std::memory_order_relaxed) != 0) {
      _used.fetch_add(
        static_cast<size_t>(slot.bytes.exchange(0, std::memory_order_relaxed)),
        std::memory_order_relaxed);
    }
  }
}

void SharedBudget::CheckFaultPoint(size_t bytes) const {
  if (this == &gRootBudget) {
    SDB_IF_FAILURE("irs::ReserveMemory") {
      throw duckdb::OutOfMemoryException(
        "failed to reserve memory data of size %s (fault point)",
        duckdb::StringUtil::BytesToHumanReadableString(bytes));
    }
  }
}

void SharedBudget::Exceeded(size_t bytes) const {
  throw duckdb::OutOfMemoryException(
    "failed to allocate data of size %s (%s/%s used)",
    duckdb::StringUtil::BytesToHumanReadableString(bytes),
    duckdb::StringUtil::BytesToHumanReadableString(Used()),
    duckdb::StringUtil::BytesToHumanReadableString(Limit()));
}

LocalBudget::~LocalBudget() {
  SDB_ASSERT(_used == 0);
  if (_held != 0) {
    _parent->Free(_held);
  }
}

LocalBudget& LocalBudget::operator=(LocalBudget&& other) noexcept {
  if (this != &other) {
    SDB_ASSERT(_used == 0);
    if (_held != 0) {
      _parent->Free(_held);
    }
    _parent = other._parent;
    _held = std::exchange(other._held, 0);
    _used = std::exchange(other._used, 0);
  }
  return *this;
}

void LocalBudget::Grow(size_t shortfall) {
  if (const auto step = std::min(_held, kMaxReserveStep); step > shortfall) {
    try {
      Take(step);
      return;
    } catch (const duckdb::OutOfMemoryException&) {
    }
  }
  Take(shortfall);
}

void LocalBudget::Take(size_t bytes) {
  _parent->Charge(bytes);
  _held += bytes;
}

void LocalBudget::Trim() noexcept {
  if (const auto spare = Available(); spare != 0) {
    _parent->Free(spare);
    _held = _used;
  }
}

byte_type* AllocateBytes(BudgetRef budget, size_t size) {
  CheckAllocationSize(size);
  budget.Charge(size);
  absl::Cleanup release = [&] noexcept { budget.Free(size); };
  auto* p = static_cast<byte_type*>(std::malloc(size));
  if (!p) [[unlikely]] {
    ThrowBadAllocation(size);
  }
  std::move(release).Cancel();
  return p;
}

void FreeBytes(BudgetRef budget, byte_type* p, size_t size) noexcept {
  if (!p) {
    return;
  }
  std::free(p);
  budget.Free(size);
}

byte_type* ReallocateBytes(BudgetRef budget, byte_type* p, size_t old_size,
                           size_t size) {
  if (!p) {
    return nullptr;
  }
  CheckAllocationSize(size);
  if (size <= old_size) {
    auto* r = static_cast<byte_type*>(std::realloc(p, size));
    if (!r) [[unlikely]] {
      ThrowBadAllocation(size);
    }
    budget.Free(old_size - size);
    return r;
  }
  const auto grown = size - old_size;
  budget.Charge(grown);
  absl::Cleanup release = [&] noexcept { budget.Free(grown); };
  auto* r = static_cast<byte_type*>(std::realloc(p, size));
  if (!r) [[unlikely]] {
    ThrowBadAllocation(size);
  }
  std::move(release).Cancel();
  return r;
}

void* TrackedAllocate(TrackedAllocator<> alloc, size_t size) {
  const auto budget = alloc.Budget();
  budget.Charge(size);
  absl::Cleanup release = [&] { budget.Free(size); };
  void* p = std::malloc(size);
  if (!p) {
    ThrowAllocationFailure("tracked allocation failed");
  }
  absl::Cleanup drop = [&] { std::free(p); };
  budget.Charge(malloc_usable_size(p) - size);
  std::move(drop).Cancel();
  std::move(release).Cancel();
  return p;
}

void* TrackedMalloc(TrackedAllocator<> alloc, size_t size) noexcept {
  try {
    return TrackedAllocate(alloc, size);
  } catch (const duckdb::OutOfMemoryException&) {
    return nullptr;
  }
}

void TrackedFree(TrackedAllocator<> alloc, void* p) noexcept {
  if (!p) {
    return;
  }
  alloc.Budget().Free(malloc_usable_size(p));
  std::free(p);
}

void* TrackedMallocHook(void* budget, size_t size) noexcept {
  return TrackedMalloc(TrackedAllocator<>{BudgetRef::FromOpaque(budget)}, size);
}

void TrackedFreeHook(void* budget, void* p) noexcept {
  TrackedFree(TrackedAllocator<>{BudgetRef::FromOpaque(budget)}, p);
}

void ThrowAllocationFailure(std::string_view message) {
  throw duckdb::OutOfMemoryException(std::string{message});
}

namespace {

struct ObjectHeader {
  void* budget;
  size_t size;
};

size_t ObjectOffset(size_t alignment) noexcept {
  return std::max(alignment, size_t{__STDCPP_DEFAULT_NEW_ALIGNMENT__});
}

void* AllocateObject(size_t size, size_t alignment, TrackedAllocator<> alloc) {
  static_assert(sizeof(ObjectHeader) <= __STDCPP_DEFAULT_NEW_ALIGNMENT__);
  const auto offset = ObjectOffset(alignment);
  const auto total = size + offset;
  const BudgetRef budget{alloc.Budget().Account()};
  budget.Charge(total);
  absl::Cleanup release = [&] noexcept { budget.Free(total); };
  auto* raw = static_cast<std::byte*>(
    alignment > __STDCPP_DEFAULT_NEW_ALIGNMENT__
      ? ::operator new(total, std::align_val_t{alignment})
      : ::operator new(total));
  std::move(release).Cancel();
  auto* object = raw + offset;
  std::construct_at(reinterpret_cast<ObjectHeader*>(object) - 1,
                    ObjectHeader{.budget = budget.Opaque(), .size = total});
  return object;
}

void FreeObject(void* p, size_t alignment) noexcept {
  if (!p) {
    return;
  }
  const auto header = *(static_cast<ObjectHeader*>(p) - 1);
  auto* raw = static_cast<std::byte*>(p) - ObjectOffset(alignment);
  if (alignment > __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
    ::operator delete(raw, header.size, std::align_val_t{alignment});
  } else {
    ::operator delete(raw, header.size);
  }
  BudgetRef::FromOpaque(header.budget).Free(header.size);
}

}  // namespace

void* Tracked::operator new(size_t size, TrackedAllocator<> alloc) {
  return AllocateObject(size, __STDCPP_DEFAULT_NEW_ALIGNMENT__, alloc);
}

void* Tracked::operator new(size_t size, std::align_val_t alignment,
                            TrackedAllocator<> alloc) {
  return AllocateObject(size, static_cast<size_t>(alignment), alloc);
}

void Tracked::operator delete(void* p) noexcept {
  FreeObject(p, __STDCPP_DEFAULT_NEW_ALIGNMENT__);
}

void Tracked::operator delete(void* p, std::align_val_t alignment) noexcept {
  FreeObject(p, static_cast<size_t>(alignment));
}

void Tracked::operator delete(void* p, TrackedAllocator<>) noexcept {
  FreeObject(p, __STDCPP_DEFAULT_NEW_ALIGNMENT__);
}

void Tracked::operator delete(void* p, std::align_val_t alignment,
                              TrackedAllocator<>) noexcept {
  FreeObject(p, static_cast<size_t>(alignment));
}

}  // namespace irs
