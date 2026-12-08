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
#include <duckdb/common/exception.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/string_util.hpp>

#include "iresearch/utils/assert.hpp"

namespace irs {
namespace {

struct BudgetAllocatorData final : duckdb::PrivateAllocatorData {
  explicit BudgetAllocatorData(BudgetRef budget) noexcept : budget{budget} {}

  BudgetRef budget;
};

BudgetRef BudgetOf(duckdb::PrivateAllocatorData* data) noexcept {
  return data->Cast<BudgetAllocatorData>().budget;
}

duckdb::data_ptr_t ChargedAllocate(duckdb::PrivateAllocatorData* data,
                                   duckdb::idx_t size) {
  const auto budget = BudgetOf(data);
  budget.Charge(size);
  absl::Cleanup release = [&] { budget.Free(size); };
  auto* p = duckdb::Allocator::DefaultAllocate(data, size);
  if (p) {
    std::move(release).Cancel();
  }
  return p;
}

void ChargedFree(duckdb::PrivateAllocatorData* data, duckdb::data_ptr_t p,
                 duckdb::idx_t size) {
  duckdb::Allocator::DefaultFree(data, p, size);
  BudgetOf(data).Free(size);
}

duckdb::data_ptr_t ChargedReallocate(duckdb::PrivateAllocatorData* data,
                                     duckdb::data_ptr_t p,
                                     duckdb::idx_t old_size,
                                     duckdb::idx_t size) {
  const auto budget = BudgetOf(data);
  if (size <= old_size) {
    auto* r = duckdb::Allocator::DefaultReallocate(data, p, old_size, size);
    if (r) {
      budget.Free(old_size - size);
    }
    return r;
  }
  budget.Charge(size - old_size);
  absl::Cleanup release = [&] { budget.Free(size - old_size); };
  auto* r = duckdb::Allocator::DefaultReallocate(data, p, old_size, size);
  if (r) {
    std::move(release).Cancel();
  }
  return r;
}

}  // namespace

void SharedBudget::Charge(size_t bytes) {
  Attach(bytes);
  if (_parent) {
    absl::Cleanup undo = [&] {
      _used.fetch_sub(bytes, std::memory_order_relaxed);
    };
    _parent->Charge(bytes);
    std::move(undo).Cancel();
  }
}

void SharedBudget::Free(size_t bytes) noexcept {
  for (auto* budget = this; budget; budget = budget->_parent) {
    SDB_ASSERT(bytes <= budget->Used());
    budget->_used.fetch_sub(bytes, std::memory_order_relaxed);
  }
}

void SharedBudget::Admit(size_t bytes) const {
  for (const auto* budget = this; budget; budget = budget->_parent) {
    budget->Check(bytes, budget->Used(), budget->Limit());
  }
}

void SharedBudget::Attach(size_t bytes) {
  const auto limit = Limit();
  auto used = _used.load(std::memory_order_relaxed);
  if (limit == kUnlimited) {
    Check(bytes, used, limit);
    _used.fetch_add(bytes, std::memory_order_relaxed);
    return;
  }
  do {
    Check(bytes, used, limit);
  } while (!_used.compare_exchange_weak(used, used + bytes,
                                        std::memory_order_relaxed));
}

void SharedBudget::Check(size_t bytes, size_t used, size_t limit) const {
  if (!_parent) {
    SDB_IF_FAILURE("irs::ReserveMemory") {
      throw duckdb::OutOfMemoryException(
        "failed to reserve memory data of size %s (fault point)",
        duckdb::StringUtil::BytesToHumanReadableString(bytes));
    }
  }
  if (bytes > limit || used > limit - bytes) [[unlikely]] {
    Exceeded(bytes, used);
  }
}

void SharedBudget::Exceeded(size_t bytes, size_t used) const {
  throw duckdb::OutOfMemoryException(
    "failed to allocate data of size %s (memory limit: %s/%s used)",
    duckdb::StringUtil::BytesToHumanReadableString(bytes),
    duckdb::StringUtil::BytesToHumanReadableString(used),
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

duckdb::Allocator DuckAllocator(TrackedAllocator<> alloc) {
  return duckdb::Allocator{
    ChargedAllocate, ChargedFree, ChargedReallocate,
    duckdb::make_uniq<BudgetAllocatorData>(alloc.Budget())};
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

struct CountedHeader {
  void* budget;
  size_t size;
};

size_t CountedOffset(size_t alignment) noexcept {
  return std::max(alignment, size_t{__STDCPP_DEFAULT_NEW_ALIGNMENT__});
}

void* CountedNew(size_t size, size_t alignment, TrackedAllocator<> alloc) {
  static_assert(sizeof(CountedHeader) <= __STDCPP_DEFAULT_NEW_ALIGNMENT__);
  const auto offset = CountedOffset(alignment);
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
  std::construct_at(reinterpret_cast<CountedHeader*>(object) - 1,
                    CountedHeader{.budget = budget.Opaque(), .size = total});
  return object;
}

void CountedDelete(void* p, size_t alignment) noexcept {
  if (!p) {
    return;
  }
  const auto header = *(static_cast<CountedHeader*>(p) - 1);
  auto* raw = static_cast<std::byte*>(p) - CountedOffset(alignment);
  if (alignment > __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
    ::operator delete(raw, header.size, std::align_val_t{alignment});
  } else {
    ::operator delete(raw, header.size);
  }
  BudgetRef::FromOpaque(header.budget).Free(header.size);
}

}  // namespace

void* Counted::operator new(size_t size, TrackedAllocator<> alloc) {
  return CountedNew(size, __STDCPP_DEFAULT_NEW_ALIGNMENT__, alloc);
}

void* Counted::operator new(size_t size, std::align_val_t alignment,
                            TrackedAllocator<> alloc) {
  return CountedNew(size, static_cast<size_t>(alignment), alloc);
}

void Counted::operator delete(void* p) noexcept {
  CountedDelete(p, __STDCPP_DEFAULT_NEW_ALIGNMENT__);
}

void Counted::operator delete(void* p, std::align_val_t alignment) noexcept {
  CountedDelete(p, static_cast<size_t>(alignment));
}

void Counted::operator delete(void* p, TrackedAllocator<>) noexcept {
  CountedDelete(p, __STDCPP_DEFAULT_NEW_ALIGNMENT__);
}

void Counted::operator delete(void* p, std::align_val_t alignment,
                              TrackedAllocator<>) noexcept {
  CountedDelete(p, static_cast<size_t>(alignment));
}

}  // namespace irs
