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
#include <bit>
#include <cstddef>
#include <cstdlib>
#include <duckdb/common/exception.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/string_util.hpp>
#include <duckdb/storage/buffer_manager.hpp>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/duckdb_engine.hpp"
#include "iresearch/utils/fault_hits.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

struct BudgetAllocatorData final : duckdb::PrivateAllocatorData {
  explicit BudgetAllocatorData(LocalBudget& budget) noexcept : budget{budget} {}

  LocalBudget& budget;
};

LocalBudget& BudgetOf(duckdb::PrivateAllocatorData* data) noexcept {
  return data->Cast<BudgetAllocatorData>().budget;
}

duckdb::data_ptr_t ChargedAllocate(duckdb::PrivateAllocatorData* data,
                                   duckdb::idx_t size) {
  auto& budget = BudgetOf(data);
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
  auto& budget = BudgetOf(data);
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

template<typename Allocate>
void* Tracked(LocalBudget& budget, size_t size, Allocate&& allocate) noexcept {
  try {
    budget.Charge(size);
    absl::Cleanup release = [&] { budget.Free(size); };
    void* p = allocate();
    if (!p) {
      return nullptr;
    }
    absl::Cleanup drop = [&] { std::free(p); };
    budget.Charge(malloc_usable_size(p) - size);
    std::move(drop).Cancel();
    std::move(release).Cancel();
    return p;
  } catch (const duckdb::OutOfMemoryException&) {
    return nullptr;
  }
}

duckdb::TempBufferPoolReservation ReserveMemory(duckdb::MemoryTag tag,
                                                size_t size) {
  SDB_IF_FAILURE("irs::ReserveMemory") {
    if (FaultHitFires("irs::ReserveMemory")) {
      throw duckdb::OutOfMemoryException(
        "failed to reserve memory data of size %s (fault point)",
        duckdb::StringUtil::BytesToHumanReadableString(size));
    }
  }
  auto* manager = DuckDBEngine::TrackingBufferManager();
  SDB_ENSURE(manager, "tracked memory is allocated while no engine runs");
  return manager->ReserveMemory(tag, size);
}

void FreeReservedMemory(duckdb::MemoryTag tag, size_t size) noexcept {
  if (auto* manager = DuckDBEngine::TrackingBufferManager()) {
    manager->FreeReservedMemory(tag, size);
  }
}

}  // namespace

void MemoryBudget::Charge(size_t bytes) {
  if (!TryAttach(bytes)) [[unlikely]] {
    Exceeded(bytes, Used());
  }
  absl::Cleanup undo = [&] { Detach(bytes); };
  auto room = ReserveMemory(kMemoryTag, bytes);
  room.size = 0;
  std::move(undo).Cancel();
}

void MemoryBudget::Free(size_t bytes) noexcept {
  Detach(bytes);
  FreeReservedMemory(kMemoryTag, bytes);
}

void MemoryBudget::Admit(size_t bytes) const {
  if (const auto used = Used(); used + bytes > Limit()) {
    Exceeded(bytes, used);
  }
  auto room = ReserveMemory(kMemoryTag, bytes);
}

void MemoryBudget::Exceeded(size_t bytes, size_t used) const {
  throw duckdb::OutOfMemoryException(
    "failed to allocate data of size %s (the session's memory limit: %s/%s "
    "used)",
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

void* TrackedMalloc(TrackedAllocator<> alloc, size_t size) noexcept {
  return Tracked(alloc.Budget(), size, [&] { return std::malloc(size); });
}

void* TrackedAlignedMalloc(TrackedAllocator<> alloc, size_t size,
                           size_t alignment) noexcept {
  SDB_ASSERT(std::has_single_bit(alignment));
  const auto bytes = (size + alignment - 1) & ~(alignment - 1);
  return Tracked(alloc.Budget(), bytes,
                 [&] { return std::aligned_alloc(alignment, bytes); });
}

void TrackedFree(TrackedAllocator<> alloc, void* p) noexcept {
  if (!p) {
    return;
  }
  alloc.Budget().Free(malloc_usable_size(p));
  std::free(p);
}

void* TrackedMallocHook(void* budget, size_t size) noexcept {
  return TrackedMalloc(TrackedAllocator<>{*static_cast<LocalBudget*>(budget)},
                       size);
}

void TrackedFreeHook(void* budget, void* p) noexcept {
  TrackedFree(TrackedAllocator<>{*static_cast<LocalBudget*>(budget)}, p);
}

void ThrowAllocationFailure(std::string_view message) {
  throw duckdb::OutOfMemoryException(std::string{message});
}

}  // namespace irs
