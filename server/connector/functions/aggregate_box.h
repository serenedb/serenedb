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

#include <duckdb/storage/arena_allocator.hpp>
#include <iresearch/utils/tracked.hpp>
#include <memory>
#include <utility>

namespace sdb::connector {

template<typename T>
struct AggregateBox {
  template<typename... Args>
  explicit AggregateBox(irs::MemoryBudget& session, Args&&... args)
    : budget{session}, data(Allocator(), std::forward<Args>(args)...) {}

  AggregateBox(const AggregateBox&) = delete;
  AggregateBox& operator=(const AggregateBox&) = delete;

  irs::TrackedAllocator<> Allocator() noexcept {
    return irs::TrackedAllocator<>{budget};
  }

  irs::LocalBudget budget;
  T data;
};

template<typename Box, typename... Args>
Box* EmplaceBox(duckdb::ArenaAllocator& arena, Args&&... args) {
  static_assert(alignof(Box) <= alignof(duckdb::idx_t));
  auto* memory = arena.AllocateAligned(sizeof(Box));
  return std::construct_at(reinterpret_cast<Box*>(memory),
                           std::forward<Args>(args)...);
}

template<typename T, typename... Args>
AggregateBox<T>* MakeBox(irs::MemoryBudget& session,
                         duckdb::ArenaAllocator& arena, Args&&... args) {
  return EmplaceBox<AggregateBox<T>>(arena, session,
                                     std::forward<Args>(args)...);
}

}  // namespace sdb::connector
