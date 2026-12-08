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
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/no_destructor.h>

#include <cstddef>
#include <cstdint>
#include <duckdb/storage/buffer_manager.hpp>
#include <iresearch/search/detail/column_collector.hpp>
#include <iresearch/utils/arena_allocator.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/tracked.hpp>
#include <string_view>

inline irs::TrackedAllocator<> TestAccount() {
  return irs::TrackedAllocator<>{irs::gRootBudget};
}

inline irs::LocalBudget& TestBudget() {
  static absl::NoDestructor<irs::LocalBudget> budget{TestAccount()};
  return *budget;
}

inline irs::TrackedAllocator<> TestAlloc() {
  return irs::TrackedAllocator<>{TestBudget()};
}

inline irs::TrackedString TestString(std::string_view value = {}) {
  return irs::TrackedString{value, irs::TrackedAllocator<char>{TestAccount()}};
}

inline irs::TrackedBstring TestBytes(irs::bytes_view value = {}) {
  return irs::TrackedBstring{
    value, irs::TrackedAllocator<irs::byte_type>{TestAccount()}};
}

struct TestFetcherBudget {
  irs::LocalBudget budget{TestAlloc()};
};

class TestFetcher : TestFetcherBudget, public irs::ColumnArgsFetcher {
 public:
  TestFetcher() : irs::ColumnArgsFetcher{irs::TrackedAllocator<>{budget}} {}
};

inline int64_t TrackedMemory() {
  return static_cast<int64_t>(irs::gRootBudget.Used());
}

class MemoryLimit {
 public:
  explicit MemoryLimit(size_t headroom) : _old{irs::gRootBudget.Limit()} {
    irs::gRootBudget.SetLimit(irs::gRootBudget.Used() + headroom);
  }
  ~MemoryLimit() { irs::gRootBudget.SetLimit(_old); }

 private:
  size_t _old;
};
