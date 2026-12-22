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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <cstring>
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {

class StatsArena {
 public:
  explicit StatsArena(duckdb::Allocator& allocator)
    : _arena{allocator, kInitialCapacity} {}

  byte_type* Allocate(size_t bytes) {
    SDB_ASSERT(bytes >= 1);
    byte_type* raw;
    {
      absl::MutexLock lock{&_mutex};
      raw = _arena.AllocateAligned(bytes);
    }
    std::memset(raw, 0, bytes);
    return raw;
  }

 private:
  static constexpr duckdb::idx_t kInitialCapacity = 128;

  absl::Mutex _mutex;
  duckdb::ArenaAllocator _arena ABSL_GUARDED_BY(_mutex);
};

}  // namespace irs
