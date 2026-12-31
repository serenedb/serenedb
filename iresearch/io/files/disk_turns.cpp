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

#include "iresearch/io/files/disk_turns.hpp"

#include <algorithm>

#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/files/page_residency.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

namespace duckdb {

void DiskTurns::ReadsSlow(const void* address, idx_t bytes) noexcept {
  if (!PageResidency::IsResident(address,
                                 std::min(bytes, InputFile::HINT_CHUNK))) {
    Mark();
  }
}

void DiskTurns::Mark() noexcept {
  if (!TaskScheduler::YieldsDisk()) {
    _read.store(_turn.load(std::memory_order_relaxed),
                std::memory_order_relaxed);
  }
}

}  // namespace duckdb
