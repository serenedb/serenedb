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

#include "iresearch/storage/buffer/releasable_memory.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/no_destructor.h>
#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <utility>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {
namespace {

struct Holders {
  absl::Mutex mutex;
  irs::containers::FlatHashSet<ReleasableMemory*> all ABSL_GUARDED_BY(mutex);
  uint64_t freed ABSL_GUARDED_BY(mutex) = 0;
};

Holders& AllHolders() {
  static absl::NoDestructor<Holders> holders;
  return *holders;
}

}  // namespace

ReleasableMemory::ReleasableMemory(absl::AnyInvocable<void()> release)
  : _release{std::move(release)} {
  auto& holders = AllHolders();
  absl::MutexLock lock{&holders.mutex};
  holders.all.insert(this);
}

ReleasableMemory::~ReleasableMemory() {
  auto& holders = AllHolders();
  absl::MutexLock lock{&holders.mutex};
  holders.all.erase(this);
  holders.freed += _freeing.load(std::memory_order_relaxed);
}

bool ReleasableMemory::AwaitFreed() const {
  auto& holders = AllHolders();
  const TaskScheduler::BlockingScope blocking;
  absl::MutexLock lock{&holders.mutex};
  if (absl::c_none_of(holders.all, [](const auto* memory) {
        return memory->_freeing.load(std::memory_order_relaxed);
      })) {
    return false;
  }
  const auto is_over = [&, freed = holders.freed]()
                         ABSL_EXCLUSIVE_LOCKS_REQUIRED(holders.mutex) {
                           return Asked() || holders.freed != freed;
                         };
  holders.mutex.Await(absl::Condition(&is_over));
  return true;
}

idx_t ReleasableMemory::AskFor(idx_t missing) {
  auto& holders = AllHolders();
  absl::MutexLock lock{&holders.mutex};
  idx_t held = 0;
  idx_t coming = 0;
  for (const auto* memory : holders.all) {
    const auto bytes = memory->_bytes.load(std::memory_order_relaxed);
    held += bytes;
    coming += memory->Asked() ? bytes : 0;
  }
  if (held < missing) {
    return held;
  }
  while (coming < missing) {
    ReleasableMemory* largest = nullptr;
    idx_t most = 0;
    for (auto* memory : holders.all) {
      const auto bytes = memory->_bytes.load(std::memory_order_relaxed);
      if (bytes > most && !memory->Asked()) {
        largest = memory;
        most = bytes;
      }
    }
    if (!largest) {
      break;
    }
    coming += most;
    largest->_asked.store(true, std::memory_order_relaxed);
    if (largest->_release) {
      largest->_release();
    }
  }
  return held;
}

}  // namespace duckdb
