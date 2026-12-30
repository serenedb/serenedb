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

#include "iresearch/io/buffer/releasable_memory.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdint>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb {
namespace {

struct Candidate {
  ReleasableMemory* memory;
  idx_t bytes;
};

struct Holders {
  absl::Mutex mutex{absl::kConstInit};
  ReleasableMemory* first ABSL_GUARDED_BY(mutex) = nullptr;
  irs::TrackedVector<Candidate> candidates ABSL_GUARDED_BY(mutex);
  uint64_t freed ABSL_GUARDED_BY(mutex) = 0;
  std::atomic<uint64_t> freeing{0};
};

constinit Holders gHolders;

}  // namespace

void ReleasableMemory::UpdateRegistration() noexcept {
  absl::MutexLock lock{&gHolders.mutex};
  if (_bytes.load(std::memory_order_relaxed)) {
    if (!_link) {
      _next = gHolders.first;
      if (_next) {
        _next->_link = &_next;
      }
      _link = &gHolders.first;
      gHolders.first = this;
    }
  } else {
    Unlink();
  }
}

void ReleasableMemory::Unlink() noexcept {
  if (_link) {
    *_link = _next;
    if (_next) {
      _next->_link = _link;
    }
    _link = nullptr;
  }
}

ReleasableMemory::~ReleasableMemory() {
  if (!_bytes.load(std::memory_order_relaxed) &&
      !_freeing.load(std::memory_order_relaxed)) {
    return;
  }
  absl::MutexLock lock{&gHolders.mutex};
  Unlink();
  if (_freeing.load(std::memory_order_relaxed)) {
    gHolders.freeing.fetch_sub(1, std::memory_order_relaxed);
    ++gHolders.freed;
  }
}

void ReleasableMemory::Free() noexcept {
  _asked.store(true, std::memory_order_relaxed);
  if (!_freeing.exchange(true, std::memory_order_relaxed)) {
    gHolders.freeing.fetch_add(1, std::memory_order_relaxed);
  }
}

bool ReleasableMemory::AwaitFreed() const {
  if (!gHolders.freeing.load(std::memory_order_relaxed)) {
    return false;
  }
  const TaskScheduler::BlockingScope blocking;
  absl::MutexLock lock{&gHolders.mutex};
  if (!gHolders.freeing.load(std::memory_order_relaxed)) {
    return false;
  }
  const auto is_over = [this, freed = gHolders.freed]()
                         ABSL_EXCLUSIVE_LOCKS_REQUIRED(gHolders.mutex) {
                           return Asked() || gHolders.freed != freed;
                         };
  gHolders.mutex.Await(absl::Condition(&is_over));
  return true;
}

void ReleasableMemory::Request() noexcept {
  _asked.store(true, std::memory_order_relaxed);
  if (_release) {
    _release(*this);
  }
}

idx_t ReleasableMemory::AskFor(idx_t missing) {
  absl::MutexLock lock{&gHolders.mutex};
  auto& candidates = gHolders.candidates;
  candidates.clear();
  idx_t held = 0;
  idx_t coming = 0;
  Candidate largest{};
  for (auto* memory = gHolders.first; memory; memory = memory->_next) {
    const auto bytes = memory->_bytes.load(std::memory_order_relaxed);
    held += bytes;
    if (coming >= missing || !bytes) {
      continue;
    }
    if (memory->Asked()) {
      coming += bytes;
      continue;
    }
    if (bytes > largest.bytes) {
      largest = {.memory = memory, .bytes = bytes};
    }
    if (largest.bytes < missing - coming) {
      candidates.emplace_back(memory, bytes);
    }
  }
  if (held < missing || coming >= missing) {
    return held;
  }
  if (largest.bytes >= missing - coming) {
    largest.memory->Request();
    return held;
  }
  const auto less = [](const Candidate& a, const Candidate& b) {
    return a.bytes < b.bytes;
  };
  absl::c_make_heap(candidates, less);
  while (coming < missing) {
    absl::c_pop_heap(candidates, less);
    const auto [memory, bytes] = candidates.back();
    candidates.pop_back();
    coming += bytes;
    memory->Request();
  }
  return held;
}

}  // namespace duckdb
