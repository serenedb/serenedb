////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/memory/heap.hpp"

#if defined(__GLIBC__)
#include <malloc.h>

#include <atomic>
#include <limits>

#include "iresearch/utils/system/time_point.hpp"
#endif

namespace duckdb {
namespace {

void MallocTrim(idx_t pad) {
#if defined(__GLIBC__)
  static constexpr int64_t kIntervalMs = 100;
  static constexpr auto kTrimming = std::numeric_limits<int64_t>::max();
  static constinit std::atomic<int64_t> gNextTickMs{0};

  auto next_tick_ms = gNextTickMs.load(std::memory_order_relaxed);
  if (TimePoint::GetTickMs() < next_tick_ms ||
      !gNextTickMs.compare_exchange_strong(next_tick_ms, kTrimming,
                                           std::memory_order_relaxed)) {
    return;
  }
  malloc_trim(pad);
  gNextTickMs.store(TimePoint::GetTickMs() + kIntervalMs,
                    std::memory_order_relaxed);
#endif
}

}  // namespace

optional_idx Heap::DecayDelay() { return optional_idx(); }

bool Heap::SupportsFlush() {
#if defined(__GLIBC__)
  return true;
#else
  return false;
#endif
}

void Heap::ThreadFlush(bool, idx_t threshold, idx_t thread_count) {
  MallocTrim(thread_count * threshold);
}

void Heap::ThreadIdle() {}

void Heap::FlushAll() { MallocTrim(0); }

optional_idx Heap::UnpurgedBytes() { return optional_idx(); }

void Heap::SetBackgroundThreads(bool) {}

}  // namespace duckdb
