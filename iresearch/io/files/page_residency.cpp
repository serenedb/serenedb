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

#include "iresearch/io/files/page_residency.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <span>
#include <utility>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/debug/fault_points.hpp"

#ifndef _WIN32
#include <sys/mman.h>
#include <sys/resource.h>
#include <unistd.h>
#endif

namespace duckdb {
namespace {

using Clock = std::chrono::steady_clock;

constexpr Clock::duration kRecently = std::chrono::seconds{1};

constinit std::atomic<Clock::time_point> gLastRead{Clock::time_point{}};

bool ReadWithin(Clock::duration time) noexcept {
  return Clock::now() - gLastRead.load(std::memory_order_relaxed) < time;
}

bool CountsAsRead() noexcept {
  return !ReadWithin(kRecently / 10) && !TaskScheduler::YieldsDisk();
}

void MarkRead() noexcept {
  gLastRead.store(Clock::now(), std::memory_order_relaxed);
}

}  // namespace

#ifndef _WIN32

namespace {

idx_t SystemPage() noexcept {
  static const idx_t page_size = static_cast<idx_t>(::sysconf(_SC_PAGESIZE));
  return page_size;
}

//! The start of the first page of [addr, addr + size) and the bytes from there
//! to its end
std::pair<uintptr_t, idx_t> PageRange(const void* addr, idx_t size) noexcept {
  const auto begin = reinterpret_cast<uintptr_t>(addr);
  const auto aligned = begin & ~(SystemPage() - 1);
  return {aligned, size + (begin - aligned)};
}

}  // namespace

#endif

bool PageResidency::IsResident(const void* addr, idx_t size) noexcept {
#ifndef _WIN32
  if (size == 0) {
    return true;
  }
  constexpr idx_t MAX_PAGES = 1024;
  const auto page = SystemPage();
  const auto range = PageRange(addr, size);
#ifdef __APPLE__
  char resident[MAX_PAGES];
#else
  unsigned char resident[MAX_PAGES];
#endif
  for (idx_t done = 0; done < range.second; done += MAX_PAGES * page) {
    const auto len = std::min(range.second - done, MAX_PAGES * page);
    if (::mincore(reinterpret_cast<void*>(range.first + done), len, resident) !=
          0 ||
        !absl::c_all_of(std::span(resident, (len + page - 1) / page),
                        [](unsigned char value) { return (value & 1) != 0; })) {
      return false;
    }
  }
  return true;
#else
  return false;
#endif
}

idx_t PageResidency::Query(const void* addr, idx_t size,
                           std::span<unsigned char> pages) noexcept {
#ifndef _WIN32
  if (size == 0) {
    return 0;
  }
  const auto page = SystemPage();
  const auto range = PageRange(addr, size);
#ifdef __APPLE__
  auto resident = reinterpret_cast<char*>(pages.data());
#else
  auto resident = pages.data();
#endif
  if ((range.second + page - 1) / page > pages.size() ||
      ::mincore(reinterpret_cast<void*>(range.first), range.second, resident) !=
        0) {
    return 0;
  }
  return page;
#else
  return 0;
#endif
}

void PageResidency::NoteRead(const void* addr, idx_t size) noexcept {
  if (CountsAsRead() &&
      !IsResident(addr, std::min(size, PollState::MIN_BYTES))) {
    MarkRead();
  }
}

bool PageResidency::ReadRecently() noexcept {
  SDB_IF_FAILURE("queries_read_from_disk") { return true; }
  return ReadWithin(kRecently);
}

void PageResidency::Invalidate() noexcept {
#ifndef _WIN32
  epoch.fetch_add(1, std::memory_order_relaxed);
#endif
}

bool PageResidency::PollNow() noexcept {
  auto& state = poll_state;
  state.trusted = 0;
  const auto before = Epoch();
#ifdef RUSAGE_THREAD
  rusage usage;
  if (::getrusage(RUSAGE_THREAD, &usage) != 0) {
    Invalidate();
  } else if (usage.ru_majflt != state.faults) {
    state.faults = usage.ru_majflt;
    Invalidate();
    if (CountsAsRead()) {
      MarkRead();
    }
  }
#else
  Invalidate();
#endif
  const auto current = Epoch();
  state.interval = std::exchange(state.epoch, current) != current
                     ? PollState::MIN_BYTES
                     : std::min(2 * state.interval, PollState::MAX_BYTES);
  return current != before;
}

void PageResidencyMap::Reset(idx_t pages_p) {
  pages = pages_p;
  bits = std::unique_ptr<std::atomic<uint64_t>[]>(
    new std::atomic<uint64_t>[(pages_p + BITS - 1) / BITS] {});
  epoch.store(0, std::memory_order_relaxed);
}

bool PageResidencyMap::Adopt(uint32_t epoch_p) const noexcept {
  auto current = epoch.load(std::memory_order_acquire);
  while (current != epoch_p) {
    if (current == CLEARING || current > epoch_p) {
      return false;
    }
    if (epoch.compare_exchange_weak(current, CLEARING,
                                    std::memory_order_acq_rel,
                                    std::memory_order_acquire)) {
      for (idx_t i = 0, n = (pages + BITS - 1) / BITS; i != n; ++i) {
        bits[i].store(0, std::memory_order_relaxed);
      }
      epoch.store(epoch_p, std::memory_order_release);
      return true;
    }
  }
  return true;
}

}  // namespace duckdb
