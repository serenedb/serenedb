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

#include <absl/strings/str_cat.h>
#include <jemalloc/jemalloc.h>
#include <sys/mman.h>
#include <sys/resource.h>

#include <cstdint>
#include <cstdlib>
#include <string>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/memory/heap.hpp"

namespace duckdb {

static std::string PurgeArenaString(idx_t arena_idx) {
  return absl::StrCat("arena.", arena_idx, ".purge");
}

static void JemallocCTL(const char* name, void* old_ptr, size_t* old_len,
                        void* new_ptr, size_t new_len) {
  if (mallctl(name, old_ptr, old_len, new_ptr, new_len) != 0) {
#ifdef DEBUG
    throw InternalException("mallctl failed for setting \"%s\"", name);
#endif
  }
}

template<typename T>
static void SetJemallocCTL(const char* name, T& val) {
  JemallocCTL(name, nullptr, nullptr, &val, sizeof(T));
}

static void SetJemallocCTL(const char* name) {
  JemallocCTL(name, nullptr, nullptr, nullptr, 0);
}

template<typename T>
static T GetJemallocCTL(const char* name) {
  T result{};
  size_t len = sizeof(T);
  JemallocCTL(name, &result, &len, nullptr, 0);
  return result;
}

optional_idx Heap::DecayDelay() { return 1; }

bool Heap::SupportsFlush() { return true; }

void Heap::ThreadFlush(bool allocator_background_threads, idx_t threshold,
                       idx_t) {
  if (!allocator_background_threads &&
      GetJemallocCTL<uint64_t>("thread.peak.read") > threshold) {
    SetJemallocCTL("thread.tcache.flush");
    SetJemallocCTL("thread.peak.reset");
  }
}

void Heap::ThreadIdle() {
  SetJemallocCTL("thread.idle");
  SetJemallocCTL("thread.peak.reset");
}

void Heap::FlushAll() {
  SetJemallocCTL("thread.tcache.flush");
  const auto purge_arena = PurgeArenaString(MALLCTL_ARENAS_ALL);
  SetJemallocCTL(purge_arena.c_str());
  SetJemallocCTL("thread.peak.reset");
}

optional_idx Heap::UnpurgedBytes() {
  uint64_t epoch = 1;
  if (mallctl("epoch", nullptr, nullptr, &epoch, sizeof(epoch)) != 0) {
    return optional_idx();
  }
  size_t page = 0;
  size_t page_len = sizeof(page);
  if (mallctl("arenas.page", &page, &page_len, nullptr, 0) != 0) {
    return optional_idx();
  }
  idx_t pages = 0;
  for (const auto stat : {"pdirty", "pmuzzy"}) {
    const auto name =
      absl::StrCat("stats.arenas.", MALLCTL_ARENAS_ALL, ".", stat);
    size_t value = 0;
    size_t len = sizeof(value);
    if (mallctl(name.c_str(), &value, &len, nullptr, 0) != 0) {
      return optional_idx();
    }
    pages += value;
  }
  return pages * page;
}

void Heap::SetBackgroundThreads(bool enable) {
  SetJemallocCTL("background_thread", enable);
}

static void KeepFromMergingWithNextArena(void* reserved, size_t bytes) {
  const auto page = GetJemallocCTL<size_t>("arenas.page");
  const auto below = reinterpret_cast<uintptr_t>(reserved) - bytes / 2;
  mmap(reinterpret_cast<void*>(below / page * page), page, PROT_NONE,
       MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE | MAP_FIXED_NOREPLACE, -1,
       0);
}

void Heap::ReserveAddressSpace() {
  const char* const name = std::getenv("PROBE_SIDE");
  const char* const server = std::getenv("PROBE_SERVER");
  const std::string side = name     ? absl::StrCat("/sides/", name, "/")
                           : server ? std::string{server}
                                    : std::string{"/sides/both/"};
  if (!side.contains("/sides/reserve/") && !side.contains("/sides/both/") &&
      !side.contains("/sides/all/")) {
    return;
  }
  rlimit limit;
  if (getrlimit(RLIMIT_AS, &limit) != 0 || limit.rlim_cur != RLIM_INFINITY) {
    return;
  }
  const auto bytes = GetJemallocCTL<size_t>("opt.oversize_threshold");
  const auto arenas = GetJemallocCTL<unsigned>("opt.narenas");
  for (unsigned arena = 0; bytes != 0 && arena < arenas; ++arena) {
    auto* reserved = mallocx(bytes, MALLOCX_ARENA(arena) | MALLOCX_TCACHE_NONE);
    if (!reserved) {
      return;
    }
    KeepFromMergingWithNextArena(reserved, bytes);
    dallocx(reserved, MALLOCX_TCACHE_NONE);
    SetJemallocCTL(PurgeArenaString(arena).c_str());
  }
}

}  // namespace duckdb
