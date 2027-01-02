#pragma once

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <string_view>

namespace six {

inline const std::string_view guess = [] {
  const char* mode = std::getenv("SIX_GUESS");
  return std::string_view{mode ? mode : ""};
}();
inline bool CountsRows() {
  static const bool counts =
    guess.starts_with("tables") || guess.starts_with("merge") ||
    guess.starts_with("safe");
  return counts;
}

struct Event {
  uint64_t wall, cpu, system;
  int64_t arg;
  uint32_t tid, kind, faults, slept;
  char name[16];
};
static_assert(sizeof(Event) == 64);

constexpr size_t kMost = size_t{1} << 21;
inline std::atomic<size_t> count{0};

inline Event* const events = [] {
  const char* file = std::getenv("SIX_TRACE");
  if (!file) {
    return static_cast<Event*>(nullptr);
  }
  const int fd = ::open(file, O_RDWR | O_CREAT | O_TRUNC, 0644);
  if (fd < 0 || ::ftruncate(fd, kMost * sizeof(Event)) != 0) {
    return static_cast<Event*>(nullptr);
  }
  return static_cast<Event*>(::mmap(nullptr, kMost * sizeof(Event),
                                    PROT_READ | PROT_WRITE,
                                    MAP_SHARED | MAP_POPULATE, fd, 0));
}();

inline uint64_t Nanos(clockid_t clock) {
  timespec t;
  ::clock_gettime(clock, &t);
  return static_cast<uint64_t>(t.tv_sec) * 1000000000 +
         static_cast<uint64_t>(t.tv_nsec);
}

inline void Note(const char* name, uint32_t kind, int64_t arg = 0) {
  if (!events) {
    return;
  }
  const auto at = count.fetch_add(1, std::memory_order_relaxed);
  if (at >= kMost) {
    return;
  }
  static thread_local const auto tid =
    static_cast<uint32_t>(::syscall(SYS_gettid));
  rusage u;
  ::getrusage(RUSAGE_THREAD, &u);
  auto& e = events[at];
  e.cpu = Nanos(CLOCK_THREAD_CPUTIME_ID);
  e.system = static_cast<uint64_t>(u.ru_stime.tv_sec) * 1000000000 +
             static_cast<uint64_t>(u.ru_stime.tv_usec) * 1000;
  e.arg = arg;
  e.tid = tid;
  e.kind = kind;
  e.faults = static_cast<uint32_t>(u.ru_minflt);
  e.slept = static_cast<uint32_t>(u.ru_nvcsw);
  std::strncpy(e.name, name, sizeof(e.name) - 1);
  e.wall = Nanos(CLOCK_MONOTONIC);
}

inline thread_local int64_t blocks_made = 0;
inline thread_local int64_t asks_made = 0;

inline thread_local bool may_share = true;

inline bool Shares(size_t radix_bits) {
  static const char* const mode = std::getenv("SIX_SHARE");
  return mode && (*mode == 'a' || radix_bits > 4) &&
         (*mode != 'p' || may_share);
}

struct Scope {
  explicit Scope(const char* name, int64_t arg = 0) : name{name} {
    Note(name, 0, arg);
  }
  Scope(const Scope&) = delete;
  Scope& operator=(const Scope&) = delete;
  ~Scope() { Note(name, 1); }
  const char* name;
};

}  // namespace six
