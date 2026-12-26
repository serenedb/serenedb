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

#include "iresearch/utils/remap_executable.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/config.h>
#include <absl/crc/crc32c.h>
#include <absl/debugging/internal/symbolize.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/shared.hpp"

#if defined(__linux__)
#include <cxxabi.h>
#include <dirent.h>
#include <elf.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

#if !defined(__FTLC__) && defined(__linux__) &&                             \
  (defined(__x86_64__) || defined(__aarch64__)) && defined(__OPTIMIZE__) && \
  !defined(__LLVM_INSTR_PROFILE_GENERATE) &&                                \
  !defined(ABSL_HAVE_ADDRESS_SANITIZER) &&                                  \
  !defined(ABSL_HAVE_THREAD_SANITIZER) && !defined(ABSL_HAVE_MEMORY_SANITIZER)
#define IRS_REMAP_EXECUTABLE 1
#if defined(__x86_64__)
#include <emmintrin.h>
#endif
#endif

#ifndef MADV_POPULATE_READ
#define MADV_POPULATE_READ 22
#endif

#if defined(__linux__)
extern "C" int JemallocControl(const char* name, void* old_value,
                               size_t* old_size, void* new_value,
                               size_t new_size) __asm__("mallctl")
  __attribute__((weak));
#endif

namespace irs {
namespace {

#if defined(__linux__)

struct Mapping {
  uintptr_t begin = 0;
  uintptr_t end = 0;
  uint64_t offset = 0;
  bool exec = false;
};

std::string ExecutablePath() {
  std::error_code ec;
  auto path = std::filesystem::read_symlink("/proc/self/exe", ec);
  return ec ? std::string{} : path.string();
}

std::vector<Mapping> ExecutableMappings(std::string_view exe) {
  std::vector<Mapping> mappings;
  if (exe.empty()) {
    return mappings;
  }
  std::ifstream maps{"/proc/self/maps"};
  std::string line;
  while (std::getline(maps, line)) {
    const auto path_at = line.find('/');
    if (path_at == std::string::npos ||
        line.compare(path_at, std::string::npos, exe) != 0) {
      continue;
    }
    const auto* const line_end = line.data() + line.size();
    uint64_t begin = 0;
    const auto [dash, begin_ec] =
      fast_float::from_chars(line.data(), line_end, begin, 16);
    if (begin_ec != std::errc{} || *dash != '-') {
      continue;
    }
    uint64_t end = 0;
    const auto [next, end_ec] =
      fast_float::from_chars(dash + 1, line_end, end, 16);
    if (end_ec != std::errc{} || *next != ' ' || next[1] != 'r' ||
        line_end - next < 7) {
      continue;
    }
    uint64_t offset = 0;
    if (fast_float::from_chars(next + 6, line_end, offset, 16).ec !=
        std::errc{}) {
      continue;
    }
    mappings.push_back({.begin = static_cast<uintptr_t>(begin),
                        .end = static_cast<uintptr_t>(end),
                        .offset = offset,
                        .exec = next[3] == 'x'});
  }
  return mappings;
}

size_t Populate(const Mapping& mapping) {
  const auto size = mapping.end - mapping.begin;
  if (madvise(reinterpret_cast<void*>(mapping.begin), size,
              MADV_POPULATE_READ) != 0) {
    return 0;
  }
  return size;
}

size_t Lock(const Mapping& mapping) {
  const auto size = mapping.end - mapping.begin;
  if (mlock(reinterpret_cast<void*>(mapping.begin), size) != 0) {
    return 0;
  }
  return size;
}

void ReadInParallel(std::span<const Mapping> mappings, size_t threads) {
  constexpr uintptr_t kChunk = uintptr_t{2} << 20;
  std::vector<Mapping> chunks;
  for (const auto& mapping : mappings) {
    irs::containers::ReserveMore(
      chunks, (mapping.end - mapping.begin + kChunk - 1) / kChunk);
    for (auto at = mapping.begin; at < mapping.end; at += kChunk) {
      chunks.push_back(
        {.begin = at, .end = std::min(at + kChunk, mapping.end)});
    }
  }
  std::atomic_size_t next{0};
  const auto read = [&] {
    for (auto chunk = next.fetch_add(1, std::memory_order_relaxed);
         chunk < chunks.size();
         chunk = next.fetch_add(1, std::memory_order_relaxed)) {
      Populate(chunks[chunk]);
    }
  };
  const auto count = std::min(threads, chunks.size());
  std::vector<std::jthread> helpers;
  helpers.reserve(count);
  for (size_t i = 1; i < count; ++i) {
    helpers.emplace_back(read);
  }
  read();
}

#endif

#if defined(IRS_REMAP_EXECUTABLE)

class ElfFile {
 public:
  ElfFile(const std::string& path, const Mapping& text) {
    const int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
      return;
    }
    struct stat file;
    if (fstat(fd, &file) == 0) {
      const auto size = static_cast<size_t>(file.st_size);
      if (void* data = mmap(nullptr, size, PROT_READ, MAP_PRIVATE, fd, 0);
          data != MAP_FAILED) {
        _file = {static_cast<const char*>(data), size};
      }
    }
    close(fd);
    const auto header = At<Elf64_Ehdr>(0, 1);
    if (header.empty() ||
        std::memcmp(header[0].e_ident, ELFMAG, SELFMAG) != 0 ||
        header[0].e_ident[EI_CLASS] != ELFCLASS64 ||
        header[0].e_phentsize != sizeof(Elf64_Phdr) ||
        header[0].e_shentsize != sizeof(Elf64_Shdr)) {
      return;
    }
    const auto segments = At<Elf64_Phdr>(header[0].e_phoff, header[0].e_phnum);
    const auto segment = absl::c_find_if(segments, [&](const Elf64_Phdr& load) {
      return load.p_type == PT_LOAD && load.p_offset <= text.offset &&
             text.offset < load.p_offset + load.p_filesz;
    });
    if (segment == segments.end()) {
      return;
    }
    _sections = At<Elf64_Shdr>(header[0].e_shoff, header[0].e_shnum);
    _bias = text.begin - (segment->p_vaddr + (text.offset - segment->p_offset));
    _valid = true;
  }

  ElfFile(const ElfFile&) = delete;
  ElfFile& operator=(const ElfFile&) = delete;

  ~ElfFile() {
    if (!_file.empty()) {
      munmap(const_cast<char*>(_file.data()), _file.size());
    }
  }

  bool Valid() const noexcept { return _valid; }
  uint64_t Bias() const noexcept { return _bias; }

  std::string PerfMap(const Mapping& text) const {
    const auto symtab = absl::c_find_if(
      _sections, [](const Elf64_Shdr& s) { return s.sh_type == SHT_SYMTAB; });
    if (symtab == _sections.end() || symtab->sh_link >= _sections.size()) {
      return {};
    }
    const auto& strtab = _sections[symtab->sh_link];
    const auto symbols =
      At<Elf64_Sym>(symtab->sh_offset, symtab->sh_size / sizeof(Elf64_Sym));
    const auto names = At<char>(strtab.sh_offset, strtab.sh_size);
    std::string lines;
    for (const auto& symbol : symbols) {
      const uint64_t at = symbol.st_value + _bias;
      if (ELF64_ST_TYPE(symbol.st_info) != STT_FUNC || symbol.st_size == 0 ||
          at < text.begin || at >= text.end || symbol.st_name >= names.size()) {
        continue;
      }
      const char* name = names.data() + symbol.st_name;
      int status = 0;
      char* demangled = abi::__cxa_demangle(name, nullptr, nullptr, &status);
      absl::StrAppendFormat(&lines, "%x %x %s\n", at, symbol.st_size,
                            status == 0 ? demangled : name);
      std::free(demangled);
    }
    return lines;
  }

 private:
  template<typename T>
  std::span<const T> At(uint64_t offset, uint64_t count) const noexcept {
    if (offset > _file.size() || count > (_file.size() - offset) / sizeof(T)) {
      return {};
    }
    return {reinterpret_cast<const T*>(_file.data() + offset), count};
  }

  std::string_view _file;
  std::span<const Elf64_Shdr> _sections;
  uint64_t _bias = 0;
  bool _valid = false;
};

bool WriteFile(const std::string& path, std::string_view data) {
  const int fd =
    open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (fd < 0) {
    return false;
  }
  while (!data.empty()) {
    const auto written = write(fd, data.data(), data.size());
    if (written <= 0) {
      break;
    }
    data.remove_prefix(static_cast<size_t>(written));
  }
  return close(fd) == 0 && data.empty();
}

void LinkPerfMap(const std::string& exe, const Mapping& text) {
  struct stat file{};
  const ElfFile elf{exe, text};
  if (!elf.Valid() || stat(exe.c_str(), &file) != 0) {
    return;
  }
  const auto path = absl::StrCat("irs-perf-", absl::ComputeCrc32c(exe), "-");
  const auto build = absl::StrFormat("%s%x-%x-%x-", path, file.st_ino,
                                     file.st_size, file.st_mtim.tv_sec);
  const auto cached = absl::StrFormat("/tmp/%s%x.map", build, elf.Bias());
  std::error_code ignored;
  for (const auto& entry :
       std::filesystem::directory_iterator{"/tmp", ignored}) {
    const auto name = entry.path().filename().string();
    if (name.starts_with(path) && name.ends_with(".map") &&
        entry.path() != cached) {
      std::filesystem::remove(entry.path(), ignored);
    }
  }
  if (access(cached.c_str(), R_OK) != 0) {
    const auto lines = elf.PerfMap(text);
    if (lines.empty()) {
      return;
    }
    const auto temp = absl::StrFormat("%s.%d", cached, getpid());
    if (!WriteFile(temp, lines) ||
        std::rename(temp.c_str(), cached.c_str()) != 0) {
      std::filesystem::remove(temp, ignored);
      return;
    }
  }
  const auto link = absl::StrFormat("/tmp/perf-%d.map", getpid());
  unlink(link.c_str());
  symlink(cached.c_str(), link.c_str());
}

size_t ThreadCount() {
  size_t count = 0;
  if (auto* dir = opendir("/proc/self/task")) {
    while (const auto* entry = readdir(dir)) {
      count += entry->d_name[0] != '.';
    }
    closedir(dir);
  }
  return count;
}

using RawSyscallFn = int64_t (*)(...);
using RemapStep3Fn = void (*)(void*, size_t, size_t);
using RemapStep2Fn = void (*)(void*, size_t, void*, RawSyscallFn, RemapStep3Fn);

#if defined(__x86_64__)
__attribute__((naked, __noinline__)) int64_t RawSyscall(...) {
  __asm__ __volatile__(R"(
    movq %%rdi,%%rax;
    movq %%rsi,%%rdi;
    movq %%rdx,%%rsi;
    movq %%rcx,%%rdx;
    movq %%r8,%%r10;
    movq %%r9,%%r8;
    movq 8(%%rsp),%%r9;
    syscall;
    ret
  )"
                       :
                       :
                       : "memory");
}

static_assert(SYS_munmap == 11);

__attribute__((naked, __noinline__)) void RemapStep3(void*, size_t, size_t) {
  __asm__ __volatile__(R"(
    subq %%rdx, (%%rsp);
    movl $11, %%eax;
    syscall;
    ret
  )"
                       :
                       :
                       : "memory");
}

IRS_FORCE_INLINE void CopyText(void* begin, const void* scratch, size_t size) {
  auto* __restrict dst = static_cast<__m128i*>(begin);
  const auto* __restrict src = static_cast<const __m128i*>(scratch);
  const auto* __restrict src_end =
    reinterpret_cast<const __m128i*>(static_cast<const char*>(scratch) + size);
  while (src < src_end) {
    _mm_storeu_si128(dst, _mm_loadu_si128(src));
    ++dst;
    ++src;
  }
}

IRS_FORCE_INLINE void SyncInstructions(const void*, size_t) {}
#else
__attribute__((naked, __noinline__)) int64_t RawSyscall(...) {
  __asm__ __volatile__(R"(
    mov x8, x0
    mov x0, x1
    mov x1, x2
    mov x2, x3
    mov x3, x4
    mov x4, x5
    mov x5, x6
    svc #0
    ret
  )"
                       :
                       :
                       : "memory");
}

static_assert(SYS_munmap == 215);

__attribute__((naked, __noinline__)) void RemapStep3(void*, size_t, size_t) {
  __asm__ __volatile__(R"(
    sub x30, x30, x2
    mov x8, #215
    svc #0
    ret
  )"
                       :
                       :
                       : "memory");
}

IRS_FORCE_INLINE void CopyText(void* begin, const void* scratch, size_t size) {
  auto* dst = static_cast<char*>(begin);
  const auto* src = static_cast<const char*>(scratch);
  const auto* const src_end = src + size;
  __asm__ __volatile__(R"(
  1:
    ldp q0, q1, [%[src]], #32
    stp q0, q1, [%[dst]], #32
    cmp %[src], %[end]
    b.lo 1b
  )"
                       : [src] "+r"(src), [dst] "+r"(dst)
                       : [end] "r"(src_end)
                       : "v0", "v1", "cc", "memory");
}

IRS_FORCE_INLINE void SyncInstructions(const void* begin, size_t size) {
  uint64_t ctr = 0;
  __asm__ __volatile__("mrs %0, ctr_el0" : "=r"(ctr));
  const auto start = reinterpret_cast<uintptr_t>(begin);
  const auto end = start + size;
  if ((ctr >> 28 & 1) == 0) {
    const uintptr_t line = uintptr_t{4} << (ctr >> 16 & 0xF);
    for (auto at = start & ~(line - 1); at < end; at += line) {
      __asm__ __volatile__("dc cvau, %0" : : "r"(at) : "memory");
    }
  }
  __asm__ __volatile__("dsb ish" : : : "memory");
  if ((ctr >> 29 & 1) == 0) {
    const uintptr_t line = uintptr_t{4} << (ctr & 0xF);
    for (auto at = start & ~(line - 1); at < end; at += line) {
      __asm__ __volatile__("ic ivau, %0" : : "r"(at) : "memory");
    }
    __asm__ __volatile__("dsb ish" : : : "memory");
  }
  __asm__ __volatile__("isb" : : : "memory");
}
#endif

__attribute__((__noinline__)) void RemapStep2(void* begin, size_t size,
                                              void* scratch,
                                              RawSyscallFn raw_syscall,
                                              RemapStep3Fn step3) {
  const int64_t offset =
    reinterpret_cast<intptr_t>(scratch) - reinterpret_cast<intptr_t>(begin);
  if (raw_syscall(int64_t{SYS_munmap}, begin, size) != 0) {
    return;
  }
  if (raw_syscall(int64_t{SYS_mmap}, begin, size,
                  int64_t{PROT_READ | PROT_WRITE},
                  int64_t{MAP_PRIVATE | MAP_ANONYMOUS | MAP_FIXED}, int64_t{-1},
                  int64_t{0}) == -1) {
    raw_syscall(int64_t{SYS_exit}, int64_t{1});
  }
  raw_syscall(int64_t{SYS_madvise}, begin, size, int64_t{MADV_HUGEPAGE});
  CopyText(begin, scratch, size);
  raw_syscall(int64_t{SYS_mprotect}, begin, size,
              int64_t{PROT_READ | PROT_EXEC});
  SyncInstructions(begin, size);
  step3(scratch, size, static_cast<size_t>(offset));
  __asm__ __volatile__("" : : : "memory");
}

__attribute__((__noinline__)) bool RemapStep1(void* begin, size_t size) {
  void* scratch = mmap(nullptr, size, PROT_READ | PROT_WRITE | PROT_EXEC,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (scratch == MAP_FAILED) {
    return false;
  }
  std::memcpy(scratch, begin, size);
  __builtin___clear_cache(static_cast<char*>(scratch),
                          static_cast<char*>(scratch) + size);
  const int64_t offset =
    reinterpret_cast<intptr_t>(scratch) - reinterpret_cast<intptr_t>(begin);
  const auto step2 = reinterpret_cast<RemapStep2Fn>(
    reinterpret_cast<intptr_t>(RemapStep2) + offset);
  const auto raw_syscall = reinterpret_cast<RawSyscallFn>(
    reinterpret_cast<intptr_t>(RawSyscall) + offset);
  step2(begin, size, scratch, raw_syscall, RemapStep3);
  return true;
}

bool RemapText(const Mapping& text) {
  sigset_t all;
  sigset_t saved;
  sigfillset(&all);
  pthread_sigmask(SIG_BLOCK, &all, &saved);
  const bool done =
    RemapStep1(reinterpret_cast<void*>(text.begin), text.end - text.begin);
  pthread_sigmask(SIG_SETMASK, &saved, nullptr);
  return done;
}

#endif

}  // namespace

bool SetAllocatorBackgroundThreads(bool enabled) {
#if defined(__linux__)
  if (!JemallocControl) {
    return false;
  }
  bool previous = false;
  size_t previous_size = sizeof(previous);
  return JemallocControl("background_thread", &previous, &previous_size,
                         &enabled, sizeof(enabled)) == 0 &&
         previous;
#else
  return false;
#endif
}

ExecutableRemap RemapExecutable(bool remap_text, size_t threads) {
  ExecutableRemap remap;
#if defined(__linux__)
  if (const char* env = std::getenv("IRS_REMAP_EXECUTABLE"); env && *env) {
    remap_text = std::string_view{env} != "0";
  }
  const char* perf_map = std::getenv("IRS_PERF_MAP");
  [[maybe_unused]] const bool write_perf_map =
    perf_map && *perf_map && std::string_view{perf_map} != "0";
  const auto exe = ExecutablePath();
  const auto mappings = ExecutableMappings(exe);
  if (mappings.empty()) {
    remap.skipped = "cannot read the executable's mappings";
    return remap;
  }
  ReadInParallel(mappings, threads);
  for (const auto& mapping : mappings) {
    if (!mapping.exec) {
      remap.populated += Populate(mapping);
    }
  }
  if (!remap_text) {
    remap.skipped = "disabled";
  }
#if defined(IRS_REMAP_EXECUTABLE)
  const bool background = remap_text && SetAllocatorBackgroundThreads(false);
  if (remap.skipped.empty() && ThreadCount() != 1) {
    remap.skipped = "other threads are already running";
  }
#else
  if (remap.skipped.empty()) {
    remap.skipped = "not supported by this build";
  }
#endif
  for (const auto& mapping : mappings) {
    if (!mapping.exec) {
      continue;
    }
#if defined(IRS_REMAP_EXECUTABLE)
    if (remap.skipped.empty()) {
      if (RemapText(mapping)) {
        absl::debugging_internal::RegisterFileMappingHint(
          reinterpret_cast<const void*>(mapping.begin),
          reinterpret_cast<const void*>(mapping.end), mapping.offset,
          exe.c_str());
        remap.remapped += mapping.end - mapping.begin;
        if (write_perf_map) {
          LinkPerfMap(exe, mapping);
        }
        continue;
      }
      remap.skipped = std::strerror(errno);
    }
#endif
    if (const auto locked = Lock(mapping); locked != 0) {
      remap.locked += locked;
      continue;
    }
    remap.populated += Populate(mapping);
  }
#if defined(IRS_REMAP_EXECUTABLE)
  if (background) {
    SetAllocatorBackgroundThreads(true);
  }
#endif
#else
  remap.skipped = "not supported on this platform";
#endif
  return remap;
}

}  // namespace irs
