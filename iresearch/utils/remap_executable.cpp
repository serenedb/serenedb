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
#include <absl/base/attributes.h>
#include <absl/crc/crc32c.h>
#include <absl/debugging/internal/symbolize.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "iresearch/utils/huge_page_allocator.hpp"
#include "iresearch/utils/read_file.hpp"

#if defined(__linux__)
#include <cxxabi.h>
#include <elf.h>
#include <fcntl.h>
#include <link.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

#ifndef MADV_POPULATE_READ
#define MADV_POPULATE_READ 22
#endif

#if defined(__linux__)
extern "C" int JemallocControl(const char* name, void* old_value,
                               size_t* old_size, void* new_value,
                               size_t new_size) __asm__("mallctl")
  __attribute__((weak));

[[gnu::used, gnu::section(".data")]]
#endif
constinit irs::StartTable SdbStartTable{};

namespace irs {
namespace {

#if defined(__linux__)

struct Segment {
  uintptr_t begin = 0;
  uintptr_t end = 0;
  uint64_t offset = 0;
  bool exec = false;
};

struct Program {
  uintptr_t bias = 0;
  std::vector<Segment> segments;
};

Program LoadedProgram() {
  Program program;
  dl_iterate_phdr(
    [](dl_phdr_info* info, size_t, void* to) {
      auto& program = *static_cast<Program*>(to);
      program.bias = info->dlpi_addr;
      for (const auto& header : std::span{info->dlpi_phdr, info->dlpi_phnum}) {
        if (header.p_type == PT_LOAD) {
          const auto at = program.bias + header.p_vaddr;
          const auto before = at % static_cast<uintptr_t>(getpagesize());
          program.segments.push_back({.begin = at - before,
                                      .end = at + header.p_filesz,
                                      .offset = header.p_offset - before,
                                      .exec = (header.p_flags & PF_X) != 0});
        }
      }
      return 1;
    },
    &program);
  return program;
}

std::string ExecutablePath() {
  std::error_code ec;
  auto path = std::filesystem::read_symlink("/proc/self/exe", ec);
  return ec ? std::string{} : path.string();
}

bool HugePagesAllowed() {
  const auto modes = ReadFile("/sys/kernel/mm/transparent_hugepage/enabled");
  return modes && !modes->contains("[never]") &&
         prctl(PR_GET_THP_DISABLE, 0, 0, 0, 0) == 0;
}

uintptr_t RoundUpToHugePage(uintptr_t at) {
  return (at + kHugePage - 1) / kHugePage * kHugePage;
}

long CountWaits() {
  rusage usage{};
  getrusage(RUSAGE_THREAD, &usage);
  return usage.ru_nvcsw;
}

ABSL_ATTRIBUTE_NO_SANITIZE_ADDRESS
void Populate(uintptr_t begin, uintptr_t end) {
  if (madvise(reinterpret_cast<void*>(begin), end - begin,
              MADV_POPULATE_READ) != 0 &&
      errno == EINVAL) {
    for (; begin < end; begin += static_cast<uintptr_t>(getpagesize())) {
      static_cast<void>(*reinterpret_cast<const volatile char*>(begin));
    }
  }
}

bool MoveToHugePage(uintptr_t code) {
  auto* const pages =
    static_cast<char*>(mmap(nullptr, 2 * kHugePage, PROT_READ | PROT_WRITE,
                            MAP_PRIVATE | MAP_ANONYMOUS, -1, 0));
  if (pages == MAP_FAILED) {
    return false;
  }
  const auto before = -reinterpret_cast<uintptr_t>(pages) % kHugePage;
  auto* const copy = pages + before;
  if (before != 0) {
    munmap(pages, before);
  }
  munmap(copy + kHugePage, kHugePage - before);
  madvise(copy, kHugePage, MADV_HUGEPAGE);
  std::memcpy(copy, reinterpret_cast<const void*>(code), kHugePage);
  __builtin___clear_cache(copy, copy + kHugePage);
  if (mprotect(copy, kHugePage, PROT_READ | PROT_EXEC) == 0 &&
      mremap(copy, kHugePage, kHugePage, MREMAP_MAYMOVE | MREMAP_FIXED,
             reinterpret_cast<void*>(code)) != MAP_FAILED) {
    return true;
  }
  munmap(copy, kHugePage);
  return false;
}

class ElfFile {
 public:
  explicit ElfFile(const std::string& path) {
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
        header[0].e_shentsize != sizeof(Elf64_Shdr)) {
      return;
    }
    _sections = At<Elf64_Shdr>(header[0].e_shoff, header[0].e_shnum);
  }

  ElfFile(const ElfFile&) = delete;
  ElfFile& operator=(const ElfFile&) = delete;

  ~ElfFile() {
    if (!_file.empty()) {
      munmap(const_cast<char*>(_file.data()), _file.size());
    }
  }

  std::string PerfMap(const Segment& text, uintptr_t bias) const {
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
      const uint64_t at = symbol.st_value + bias;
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

void LinkPerfMap(const std::string& exe, const Segment& text, uintptr_t bias) {
  struct stat file{};
  if (stat(exe.c_str(), &file) != 0) {
    return;
  }
  const auto path = absl::StrCat("irs-perf-", absl::ComputeCrc32c(exe), "-");
  const auto build = absl::StrFormat("%s%x-%x-%x-", path, file.st_ino,
                                     file.st_size, file.st_mtim.tv_sec);
  const auto cached = absl::StrFormat("/tmp/%s%x.map", build, bias);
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
    const auto lines = ElfFile{exe}.PerfMap(text, bias);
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

ExecutableRemap RemapExecutable(bool remap_text, const StartTable& table,
                                std::stop_token stop) {
  ExecutableRemap remap;
#if defined(__linux__)
  if (const char* env = std::getenv("IRS_REMAP_EXECUTABLE"); env && *env) {
    remap_text = std::string_view{env} != "0";
  }
  const auto block = [](uintptr_t number) {
    return reinterpret_cast<uintptr_t>(__executable_start) +
           number * kStartBlock;
  };
  const auto ask = [](uintptr_t at) {
    madvise(reinterpret_cast<void*>(at), kStartBlock, MADV_WILLNEED);
  };
  for (uint32_t i = table.common; i < table.count; ++i) {
    ask(block(table.blocks[i]));
  }
  const auto program = LoadedProgram();
  const auto& text = *absl::c_find_if(program.segments, &Segment::exec);
  auto begin = text.begin;
  auto end = text.end;
  if (table.count != 0) {
    begin = std::max(begin, block(table.code_begin));
    end = std::min(end, RoundUpToHugePage(block(table.code_end)));
  }
  auto ahead = 2 * kStartBlock;
  const auto read = [&](uintptr_t from, uintptr_t until) {
    auto at = from - (from - block(0)) % kStartBlock;
    for (auto asked = at; at < until && !stop.stop_requested();
         at += kStartBlock) {
      for (; asked < std::min(until, at + ahead); asked += kStartBlock) {
        ask(asked);
      }
      const auto waits = CountWaits();
      Populate(std::max(from, at), std::min(until, at + kStartBlock));
      ahead = CountWaits() == waits
                ? std::min(ahead + kStartBlock, kHugePage)
                : std::max(ahead - kStartBlock, 2 * kStartBlock);
    }
  };
  if (table.count != 0 || remap_text) {
    read(begin, end);
    for (const auto& segment : program.segments) {
      if (!segment.exec) {
        read(segment.begin, segment.end);
      }
    }
  }
  const auto exe = ExecutablePath();
  if (!remap_text) {
    remap.stopped = "switched off";
  } else if (!HugePagesAllowed()) {
    remap.stopped = "huge pages are switched off";
  } else {
    absl::debugging_internal::RegisterFileMappingHint(
      reinterpret_cast<const void*>(text.begin),
      reinterpret_cast<const void*>(text.end), text.offset, exe.c_str());
    for (auto at = std::max(RoundUpToHugePage(text.begin),
                            (begin + kStartBlock - 1) / kHugePage * kHugePage);
         at + kHugePage <= end && remap.stopped.empty(); at += kHugePage) {
      if (stop.stop_requested()) {
        remap.stopped = "the server stops";
      } else if (MoveToHugePage(at)) {
        remap.moved += kHugePage;
      } else {
        remap.stopped = std::generic_category().message(errno);
      }
    }
  }
  mlock2(reinterpret_cast<const void*>(text.begin), text.end - text.begin,
         MLOCK_ONFAULT);
  const char* perf_map = std::getenv("IRS_PERF_MAP");
  if (remap.moved != 0 && perf_map && *perf_map &&
      std::string_view{perf_map} != "0") {
    LinkPerfMap(exe, text, program.bias);
  }
#else
  remap.stopped = "not supported on this platform";
#endif
  return remap;
}

}  // namespace irs
