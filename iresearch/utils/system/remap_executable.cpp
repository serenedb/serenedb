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

#include "iresearch/utils/system/remap_executable.hpp"

#include <absl/algorithm/container.h>
#include <absl/crc/crc32c.h>
#include <absl/debugging/internal/symbolize.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/helper.hpp"

#if defined(__linux__)
#include <cxxabi.h>
#include <elf.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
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

constexpr uintptr_t kHugePage = uintptr_t{2} << 20;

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

char* MapHugePages(size_t size) {
  void* const memory = mmap(nullptr, size + kHugePage, PROT_READ | PROT_WRITE,
                            MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (memory == MAP_FAILED) {
    return nullptr;
  }
  const auto before = -reinterpret_cast<uintptr_t>(memory) % kHugePage;
  auto* const pages = static_cast<char*>(memory) + before;
  munmap(memory, before);
  munmap(pages + size, kHugePage - before);
  madvise(pages, size, MADV_HUGEPAGE);
  return pages;
}

bool HasRun(int pagemap, uintptr_t code) {
  constexpr uint64_t kMapped = uint64_t{1} << 63;
  std::array<uint64_t, kHugePage / 4096> pages{};
  const auto page_size = static_cast<uintptr_t>(getpagesize());
  const auto size = kHugePage / page_size * sizeof(uint64_t);
  const auto read =
    pread(pagemap, pages.data(), size, code / page_size * sizeof(uint64_t));
  return read != static_cast<ssize_t>(size) ||
         absl::c_any_of(pages, [](uint64_t page) { return page & kMapped; });
}

std::string LastError() { return std::generic_category().message(errno); }

ExecutableRemap RemapText(const Mapping& text, RemapCode code,
                          absl::FunctionRef<bool()> stop) {
  const auto begin = duckdb::AlignValue<uintptr_t, kHugePage>(text.begin);
  const auto end = duckdb::AlignValueFloor<uintptr_t, kHugePage>(text.end);
  ExecutableRemap remap;
  auto* copy = MapHugePages(end - begin);
  if (!copy) {
    remap.skipped = LastError();
    return remap;
  }
  const int pagemap = open("/proc/self/pagemap", O_RDONLY | O_CLOEXEC);
  for (auto at = begin; at < end && !stop(); at += kHugePage) {
    if (code == RemapCode::Used && !HasRun(pagemap, at)) {
      continue;
    }
    std::memcpy(copy, reinterpret_cast<const void*>(at), kHugePage);
    __builtin___clear_cache(copy, copy + kHugePage);
    if (mprotect(copy, kHugePage, PROT_READ | PROT_EXEC) != 0 ||
        mremap(copy, kHugePage, kHugePage, MREMAP_MAYMOVE | MREMAP_FIXED,
               reinterpret_cast<void*>(at)) == MAP_FAILED) {
      remap.skipped = LastError();
      break;
    }
    copy += kHugePage;
    remap.remapped += kHugePage;
  }
  close(pagemap);
  munmap(copy, end - begin - remap.remapped);
  return remap;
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

void ReadExecutableByHugePages() {
#if defined(__linux__)
  const bool huge_page_is_2_mb = getpagesize() == 4096;
  for (const auto& mapping : ExecutableMappings(ExecutablePath())) {
    auto* const begin = reinterpret_cast<void*>(mapping.begin);
    const auto size = mapping.end - mapping.begin;
    if (huge_page_is_2_mb) {
      madvise(begin, size, MADV_HUGEPAGE);
    }
    if (mapping.exec) {
      mlock2(begin, size, MLOCK_ONFAULT);
    }
  }
#endif
}

ExecutableRemap RemapExecutable(
  [[maybe_unused]] RemapCode code,
  [[maybe_unused]] absl::FunctionRef<bool()> stop) {
  if (const char* env = std::getenv("IRS_REMAP_EXECUTABLE");
      env && std::string_view{env} == "0") {
    return {.skipped = "disabled"};
  }
#if defined(__linux__)
  const char* perf_map = std::getenv("IRS_PERF_MAP");
  const bool write_perf_map =
    perf_map && *perf_map && std::string_view{perf_map} != "0";
  const auto exe = ExecutablePath();
  const auto mappings = ExecutableMappings(exe);
  const auto text = absl::c_find_if(mappings, &Mapping::exec);
  if (text == mappings.end()) {
    return {.skipped = "cannot read the executable's mappings"};
  }
  absl::debugging_internal::RegisterFileMappingHint(
    reinterpret_cast<const void*>(text->begin),
    reinterpret_cast<const void*>(text->end), text->offset, exe.c_str());
  auto remap = RemapText(*text, code, stop);
  if (write_perf_map && remap.remapped != 0) {
    LinkPerfMap(exe, *text);
  }
  return remap;
#else
  return {.skipped = "not supported on this platform"};
#endif
}

}  // namespace irs
