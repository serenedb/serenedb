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

#include <absl/algorithm/container.h>
#include <absl/base/config.h>
#include <absl/debugging/stacktrace.h>
#include <absl/debugging/symbolize.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iresearch/utils/huge_page_allocator.hpp>
#include <iresearch/utils/remap_executable.hpp>
#include <iresearch/utils/shared.hpp>
#include <iterator>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <vector>

#include "tests_shared.hpp"

#if defined(__linux__)
#include <linux/filter.h>
#include <linux/seccomp.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/syscall.h>

namespace {

bool FormatsThrowsAndCatches(size_t seed) {
  const std::string tail(seed % 64, 'y');
  const auto text = absl::StrFormat("x%d %s", seed, tail);
  try {
    return std::stoi(text) == 0;
  } catch (const std::invalid_argument&) {
    return text.ends_with(tail);
  }
}

std::string SymbolizedStack() {
  void* frames[64];
  const int depth = absl::GetStackTrace(frames, 64, 0);
  std::string names;
  for (int i = 0; i < depth; ++i) {
    char name[256];
    if (absl::Symbolize(frames[i], name, sizeof(name))) {
      absl::StrAppend(&names, name, "\n");
    }
  }
  return names;
}

IRS_NO_INLINE int MovesUnderRunningThreads() {
  unsetenv("IRS_REMAP_EXECUTABLE");
  std::atomic_size_t rounds{0};
  std::atomic_bool wrong{false};
  std::vector<std::jthread> threads;
  for (int i = 0; i < 4; ++i) {
    threads.emplace_back([&](std::stop_token stop) {
      while (!stop.stop_requested()) {
        if (!FormatsThrowsAndCatches(rounds.fetch_add(1))) {
          wrong = true;
        }
      }
    });
  }
  const auto run = [&] {
    for (const auto end = rounds + 1000; rounds < end;) {
      std::this_thread::yield();
    }
  };
  run();
  const auto moved = irs::RemapExecutable(true).moved;
  run();
  threads.clear();
  if (moved == 0) {
    return 1;
  }
  if (wrong) {
    return 2;
  }
  return SymbolizedStack().contains("MovesUnderRunningThreads") ? 0 : 3;
}

struct ListedCode {
  uintptr_t begin;
  uintptr_t end;
  irs::StartTable table;
};

ListedCode ListFourMegabytes() {
  const auto start = reinterpret_cast<uintptr_t>(__executable_start);
  const auto end = static_cast<uint16_t>(
    (reinterpret_cast<uintptr_t>(&FormatsThrowsAndCatches) - start) /
    irs::kStartBlock);
  const auto begin =
    static_cast<uint16_t>(end - (size_t{4} << 20) / irs::kStartBlock);
  return {.begin = start + begin * irs::kStartBlock,
          .end = start + end * irs::kStartBlock,
          .table = {.code_begin = begin,
                    .code_end = end,
                    .common = 1,
                    .count = 2,
                    .blocks = {0, end}}};
}

int MovesOnlyTheListedCode() {
  unsetenv("IRS_REMAP_EXECUTABLE");
  const auto [begin, end, table] = ListFourMegabytes();
  if (irs::RemapExecutable(false, table).moved != 0) {
    return 1;
  }
  if (irs::RemapExecutable(true, table).moved !=
      (end + irs::kHugePage - 1) / irs::kHugePage * irs::kHugePage -
        (begin + irs::kStartBlock - 1) / irs::kHugePage * irs::kHugePage) {
    return 2;
  }
  std::stop_source stopped;
  stopped.request_stop();
  if (irs::RemapExecutable(true, table, stopped.get_token()).moved != 0) {
    return 3;
  }
  return FormatsThrowsAndCatches(1) ? 0 : 4;
}

int WritesPerfMap() {
  setenv("IRS_PERF_MAP", "1", 1);
  unsetenv("IRS_REMAP_EXECUTABLE");
  if (irs::RemapExecutable(true).moved == 0) {
    return 1;
  }
  const std::filesystem::path map =
    absl::StrFormat("/tmp/perf-%d.map", getpid());
  std::string line;
  const bool written = std::getline(std::ifstream{map}, line).good();
  std::error_code ignored;
  if (std::filesystem::is_symlink(map, ignored)) {
    std::filesystem::remove(std::filesystem::read_symlink(map, ignored),
                            ignored);
  }
  std::filesystem::remove(map, ignored);
  return written ? 0 : 2;
}

int MovesNothing() {
  setenv("IRS_REMAP_EXECUTABLE", "0", 1);
  return irs::RemapExecutable(true).moved == 0 ? 0 : 1;
}

bool Refuse(int call, size_t argument, int value, int error) {
  sock_filter steps[] = {
    BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(seccomp_data, nr)),
    BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, static_cast<uint32_t>(call), 0, 3),
    BPF_STMT(BPF_LD | BPF_W | BPF_ABS,
             static_cast<uint32_t>(offsetof(seccomp_data, args) +
                                   argument * sizeof(uint64_t))),
    BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, static_cast<uint32_t>(value), 0, 1),
    BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ERRNO | static_cast<uint32_t>(error)),
    BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ALLOW)};
  const sock_fprog refuse{.len = std::size(steps), .filter = steps};
  return prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) == 0 &&
         prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, &refuse) == 0;
}

int StopsAtTheFirstRefusal() {
  unsetenv("IRS_REMAP_EXECUTABLE");
  if (!Refuse(SYS_mremap, 3, MREMAP_MAYMOVE | MREMAP_FIXED, EPERM)) {
    return 1;
  }
  const auto remap = irs::RemapExecutable(true);
  return remap.moved == 0 &&
             remap.stopped == std::generic_category().message(EPERM)
           ? 0
           : 2;
}

int ReadsTheListedCodeOnAnOldKernel() {
  constexpr int kPopulateRead = 22;
  const auto [begin, end, table] = ListFourMegabytes();
  const auto page = static_cast<size_t>(getpagesize());
  const auto mapped = [&] {
    std::vector<uint64_t> pages((end - begin) / page);
    std::ifstream{"/proc/self/pagemap", std::ios::binary}
      .seekg(static_cast<std::streamoff>(begin / page * sizeof(uint64_t)))
      .read(reinterpret_cast<char*>(pages.data()),
            static_cast<std::streamsize>(pages.size() * sizeof(uint64_t)));
    return static_cast<size_t>(absl::c_count_if(pages, [](uint64_t entry) {
             return entry >> 63 != 0;
           })) == pages.size();
  };
  if (mapped()) {
    return 1;
  }
  if (!Refuse(SYS_madvise, 2, kPopulateRead, EINVAL)) {
    return 2;
  }
  irs::RemapExecutable(false, table);
  return mapped() ? 0 : 3;
}

constexpr std::string_view kNoHugePages = "huge pages are switched off";

int MovesNothingWithoutHugePages() {
  unsetenv("IRS_REMAP_EXECUTABLE");
  prctl(PR_SET_THP_DISABLE, 1, 0, 0, 0);
  const auto remap = irs::RemapExecutable(true);
  return remap.moved == 0 && remap.stopped == kNoHugePages ? 0 : 1;
}

template<typename Child>
int RunInChild(Child child) {
  const pid_t pid = fork();
  if (pid == 0) {
    _exit(child());
  }
  int status = 0;
  if (pid == -1 || waitpid(pid, &status, 0) != pid || !WIFEXITED(status)) {
    return -1;
  }
  return WEXITSTATUS(status);
}

class RemapExecutableTest : public ::testing::Test {
 protected:
  void SetUp() final {
    if (RunInChild([] {
          return irs::RemapExecutable(true).stopped == kNoHugePages ? 1 : 0;
        }) == 1) {
      GTEST_SKIP() << kNoHugePages;
    }
  }
};

TEST_F(RemapExecutableTest, CodeMovesUnderRunningThreads) {
#if defined(ABSL_HAVE_THREAD_SANITIZER)
  GTEST_SKIP() << "tsan starts no threads in a forked child";
#endif
  EXPECT_EQ(RunInChild(MovesUnderRunningThreads), 0);
}

TEST_F(RemapExecutableTest, OnlyTheListedCodeMoves) {
  EXPECT_EQ(RunInChild(MovesOnlyTheListedCode), 0);
}

TEST_F(RemapExecutableTest, AnOldKernelReadsPageByPage) {
  EXPECT_EQ(RunInChild(ReadsTheListedCodeOnAnOldKernel), 0);
}

TEST_F(RemapExecutableTest, PerfMapNamesTheMovedCode) {
  EXPECT_EQ(RunInChild(WritesPerfMap), 0);
}

TEST_F(RemapExecutableTest, EnvironmentTurnsMovingOff) {
  EXPECT_EQ(RunInChild(MovesNothing), 0);
}

TEST_F(RemapExecutableTest, ARefusedMoveIsTheLast) {
  EXPECT_EQ(RunInChild(StopsAtTheFirstRefusal), 0);
}

TEST_F(RemapExecutableTest, NothingMovesWithoutHugePages) {
  EXPECT_EQ(RunInChild(MovesNothingWithoutHugePages), 0);
}

}  // namespace

#endif
