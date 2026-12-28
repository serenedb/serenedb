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
#include <absl/functional/function_ref.h>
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
#include <iterator>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/huge_page_allocator.hpp"
#include "iresearch/utils/system/remap_executable.hpp"
#include "tests/iresearch/tests_shared.hpp"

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

void Refuse(int call, size_t argument, int value, int error) {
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
  ASSERT_EQ(0, prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0));
  ASSERT_EQ(0, prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, &refuse));
}

struct ListedCode {
  irs::StartTable table;
  uintptr_t begin;
  uintptr_t end;
};

ListedCode ListFourMegabytes() {
  constexpr uint16_t kBlocks = (4 << 20) / irs::kStartBlock;
  const auto start = reinterpret_cast<uintptr_t>(__executable_start);
  const auto end = static_cast<uint16_t>(
    (reinterpret_cast<uintptr_t>(&FormatsThrowsAndCatches) - start) /
    irs::kStartBlock);
  const auto begin = static_cast<uint16_t>(end - kBlocks);
  return {
    .table = {.code_begin = begin,
              .code_end = end,
              .common_count = 1,
              .count = 2,
              .blocks = {0, end}},
    .begin = duckdb::AlignValueFloor<uintptr_t, irs::kHugePage>(
      start + begin * irs::kStartBlock),
    .end = duckdb::AlignValue<uintptr_t, irs::kHugePage>(
      start + end * irs::kStartBlock),
  };
}

bool IsMapped(uintptr_t begin, uintptr_t end) {
  const auto page = static_cast<size_t>(getpagesize());
  std::vector<uint64_t> pages((end - begin) / page);
  std::ifstream{"/proc/self/pagemap", std::ios::binary}
    .seekg(static_cast<std::streamoff>(begin / page * sizeof(uint64_t)))
    .read(reinterpret_cast<char*>(pages.data()),
          static_cast<std::streamsize>(pages.size() * sizeof(uint64_t)));
  return absl::c_all_of(pages, [](uint64_t entry) { return entry >> 63 != 0; });
}

void RunInChild(absl::FunctionRef<void()> test) {
  const pid_t child = fork();
  if (child == 0) {
    unsetenv("IRS_REMAP_EXECUTABLE");
    test();
    _exit(::testing::Test::HasFailure() ? EXIT_FAILURE : EXIT_SUCCESS);
  }
  int status = 0;
  ASSERT_EQ(child, waitpid(child, &status, 0));
  EXPECT_EQ(0, status);
}

constexpr auto kNoHugePages = "huge pages are switched off";

class RemapExecutableTest : public ::testing::Test {
 protected:
  void SetUp() final {
    std::string modes;
    std::getline(std::ifstream{"/sys/kernel/mm/transparent_hugepage/enabled"},
                 modes);
    if (modes.empty() || modes.contains("[never]")) {
      GTEST_SKIP() << kNoHugePages;
    }
  }
};

TEST_F(RemapExecutableTest, CodeMovesUnderRunningThreads) {
#if defined(ABSL_HAVE_THREAD_SANITIZER)
  GTEST_SKIP() << "tsan starts no threads in a forked child";
#endif
  RunInChild([] {
    std::atomic_size_t rounds{0};
    std::atomic_bool right{true};
    std::vector<std::jthread> threads;
    for (int i = 0; i < 4; ++i) {
      threads.emplace_back([&](std::stop_token stop) {
        while (!stop.stop_requested()) {
          if (!FormatsThrowsAndCatches(rounds.fetch_add(1))) {
            right = false;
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
    EXPECT_NE(0, irs::RemapExecutable(true).moved);
    run();
    threads.clear();
    EXPECT_TRUE(right);
    EXPECT_TRUE(SymbolizedStack().contains("RunInChild"));
  });
}

TEST_F(RemapExecutableTest, OnlyTheListedCodeMoves) {
  RunInChild([] {
    const auto [table, begin, end] = ListFourMegabytes();
    std::stop_source stopped;
    stopped.request_stop();
    EXPECT_EQ(0, irs::RemapExecutable(false, table).moved);
    EXPECT_EQ(0, irs::RemapExecutable(true, table, stopped.get_token()).moved);
    EXPECT_EQ(end - begin, irs::RemapExecutable(true, table).moved);
    EXPECT_TRUE(FormatsThrowsAndCatches(1));
  });
}

TEST_F(RemapExecutableTest, AnOldKernelReadsPageByPage) {
  RunInChild([] {
    constexpr int kPopulateRead = 22;
    const auto [table, begin, end] = ListFourMegabytes();
    EXPECT_FALSE(IsMapped(begin, end));
    Refuse(SYS_madvise, 2, kPopulateRead, EINVAL);
    irs::RemapExecutable(false, table);
    EXPECT_TRUE(IsMapped(begin, end));
  });
}

TEST_F(RemapExecutableTest, PerfMapNamesTheMovedCode) {
  RunInChild([] {
    setenv("IRS_PERF_MAP", "1", 1);
    EXPECT_NE(0, irs::RemapExecutable(true).moved);
    const std::filesystem::path map =
      absl::StrFormat("/tmp/perf-%d.map", getpid());
    std::string line;
    EXPECT_TRUE(std::getline(std::ifstream{map}, line).good());
    std::error_code ignored;
    std::filesystem::remove(std::filesystem::read_symlink(map, ignored),
                            ignored);
    std::filesystem::remove(map, ignored);
  });
}

TEST_F(RemapExecutableTest, EnvironmentTurnsMovingOff) {
  RunInChild([] {
    setenv("IRS_REMAP_EXECUTABLE", "0", 1);
    EXPECT_EQ(0, irs::RemapExecutable(true).moved);
  });
}

TEST_F(RemapExecutableTest, ARefusedMoveIsTheLast) {
  RunInChild([] {
    Refuse(SYS_mremap, 3, MREMAP_MAYMOVE | MREMAP_FIXED, EPERM);
    const auto remap = irs::RemapExecutable(true);
    EXPECT_EQ(0, remap.moved);
    EXPECT_EQ(std::generic_category().message(EPERM), remap.stopped);
  });
}

TEST_F(RemapExecutableTest, NothingMovesWithoutHugePages) {
  RunInChild([] {
    prctl(PR_SET_THP_DISABLE, 1, 0, 0, 0);
    const auto remap = irs::RemapExecutable(true);
    EXPECT_EQ(0, remap.moved);
    EXPECT_EQ(kNoHugePages, remap.stopped);
  });
}

}  // namespace

#endif
