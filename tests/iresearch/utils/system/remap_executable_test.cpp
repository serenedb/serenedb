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

#include <absl/base/config.h>
#include <absl/debugging/symbolize.h>
#include <absl/strings/str_format.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cstddef>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "iresearch/utils/system/remap_executable.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

constexpr int kUnsupported = 77;

#if defined(ABSL_HAVE_ADDRESS_SANITIZER) || \
  defined(ABSL_HAVE_MEMORY_SANITIZER) || defined(ABSL_HAVE_THREAD_SANITIZER)
constexpr auto kCode = irs::RemapCode::Used;
#else
constexpr auto kCode = irs::RemapCode::All;
#endif

int RemapInChild(irs::RemapCode code, bool perf_map = false) {
  if (perf_map) {
    setenv("IRS_PERF_MAP", "1", 1);
  } else {
    unsetenv("IRS_PERF_MAP");
  }
  unsetenv("IRS_REMAP_EXECUTABLE");
  const auto remap = irs::RemapExecutable(code);
  if (remap.skipped == "not supported on this platform") {
    return kUnsupported;
  }
  if (remap.remapped == 0) {
    std::cerr << "remap skipped: " << remap.skipped << '\n';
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
  return written == perf_map ? 0 : 2;
}

int DisabledInChild() {
  setenv("IRS_REMAP_EXECUTABLE", "0", 1);
  const auto remap = irs::RemapExecutable(irs::RemapCode::All);
  return remap.remapped == 0 && remap.skipped == "disabled" ? 0 : 1;
}

bool FormatsThrowsAndCatches(size_t seed) {
  const std::string tail(seed % 64, 'y');
  const auto text = absl::StrFormat("x%d %s", seed, tail);
  try {
    return std::stoi(text) == 0;
  } catch (const std::invalid_argument&) {
    return text.ends_with(tail);
  }
}

int RemapUsedInChild() {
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
  if (const int code = RemapInChild(irs::RemapCode::Used); code != 0) {
    return code;
  }
  run();
  char name[256];
  const bool named =
    absl::Symbolize(reinterpret_cast<const void*>(&FormatsThrowsAndCatches),
                    name, sizeof(name));
  return right && named &&
             std::string_view{name}.contains("FormatsThrowsAndCatches")
           ? 0
           : 3;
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

void ExpectRemapped(int code) {
  if (code == kUnsupported) {
    GTEST_SKIP() << "only Linux remaps code";
  }
  EXPECT_EQ(code, 0);
}

TEST(RemapExecutableTest, RemappedCodeRuns) {
  ExpectRemapped(RunInChild([] { return RemapInChild(kCode); }));
}

TEST(RemapExecutableTest, UsedCodeIsRemappedUnderRunningThreads) {
#if defined(ABSL_HAVE_THREAD_SANITIZER)
  GTEST_SKIP() << "tsan starts no threads in a forked child";
#endif
  ExpectRemapped(RunInChild(RemapUsedInChild));
}

TEST(RemapExecutableTest, PerfMapNamesTheRemappedCode) {
  ExpectRemapped(RunInChild([] { return RemapInChild(kCode, true); }));
}

TEST(RemapExecutableTest, EnvironmentTurnsRemappingOff) {
  EXPECT_EQ(RunInChild(DisabledInChild), 0);
}

}  // namespace
