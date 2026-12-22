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

#include <absl/strings/str_format.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include "iresearch/utils/system/remap_executable.hpp"
#include <string>

#include "tests/iresearch/tests_shared.hpp"

namespace {

constexpr int kUnsupported = 77;
constexpr int kOtherThreads = 78;

int RemapInChild(bool perf_map) {
  if (perf_map) {
    setenv("IRS_PERF_MAP", "1", 1);
  } else {
    unsetenv("IRS_PERF_MAP");
  }
  unsetenv("IRS_REMAP_EXECUTABLE");
  const auto remap = irs::RemapExecutable(true, 1);
  if (remap.skipped == "not supported by this build") {
    return kUnsupported;
  }
  if (remap.skipped == "other threads are already running") {
    return kOtherThreads;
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
  const auto remap = irs::RemapExecutable(true, 1);
  return remap.remapped == 0 && remap.skipped == "disabled" ? 0 : 1;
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
    GTEST_SKIP() << "remapping is not compiled into this build";
  }
  if (code == kOtherThreads) {
    GTEST_SKIP() << "a forked child sees other threads, as under qemu-user";
  }
  EXPECT_EQ(code, 0);
}

TEST(RemapExecutableTest, RemappedCodeRuns) {
  ExpectRemapped(RunInChild([] { return RemapInChild(false); }));
}

TEST(RemapExecutableTest, PerfMapNamesTheRemappedCode) {
  ExpectRemapped(RunInChild([] { return RemapInChild(true); }));
}

TEST(RemapExecutableTest, EnvironmentTurnsRemappingOff) {
  EXPECT_EQ(RunInChild(DisabledInChild), 0);
}

}  // namespace
