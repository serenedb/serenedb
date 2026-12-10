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

#include "init.h"

#include <absl/debugging/symbolize.h>
#include <absl/strings/ascii.h>
#include <fast_float/fast_float.h>
#include <fcntl.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <iresearch/common/local_file_system.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/crash_handler.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/remap_executable.hpp>
#include <iresearch/utils/string_utils.hpp>
#include <string>
#include <string_view>
#include <yaclib/log.hpp>

#define ZLIB_COMPAT
#include <functable.h>

namespace sdb::app {
namespace {

constexpr rlim_t kFdTarget = 65535;

// Raise the soft NOFILE limit up to min(kFdTarget, hard). Hard-limit bumps
// require CAP_SYS_RESOURCE on Linux, so we don't try; if the operator wants
// more, they raise the hard limit in systemd / ulimit before invoking us.
void RaiseFdLimit() {
  rlimit lim{};
  if (getrlimit(RLIMIT_NOFILE, &lim) != 0) {
    SDB_DEBUG(GENERAL, "getrlimit(RLIMIT_NOFILE) failed: ", strerror(errno));
    return;
  }
  const rlim_t target = std::min(kFdTarget, lim.rlim_max);
  if (lim.rlim_cur >= target) {
    return;
  }
  rlimit next = lim;
  next.rlim_cur = target;
  if (setrlimit(RLIMIT_NOFILE, &next) != 0) {
    SDB_DEBUG(GENERAL, "setrlimit(RLIMIT_NOFILE, ", target,
              ") failed: ", strerror(errno));
  }
}

void GrowFdTable() {
  rlimit lim{};
  if (getrlimit(RLIMIT_NOFILE, &lim) != 0 || lim.rlim_cur < 2) {
    return;
  }
  const auto last = static_cast<int>(std::min(lim.rlim_cur, kFdTarget) - 1);
  const int source = open("/dev/null", O_RDONLY | O_CLOEXEC);
  if (source < 0) {
    return;
  }
  const int reserved = fcntl(source, F_DUPFD_CLOEXEC, last);
  if (reserved >= 0) {
    close(reserved);
  }
  close(source);
}

void CheckMaxMapCount() {
  constexpr uint64_t kExpected = 262144;
  constexpr const char* kPath = "/proc/sys/vm/max_map_count";
  duckdb::LocalFileSystem fs;
  if (!fs.FileExists(kPath)) {
    return;
  }
  const auto s = irs::ReadWhole<std::string>(duckdb::QueryContext{}, fs, kPath);
  const auto trimmed = absl::StripAsciiWhitespace(s);
  uint64_t actual = 0;
  if (auto [p, ec] = fast_float::from_chars(
        trimmed.data(), trimmed.data() + trimmed.size(), actual);
      ec != std::errc{}) {
    return;
  }
  if (actual >= kExpected) {
    return;
  }
  SDB_WARN(STARTUP, "vm.max_map_count is ", actual,
           ", which is below the recommended minimum of ", kExpected,
           " for iresearch-backed indexes; large segment counts may fail "
           "to mmap. Run: sudo sysctl -w vm.max_map_count=",
           kExpected);
}

}  // namespace

void ReserveFileDescriptors() {
  RaiseFdLimit();
  const bool background = irs::SetAllocatorBackgroundThreads(false);
  GrowFdTable();
  if (background) {
    irs::SetAllocatorBackgroundThreads(true);
  }
}

void InitProcess(const char* argv0) {
  // Order matters:
  //   * FUNCTABLE_INIT            picks the zlib-ng dispatch (SIMD)
  //   * InitializeSymbolizer      lets the absl crash handler symbolize
  //   * YACLIB_INIT_DEBUG         routes yaclib's debug-asserts through us
  CheckMaxMapCount();
  auto status = [] {
    FUNCTABLE_INIT;
    return 0;
  }();
  SDB_VERIFY(status == 0);
  absl::InitializeSymbolizer(argv0);
  YACLIB_INIT_DEBUG([](std::string_view file, std::size_t line,
                       std::string_view func, std::string_view condition,
                       std::string_view message) noexcept {
    irs::CrashHandler::assertionFailure(file.data(), static_cast<int>(line),
                                        func.data(), condition.data(),
                                        message.data());
  });
}

}  // namespace sdb::app
