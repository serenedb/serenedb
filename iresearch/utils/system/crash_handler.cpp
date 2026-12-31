////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include "iresearch/utils/system/crash_handler.hpp"

#include <absl/base/config.h>
#include <absl/debugging/failure_signal_handler.h>

#include <atomic>
#include <charconv>
#include <cstdlib>
#include <string_view>

#include "iresearch/utils/log/log.hpp"

namespace irs {
namespace {

// Server-state tag set by SetState ("starting"/"running"/"stopping"/...). The
// writerfn dereferences this from a signal handler, so callers must pass a
// pointer that stays alive for the rest of the process.
std::atomic<const char*> gStateString{nullptr};

// Writerfn for absl::InstallFailureSignalHandler. Each abseil-emitted line
// arrives here (plus a final nullptr-as-flush-hint). We route it via
// LogCrash (signal-safe write(2) to stderr) so it lands in the same stderr
// stream as our other crash records, prefixed with the server-state tag.
[[maybe_unused]] void CrashWriter(const char* data) noexcept {
  // absl uses a nullptr argument as a "flush" hint; nothing to flush here.
  if (!data) {
    return;
  }
  // Strip the trailing newline absl adds -- LogCrash re-appends one to match
  // the rest of our log lines.
  std::string_view sv{data};
  while (!sv.empty() && sv.back() == '\n') {
    sv.remove_suffix(1);
  }
  if (const char* state = gStateString.load(std::memory_order_relaxed);
      state && state[0] != '\0') {
    // Emit "[state=<tag>] " + abseil line as a single LogCrash call so they
    // share one "[FATAL] " header rather than producing two separate log lines.
    // LogCrash is signal-safe (write(2) to stderr, fixed-size stack buffer).
    log::LogCrash({"[state=", state, "] ", sv});
  } else {
    log::LogCrash({sv});
  }
}

}  // namespace

void CrashHandler::SetState(std::string_view state) {
  gStateString.store(state.data(), std::memory_order_relaxed);
}

[[noreturn]] void CrashHandler::assertionFailure(const char* file, int line,
                                                 const char* func,
                                                 const char* context,
                                                 std::string_view message) {
  // Format on the stack: "assertion failed in <file>:<line> [<func>]: <expr>
  // ; <message>". No heap touch -- this path is reachable from signal-adjacent
  // contexts via SDB_ASSERT, and LogCrash takes the async-signal-safe
  // write(2) route directly.
  char digits[24];
  const std::string_view line_text{
    digits, std::to_chars(digits, digits + sizeof(digits), line).ptr};
  log::LogCrash({
    "assertion failed in ",
    file ? file : "unknown",
    ":",
    line_text,
    func ? " [" : "",
    func ? func : "",
    func ? "]" : "",
    ": ",
    context ? context : "",
    message.empty() ? "" : " ; ",
    message,
  });

  // Raise SIGABRT -- absl::InstallFailureSignalHandler catches it and dumps
  // a symbolized stack trace before terminating the process.
  std::abort();
}

void CrashHandler::installCrashHandler() {
#if defined(ABSL_HAVE_ADDRESS_SANITIZER) || \
  defined(ABSL_HAVE_THREAD_SANITIZER) || defined(ABSL_HAVE_MEMORY_SANITIZER)
  // Under a sanitizer the runtime owns fatal-signal handling with an
  // async-signal-safe handler. absl's handler symbolizes in-signal
  // (__cxa_demangle -> malloc/realloc/free); when the fault happened with the
  // allocator lock held -- e.g. inside tsan's own mutex bookkeeping -- that
  // re-enters the lock and the process wedges instead of dying. So leave fatal
  // signals to the sanitizer; SIGTERM/SIGINT/SIGQUIT are still claimed later by
  // signals::InstallShutdownHandlers for graceful shutdown.
#else
  // absl::InitializeSymbolizer(argv[0]) is invoked from main() before we get
  // here, so the symbolizer is already up.
  absl::FailureSignalHandlerOptions options;
  options.symbolize_stacktrace = true;
  options.use_alternate_stack = true;
  options.alarm_on_failure_secs = 3;
  options.call_previous_handler = false;
  options.writerfn = &CrashWriter;
  absl::InstallFailureSignalHandler(options);
#endif
}

}  // namespace irs
