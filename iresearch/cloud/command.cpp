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

#include "iresearch/cloud/command.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/functional/any_invocable.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>
#include <fcntl.h>
#include <signal.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstdlib>
#include <iresearch/network/await.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <utility>

extern char** environ;

namespace irs::cloud {
namespace {

struct Outputs {
  struct Pipe {
    asio_ns::posix::stream_descriptor descriptor;
    std::string& sink;
    bool open = true;
  };

  void Drain() {
    for (auto& pipe : pipes) {
      while (pipe.open) {
        char buffer[4096];
        const auto read =
          ::read(pipe.descriptor.native_handle(), buffer, sizeof(buffer));
        if (read > 0) {
          pipe.sink.append(buffer, static_cast<size_t>(read));
        } else if (read < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
          break;
        } else if (read == 0 || errno != EINTR) {
          pipe.open = false;
        }
      }
    }
  }

  bool Open() const noexcept { return pipes[0].open || pipes[1].open; }

  void Arm() {
    for (auto& pipe : pipes) {
      if (!pipe.open) {
        continue;
      }
      ++waiting;
      pipe.descriptor.async_wait(asio_ns::posix::descriptor_base::wait_read,
                                 [this](const asio_ns::error_code&) {
                                   Cancel();
                                   if (--waiting == 0) {
                                     Finish();
                                   }
                                 });
    }
    if (waiting == 0) {
      Finish();
    }
  }

  void Expire() {
    expired = true;
    Cancel();
  }

  void Cancel() {
    for (auto& pipe : pipes) {
      asio_ns::error_code ignored;
      pipe.descriptor.cancel(ignored);
    }
  }

  void Finish() {
    done(expired ? asio_ns::error::operation_aborted : asio_ns::error_code{},
         0);
  }

  std::array<Pipe, 2> pipes;
  int waiting = 0;
  bool expired = false;
  absl::AnyInvocable<void(const asio_ns::error_code&, size_t)> done;
};

}  // namespace

CommandResult RunCommand(std::string_view command,
                         std::chrono::milliseconds timeout) {
  CommandResult result;
  int out[2] = {-1, -1};
  int err[2] = {-1, -1};
  absl::Cleanup close_pipes = [&] {
    for (int fd : {out[0], out[1], err[0], err[1]}) {
      if (fd >= 0) {
        ::close(fd);
      }
    }
  };
  const auto open_pipe = [](int (&fds)[2]) {
#ifdef __APPLE__
    return ::pipe(fds) == 0 && ::fcntl(fds[0], F_SETFD, FD_CLOEXEC) == 0 &&
           ::fcntl(fds[1], F_SETFD, FD_CLOEXEC) == 0;
#else
    return ::pipe2(fds, O_CLOEXEC) == 0;
#endif
  };
  if (!open_pipe(out) || !open_pipe(err)) {
    result.err = "could not create a pipe";
    return result;
  }
  posix_spawn_file_actions_t actions;
  posix_spawn_file_actions_init(&actions);
  absl::Cleanup destroy = [&] { posix_spawn_file_actions_destroy(&actions); };
  posix_spawn_file_actions_adddup2(&actions, out[1], STDOUT_FILENO);
  posix_spawn_file_actions_adddup2(&actions, err[1], STDERR_FILENO);
  posix_spawn_file_actions_addopen(&actions, STDIN_FILENO, "/dev/null",
                                   O_RDONLY, 0);
  const std::string text{command};
  char shell[] = "/bin/sh";
  char flag[] = "-c";
  char* argv[] = {shell, flag, const_cast<char*>(text.c_str()), nullptr};
  pid_t pid = 0;
  if (posix_spawn(&pid, shell, &actions, nullptr, argv, environ) != 0) {
    result.err = "could not start /bin/sh";
    return result;
  }
  ::close(out[1]);
  ::close(err[1]);
  out[1] = err[1] = -1;
  auto& io = Runtime::Get().IoPool().Next().Context();
  Outputs outputs{
    .pipes = {
      {{.descriptor = {io, std::exchange(out[0], -1)}, .sink = result.out},
       {.descriptor = {io, std::exchange(err[0], -1)}, .sink = result.err}}}};
  for (auto& pipe : outputs.pipes) {
    asio_ns::error_code ignored;
    pipe.descriptor.non_blocking(true, ignored);
  }
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  bool timed_out = false;
  while (true) {
    outputs.Drain();
    if (!outputs.Open()) {
      break;
    }
    timed_out = network::AwaitIo(
                  io.get_executor(),
                  [&](auto&& done) {
                    outputs.done = std::forward<decltype(done)>(done);
                    asio_ns::post(io, [&] { outputs.Arm(); });
                  },
                  [&] { outputs.Expire(); }, deadline)
                  .timed_out;
    if (timed_out) {
      break;
    }
  }
  if (timed_out) {
    ::kill(pid, SIGKILL);
  }
  int status = 0;
  {
    duckdb::TaskScheduler::BlockingScope blocking;
    while (::waitpid(pid, &status, 0) < 0 && errno == EINTR) {
    }
  }
  if (timed_out) {
    result.status = -1;
    result.err = absl::StrCat("timed out after ", timeout.count(), " ms");
  } else {
    result.status = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
  }
  return result;
}

std::string Env(const char* name) {
  const char* value = std::getenv(name);
  return value ? std::string{value} : std::string{};
}

std::optional<std::string> ReadFile(const std::string& path) {
  const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    return std::nullopt;
  }
  absl::Cleanup close_file = [&] { ::close(fd); };
  std::string content;
  char buffer[16 * 1024];
  while (true) {
    const auto read = ::read(fd, buffer, sizeof(buffer));
    if (read == 0) {
      return content;
    }
    if (read < 0) {
      if (errno == EINTR) {
        continue;
      }
      return std::nullopt;
    }
    content.append(buffer, static_cast<size_t>(read));
  }
}

std::string HomePath(std::string_view relative) {
  auto home = Env("HOME");
  if (home.empty()) {
    home = Env("USERPROFILE");
  }
  return absl::StrCat(home, "/", relative);
}

int64_t UnixNow() { return absl::ToUnixSeconds(absl::Now()); }

std::optional<int64_t> ParseTime(std::string_view text) {
  std::string value{text};
  if (absl::EndsWith(value, "UTC")) {
    value.replace(value.size() - 3, 3, "Z");
  }
  absl::Time time;
  std::string error;
  if (!absl::ParseTime(absl::RFC3339_full, value, &time, &error)) {
    return std::nullopt;
  }
  return absl::ToUnixSeconds(time);
}

}  // namespace irs::cloud
