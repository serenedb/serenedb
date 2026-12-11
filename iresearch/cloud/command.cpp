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
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <cstdlib>
#include <iresearch/parallel/task_scheduler.hpp>

extern char** environ;

namespace irs::cloud {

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
  if (::pipe2(out, O_CLOEXEC) != 0 || ::pipe2(err, O_CLOEXEC) != 0) {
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
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  duckdb::TaskScheduler::BlockingScope blocking;
  pollfd fds[] = {{out[0], POLLIN, 0}, {err[0], POLLIN, 0}};
  std::string* sinks[] = {&result.out, &result.err};
  int open = 2;
  bool timed_out = false;
  while (open != 0) {
    const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
      deadline - std::chrono::steady_clock::now());
    if (left.count() <= 0) {
      timed_out = true;
      break;
    }
    const int ready = ::poll(fds, 2, static_cast<int>(left.count()));
    if (ready < 0 && errno == EINTR) {
      continue;
    }
    if (ready <= 0) {
      timed_out = ready == 0;
      break;
    }
    for (int i = 0; i != 2; ++i) {
      if (fds[i].fd < 0 || fds[i].revents == 0) {
        continue;
      }
      char buffer[4096];
      const auto read = ::read(fds[i].fd, buffer, sizeof(buffer));
      if (read > 0) {
        sinks[i]->append(buffer, static_cast<size_t>(read));
      } else if (read == 0 || errno != EINTR) {
        fds[i].fd = -1;
        --open;
      }
    }
  }
  if (timed_out) {
    ::kill(pid, SIGKILL);
  }
  int status = 0;
  while (::waitpid(pid, &status, 0) < 0 && errno == EINTR) {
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
