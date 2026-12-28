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

#include "server/utils/lockfile.hpp"

#include <absl/status/status.h>
#include <absl/strings/str_cat.h>
#include <errno.h>
#include <fcntl.h>
#include <string.h>
#include <sys/file.h>
#include <unistd.h>

#include <string>

namespace sdb {

absl::StatusOr<FileLock> FileLock::Take(std::string_view path, Mode mode) {
  const std::string name{path};
  const int fd = ::open(name.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    const int error = errno;
    if (error == ENOENT) {
      return absl::NotFoundError(absl::StrCat("'", name, "' does not exist"));
    }
    return absl::InternalError(
      absl::StrCat("cannot open '", name, "': ", strerror(error)));
  }
  const bool shared = mode == Mode::Shared;
  if (flock(fd, (shared ? LOCK_SH : LOCK_EX) | LOCK_NB) == 0) {
    return FileLock{fd};
  }
  const int error = errno;
  ::close(fd);
  if (error == EWOULDBLOCK) {
    return absl::FailedPreconditionError(
      absl::StrCat("the server directory is in use: '", name, "' is locked by ",
                   shared ? "a running server"
                          : "a running server or a read-only attachment",
                   "; stop it first"));
  }
  return absl::InternalError(
    absl::StrCat("cannot lock '", name, "': ", strerror(error),
                 "; the file system may not support file locks"));
}

FileLock::~FileLock() {
  if (_fd >= 0) {
    ::close(_fd);
  }
}

}  // namespace sdb
