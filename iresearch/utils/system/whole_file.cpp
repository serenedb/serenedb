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

#include "iresearch/utils/system/whole_file.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstddef>
#include <cstdio>

namespace irs {

std::optional<std::string> ReadFile(const std::string& path) {
  const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    return std::nullopt;
  }
  absl::Cleanup close_file = [&] {
    const int error = errno;
    ::close(fd);
    errno = error;
  };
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

bool WriteFile(const std::string& path, std::string_view content, mode_t mode) {
  const int fd =
    ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, mode);
  if (fd < 0) {
    return false;
  }
  while (!content.empty()) {
    const auto written = ::write(fd, content.data(), content.size());
    if (written < 0) {
      if (errno == EINTR) {
        continue;
      }
      break;
    }
    content.remove_prefix(static_cast<size_t>(written));
  }
  return ::close(fd) == 0 && content.empty();
}

bool ReplaceFile(const std::string& path, std::string_view content,
                 mode_t mode) {
  const auto temporary = absl::StrCat(path, ".", ::getpid());
  if (WriteFile(temporary, content, mode) &&
      ::rename(temporary.c_str(), path.c_str()) == 0) {
    return true;
  }
  ::unlink(temporary.c_str());
  return false;
}

}  // namespace irs
