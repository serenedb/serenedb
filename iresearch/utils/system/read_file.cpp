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

#include "iresearch/utils/system/read_file.hpp"

#include <absl/cleanup/cleanup.h>
#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstddef>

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

}  // namespace irs
