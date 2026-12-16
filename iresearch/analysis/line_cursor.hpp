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

#pragma once

#include <cstddef>
#include <string_view>

namespace irs {

struct LineCursor {
  std::string_view rest;
  size_t number = 0;
  bool done = false;

  bool Next(std::string_view& line) noexcept {
    if (done) {
      return false;
    }
    const auto end = rest.find('\n');
    line = rest.substr(0, end);
    if (end == std::string_view::npos) {
      done = true;
    } else {
      rest.remove_prefix(end + 1);
    }
    ++number;
    if (line.ends_with('\r')) {
      line.remove_suffix(1);
    }
    return true;
  }
};

}  // namespace irs
