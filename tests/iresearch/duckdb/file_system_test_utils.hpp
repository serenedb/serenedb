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

#pragma once

#include <fstream>
#include <string>

namespace tests {

// Create the file independently of the URL handling under test.
inline void CreateDummyFile(const std::string& path) {
  const char* local = path.c_str();
  if (path.starts_with("file:///")) {
#ifdef _WIN32
    local += sizeof("file:///") - 1;
#else
    local += sizeof("file://") - 1;
#endif
  }
  std::ofstream file;
  file.exceptions(std::ios::failbit | std::ios::badbit);
  file.open(local);
  file << "I_AM_A_DUMMY\n";
  file.close();
}

}  // namespace tests
