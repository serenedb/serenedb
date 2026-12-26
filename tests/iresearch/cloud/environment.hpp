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

#include <absl/strings/str_cat.h>
#include <unistd.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace irs::cloud::test {

class Environment {
 public:
  Environment() = default;
  Environment(const Environment&) = delete;
  Environment& operator=(const Environment&) = delete;

  ~Environment() {
    for (auto it = _saved.rbegin(); it != _saved.rend(); ++it) {
      if (it->second) {
        ::setenv(it->first.c_str(), it->second->c_str(), 1);
      } else {
        ::unsetenv(it->first.c_str());
      }
    }
  }

  void Set(const std::string& name, const std::string& value) {
    Save(name);
    ::setenv(name.c_str(), value.c_str(), 1);
  }

  void Unset(const std::string& name) {
    Save(name);
    ::unsetenv(name.c_str());
  }

 private:
  void Save(const std::string& name) {
    const char* value = std::getenv(name.c_str());
    _saved.emplace_back(
      name, value ? std::optional<std::string>{value} : std::nullopt);
  }

  std::vector<std::pair<std::string, std::optional<std::string>>> _saved;
};

class Directory {
 public:
  Directory()
    : _path{std::filesystem::temp_directory_path() /
            absl::StrCat("cloud_test_", ::getpid(), "_", Next())} {
    std::filesystem::create_directories(_path);
  }

  ~Directory() {
    std::error_code error;
    std::filesystem::remove_all(_path, error);
  }

  std::string Write(const std::string& name, std::string_view content) const {
    const auto path = _path / name;
    std::filesystem::create_directories(path.parent_path());
    std::ofstream{path, std::ios::binary} << content;
    return path.string();
  }

  std::string Path(const std::string& name = {}) const {
    return (_path / name).string();
  }

 private:
  static int Next() {
    static int counter = 0;
    return ++counter;
  }

  std::filesystem::path _path;
};

}  // namespace irs::cloud::test
