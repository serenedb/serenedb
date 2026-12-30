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

#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace irs {

class DriverLibrary {
 public:
  explicit DriverLibrary(void* handle, std::string path)
    : _handle{handle}, _path{std::move(path)} {}

  const std::string& Path() const noexcept { return _path; }

  void* RawSymbol(std::string_view name) const;

  template<typename F>
  F* Symbol(std::string_view name) const {
    return reinterpret_cast<F*>(RawSymbol(name));
  }

 private:
  void* _handle;
  std::string _path;
};

struct DriverSpec {
  std::string_view name;
  std::string_view env_var;
  std::span<const std::string_view> default_filenames;
  std::span<const std::string> search_directories;
  std::string_view install_hint;
  std::string (*verify)(const DriverLibrary& library,
                        std::string_view argument) = nullptr;
  std::string (*version)(const DriverLibrary& library,
                         std::string_view argument) = nullptr;
  std::string (*initialize)(const DriverLibrary& library,
                            std::string_view argument) = nullptr;
  std::string_view argument;
};

const DriverLibrary& LoadDriver(const DriverSpec& spec,
                                std::string_view configured_path = {});

struct DriverStatus {
  std::string name;
  std::string path;
  std::string version;
  bool initialized = false;
};

std::vector<DriverStatus> LoadedDrivers();

}  // namespace irs
