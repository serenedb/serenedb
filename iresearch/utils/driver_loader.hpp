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

// A vendor driver library (an ODBC driver manager, an ADBC driver, the Oracle
// client) is found and loaded only when a feature first needs it. The sources
// are searched in this order: the configured path the caller read from its
// setting, then env_var, then search_directories, then the platform's default
// search over default_filenames. A configured path naming a file is a pin:
// only that file is tried, and its failure is the error. A configured path
// naming a directory (searched for default_filenames), the environment
// variable (a list of files and directories separated by ':'), the search
// directories and the default search fall through to the next source, as
// PostgreSQL's dynamic_library_path does. verify runs before anything else may
// call into the library; version, when set, is recorded for
// sdb_loaded_drivers(); initialize runs at most once per process, under the
// loader's lock, for drivers that need single-threaded initialisation; each of
// them gets argument, what the caller knows about this library beyond its name.
// A loaded library is never unloaded: vendor drivers install atexit handlers
// and start threads that make dlclose unsafe, so pinning a different file after
// a successful load is an error, not a reload.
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
