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

#include "iresearch/io/files/opener.hpp"
#include "iresearch/io/files/opener_file_system.hpp"
#include "iresearch/runtime/runtime.hpp"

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

class PermissiveOpener final : public duckdb::FileOpener {
 public:
  void CheckAccess(const std::string& /*path*/, duckdb::FileUse /*use*/) final {
  }
  duckdb::SettingLookupResult TryGetCurrentSetting(
    const duckdb::Identifier& /*key*/, duckdb::Value& /*result*/) final {
    return {};
  }
  duckdb::optional_ptr<duckdb::ClientContext> TryGetClientContext() final {
    return nullptr;
  }
  duckdb::Logger& GetLogger() const final {
    return irs::Runtime::Get().Logs().GlobalLogger();
  }
};

class OpenerFiles final : public duckdb::OpenerFileSystem {
 public:
  explicit OpenerFiles(duckdb::FileSystem& files) : _files{files} {}

  duckdb::FileSystem& GetFileSystem() const final { return _files; }
  duckdb::optional_ptr<duckdb::FileOpener> GetOpener() const final {
    return _opener;
  }

 private:
  duckdb::FileSystem& _files;
  mutable PermissiveOpener _opener;
};

}  // namespace tests
