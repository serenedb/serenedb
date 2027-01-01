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

#include <filesystem>
#include <memory>
#include <string>
#include <string_view>

#include "iresearch/io/files/local_file_system.hpp"
#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/runtime/query_context.hpp"

namespace tests {

class CachingTestFile {
 public:
  explicit CachingTestFile(const std::filesystem::path& path,
                           std::string_view content)
    : _path{path.string()} {
    duckdb::LocalFileSystem local;
    const auto flags = duckdb::FileFlags::FILE_FLAGS_WRITE |
                       duckdb::FileFlags::FILE_FLAGS_FILE_CREATE;
    auto handle = local.OpenFile(_path, flags);
    // FileHandle::Write requires a mutable pointer even for read-only input.
    handle->Write(duckdb::QueryContext{}, const_cast<char*>(content.data()),
                  content.size(), 0);
    handle->Sync();
  }

  CachingTestFile(const CachingTestFile&) = delete;
  CachingTestFile& operator=(const CachingTestFile&) = delete;
  ~CachingTestFile() { duckdb::LocalFileSystem{}.TryRemoveFile(_path); }

  const std::string& Path() const { return _path; }

  duckdb::OpenFileInfo WithoutValidation() const {
    duckdb::OpenFileInfo info{_path};
    info.extended_info = std::make_shared<duckdb::ExtendedOpenFileInfo>();
    info.extended_info->options.emplace("validate_external_file_cache",
                                        duckdb::Value::BOOLEAN(false));
    return info;
  }

 private:
  std::string _path;
};

class CacheLocalFileSystem : public duckdb::LocalFileSystem {
 public:
  // Limit virtual filesystem routing to this TestBase directory.
  explicit CacheLocalFileSystem(const std::filesystem::path& directory)
    : _root{directory.string()} {}

  bool CanHandleFile(const std::string& path) final {
    return path.starts_with(_root);
  }

 private:
  std::string _root;
};

}  // namespace tests
