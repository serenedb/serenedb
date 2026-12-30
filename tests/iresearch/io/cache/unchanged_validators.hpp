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
#include <utility>

#include "iresearch/io/files/file_list.hpp"
#include "tests/iresearch/io/cache/caching_test_utils.hpp"

namespace duckdb::cache_test {

class UnchangedValidatorsFileSystem final : public tests::CacheLocalFileSystem {
 public:
  UnchangedValidatorsFileSystem(const std::filesystem::path& root,
                                bool has_tag_p)
    : tests::CacheLocalFileSystem{root}, has_tag(has_tag_p) {}

  std::string GetName() const final { return "UnchangedValidatorsFileSystem"; }
  FileMetadata Stats(FileHandle& handle) override {
    auto metadata = LocalFileSystem::Stats(handle);
    metadata.version_tag = VersionTag();
    metadata.last_modification_time = LastModified();
    return metadata;
  }

 protected:
  std::unique_ptr<MultiFileList> GlobFilesExtended(
    const std::string& path, const FileGlobInput& input,
    optional_ptr<FileOpener> opener) override {
    auto files =
      LocalFileSystem::GlobFilesExtended(path, input, opener)->GetAllFiles();
    for (auto& file : files) {
      auto& options = file.extended_info->options;
      options["etag"] = Value(VersionTag());
      options["last_modified"] = Value::TIMESTAMP(LastModified());
    }
    return std::make_unique<SimpleMultiFileList>(std::move(files));
  }

 private:
  std::string VersionTag() const { return has_tag ? "v1" : ""; }
  static timestamp_t LastModified() {
    return Timestamp::FromEpochSeconds(1700000000);
  }

  const bool has_tag;
};

}  // namespace duckdb::cache_test
