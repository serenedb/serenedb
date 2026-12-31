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

#include <absl/functional/function_ref.h>

#include <span>

#include "iresearch/io/buffer/manager.hpp"
#include "server/remote/files/file_system.hpp"
#include "server/remote/files/s3/store.hpp"

namespace irs::httpfs::s3 {

class S3FileSystem final : public RemoteFileSystem {
 public:
  explicit S3FileSystem(duckdb::BufferManager& buffers) noexcept
    : _buffers{buffers} {}

  std::string GetName() const final { return "S3FileSystem"; }
  std::string_view ObjectName(
    const std::string& path,
    duckdb::optional_ptr<duckdb::FileOpener> opener) final;
  bool CanHandleFile(const std::string& path) final;

  void RemoveFile(const std::string& path,
                  duckdb::optional_ptr<duckdb::FileOpener> opener) final;
  void RemoveFiles(std::span<const std::string> paths,
                   duckdb::optional_ptr<duckdb::FileOpener> opener) final;
  void CopyFile(const std::string& source, const std::string& target,
                duckdb::optional_ptr<duckdb::FileOpener> opener) final;
  void MoveFile(const std::string& source, const std::string& target,
                duckdb::optional_ptr<duckdb::FileOpener> opener) final;
  void CreateDirectory(const std::string& directory,
                       duckdb::optional_ptr<duckdb::FileOpener> opener) final;
  bool CreateDirectoryExtended(
    const std::string& directory, const duckdb::CreateDirectoryOptions& options,
    duckdb::optional_ptr<duckdb::FileOpener> opener) final;
  void RemoveDirectory(const std::string& directory,
                       duckdb::optional_ptr<duckdb::FileOpener> opener) final;
  duckdb::FileExistence TryDirectoryExists(
    const std::string& directory,
    duckdb::optional_ptr<duckdb::FileOpener> opener,
    duckdb::optional_ptr<irs::pg::SqlErrorData> error) final;

 protected:
  std::unique_ptr<RemoteHandle> CreateHandle(
    const duckdb::OpenFileInfo& file, duckdb::FileOpenFlags flags,
    duckdb::optional_ptr<duckdb::FileOpener> opener) final;

  bool ListFilesExtended(
    const std::string& directory,
    absl::FunctionRef<void(duckdb::OpenFileInfo& info)> callback,
    duckdb::optional_ptr<duckdb::FileOpener> opener,
    const duckdb::ListFilesOptions& options) final {
    return List(directory, options.recursive, false, opener, callback);
  }
  bool SupportsListFilesExtended() const final { return true; }
  std::unique_ptr<duckdb::MultiFileList> GlobFilesExtended(
    const std::string& path, const duckdb::FileGlobInput& input,
    duckdb::optional_ptr<duckdb::FileOpener> opener) final;
  bool SupportsGlobExtended() const final { return true; }

 private:
  struct Target {
    Object object;
    std::shared_ptr<S3Store> store;
  };

  Target Open(const std::string& path,
              duckdb::optional_ptr<duckdb::FileOpener> opener) {
    return Open(path, opener, Resolve(opener, path));
  }
  Target Open(const std::string& path,
              duckdb::optional_ptr<duckdb::FileOpener> opener, Config config);
  bool List(const std::string& directory, bool recursive, bool markers,
            duckdb::optional_ptr<duckdb::FileOpener> opener,
            absl::FunctionRef<void(duckdb::OpenFileInfo&)> callback);

  duckdb::BufferManager& _buffers;
};

}  // namespace irs::httpfs::s3
