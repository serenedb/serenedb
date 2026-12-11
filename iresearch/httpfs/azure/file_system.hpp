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

#include <iresearch/httpfs/azure/store.hpp>
#include <iresearch/httpfs/file_system.hpp>
#include <iresearch/main/extension/extension_loader.hpp>
#include <iresearch/storage/buffer_manager.hpp>

namespace irs::httpfs::azure {

inline constexpr uint64_t kBlockSize = uint64_t{8} << 20;
inline constexpr uint64_t kMaxBlockSize = uint64_t{4000} << 20;

class AzureFileSystem final : public RemoteFileSystem {
 public:
  AzureFileSystem(duckdb::BufferManager& buffers, Service service) noexcept
    : _buffers{buffers}, _service{service} {}

  std::string GetName() const final;
  bool CanHandleFile(const std::string& path) final;

  void RemoveFile(const std::string& path,
                  duckdb::optional_ptr<duckdb::FileOpener> opener) final;
  bool TryRemoveFile(const std::string& path,
                     duckdb::optional_ptr<duckdb::FileOpener> opener) final;
  void RemoveFiles(const duckdb::vector<std::string>& paths,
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
    duckdb::optional_ptr<duckdb::ErrorData> error) final;

 protected:
  duckdb::unique_ptr<RemoteHandle> CreateHandle(
    const duckdb::OpenFileInfo& file, duckdb::FileOpenFlags flags,
    duckdb::optional_ptr<duckdb::FileOpener> opener) final;

  bool ListFilesExtended(
    const std::string& directory,
    const std::function<void(duckdb::OpenFileInfo& info)>& callback,
    duckdb::optional_ptr<duckdb::FileOpener> opener,
    const duckdb::ListFilesOptions& options) final;
  bool SupportsListFilesExtended() const final { return true; }
  duckdb::unique_ptr<duckdb::MultiFileList> GlobFilesExtended(
    const std::string& path, const duckdb::FileGlobInput& input,
    duckdb::optional_ptr<duckdb::FileOpener> opener) final;
  bool SupportsGlobExtended() const final { return true; }
  http::Stats* StatsOf(QueryState& query,
                       duckdb::optional_ptr<duckdb::FileOpener> opener) final;

 private:
  std::shared_ptr<AzureStore> Open(
    const std::string& path, duckdb::optional_ptr<duckdb::FileOpener> opener);

  duckdb::BufferManager& _buffers;
  const Service _service;
};

void Register(duckdb::ExtensionLoader& loader);

}  // namespace irs::httpfs::azure
