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

#include <cstddef>
#include <string_view>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace sdb::connector {

inline constexpr std::string_view kDevStdin = "/dev/stdin";
inline constexpr std::string_view kDevStdout = "/dev/stdout";

class CopyOutput {
 public:
  virtual ~CopyOutput() = default;

  virtual size_t Write(std::string_view bytes) = 0;
};

class SereneDBCopyFileSystem final : public duckdb::FileSystem {
 public:
  std::string GetName() const final { return "SereneDBCopyFileSystem"; }

  bool CanHandleFile(const std::string& fpath) final {
    return fpath == kDevStdin || fpath == kDevStdout;
  }
  bool IsPipe(const std::string& filename,
              duckdb::optional_ptr<duckdb::FileOpener> opener) final {
    return filename == kDevStdin || filename == kDevStdout;
  }

  std::unique_ptr<duckdb::FileHandle> OpenFile(
    const std::string& path, duckdb::FileOpenFlags flags,
    duckdb::optional_ptr<duckdb::FileOpener> opener) final;

  int64_t Read(duckdb::FileHandle& handle, void* buffer,
               int64_t nr_bytes) final;
  void Read(duckdb::FileHandle& handle, void* buffer, int64_t nr_bytes,
            duckdb::idx_t location) final;

  int64_t Write(duckdb::FileHandle& handle, void* buffer,
                int64_t nr_bytes) final;
  void Write(duckdb::FileHandle& handle, void* buffer, int64_t nr_bytes,
             duckdb::idx_t location) final;

  duckdb::FileExistence TryFileExists(
    const std::string& filename,
    duckdb::optional_ptr<duckdb::FileOpener> opener,
    duckdb::optional_ptr<irs::pg::SqlErrorData> error) final;
  irs::TrackedVector<duckdb::OpenFileInfo> Glob(
    const std::string& path, duckdb::FileOpener* opener) final;

  int64_t GetFileSize(duckdb::FileHandle& handle) final;
  bool CanSeek() final { return false; }
  bool OnDiskFile(duckdb::FileHandle& handle) final { return false; }
  bool WritesMayBlock(duckdb::FileHandle& handle) final { return false; }
  void FileSync(duckdb::FileHandle& handle) final {}
  duckdb::timestamp_t GetLastModifiedTime(duckdb::FileHandle& handle) final {
    return duckdb::timestamp_t(0);
  }
  void Seek(duckdb::FileHandle& handle, duckdb::idx_t location) final;
  void Reset(duckdb::FileHandle& handle) final;
  duckdb::idx_t SeekPosition(duckdb::FileHandle& handle) final { return 0; }
  duckdb::FileType GetFileType(duckdb::FileHandle& handle) final {
    return duckdb::FileType::FILE_TYPE_FIFO;
  }
};

}  // namespace sdb::connector
