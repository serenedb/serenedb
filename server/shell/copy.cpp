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

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/opener.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/shell/state.hpp"

namespace duckdb_shell {
namespace {

constexpr const char* COPY_STDIN_PATH = "/dev/stdin";
constexpr const char* COPY_STDOUT_PATH = "/dev/stdout";

class CopyStreamHandle : public duckdb::FileHandle {
 public:
  CopyStreamHandle(duckdb::FileSystem& file_system, const std::string& path,
                   duckdb::FileOpenFlags flags)
    : FileHandle(file_system, path, std::move(flags)),
      input(path == COPY_STDIN_PATH) {}

  void Close() override {}

  bool input;
};

ShellState& CopyShell() {
  auto state = ShellState::GetReference();
  if (!state) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("COPY STDIN and STDOUT need a running shell"));
  }
  return *state;
}

class ShellCopyFileSystem : public duckdb::FileSystem {
 public:
  std::string GetName() const override { return "ShellCopyFileSystem"; }

  bool CanHandleFile(const std::string& path) override {
    if (path == COPY_STDOUT_PATH) {
      return true;
    }
    if (path != COPY_STDIN_PATH) {
      return false;
    }
    auto state = ShellState::GetReference();
    return !state || !state->CopyInputIsFile();
  }

  bool IsPipe(const std::string& path,
              optional_ptr<duckdb::FileOpener> opener) override {
    return CanHandleFile(path);
  }

  std::unique_ptr<duckdb::FileHandle> OpenFile(
    const std::string& path, duckdb::FileOpenFlags flags,
    optional_ptr<duckdb::FileOpener> opener) override {
    if (!CanHandleFile(path)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Cannot open \"", path, "\""));
    }
    return std::make_unique<CopyStreamHandle>(*this, path, flags);
  }

  int64_t Read(duckdb::FileHandle& handle, void* buffer,
               int64_t nr_bytes) override {
    if (!irs::utils::downCast<CopyStreamHandle>(handle).input) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Cannot read from \"", handle.path, "\""));
    }
    auto read = CopyShell().ReadCopyData(static_cast<char*>(buffer),
                                         duckdb::NumericCast<idx_t>(nr_bytes));
    return duckdb::NumericCast<int64_t>(read);
  }

  void Read(duckdb::FileHandle& handle, void* buffer, int64_t nr_bytes,
            idx_t location) override {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cannot read \"", handle.path, "\" at a position"));
  }

  int64_t Write(duckdb::FileHandle& handle, void* buffer,
                int64_t nr_bytes) override {
    if (irs::utils::downCast<CopyStreamHandle>(handle).input) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Cannot write to \"", handle.path, "\""));
    }
    CopyShell().WriteCopyData(static_cast<const char*>(buffer),
                              duckdb::NumericCast<idx_t>(nr_bytes));
    return nr_bytes;
  }

  void Write(duckdb::FileHandle& handle, void* buffer, int64_t nr_bytes,
             idx_t location) override {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Cannot write \"", handle.path, "\" at a position"));
  }

  duckdb::FileExistence TryFileExists(
    const std::string& path, optional_ptr<duckdb::FileOpener> opener,
    optional_ptr<irs::pg::SqlErrorData> error) override {
    return CanHandleFile(path) ? duckdb::FileExistence::EXISTS
                               : duckdb::FileExistence::MISSING;
  }

  bool TryRemoveFile(const std::string& path,
                     optional_ptr<duckdb::FileOpener> opener) override {
    return false;
  }

  irs::TrackedVector<duckdb::OpenFileInfo> Glob(
    const std::string& path, duckdb::FileOpener* opener) override {
    irs::TrackedVector<duckdb::OpenFileInfo> result;
    if (CanHandleFile(path)) {
      result.emplace_back(path);
    }
    return result;
  }

  int64_t GetFileSize(duckdb::FileHandle& handle) override { return 0; }

  duckdb::timestamp_t GetLastModifiedTime(duckdb::FileHandle& handle) override {
    return duckdb::timestamp_t(0);
  }

  duckdb::FileType GetFileType(duckdb::FileHandle& handle) override {
    return duckdb::FileType::FILE_TYPE_FIFO;
  }

  bool CanSeek() override { return false; }

  bool OnDiskFile(duckdb::FileHandle& handle) override { return false; }

  void FileSync(duckdb::FileHandle& handle) override {}

  void Seek(duckdb::FileHandle& handle, idx_t location) override {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cannot seek in \"", handle.path, "\""));
  }

  void Reset(duckdb::FileHandle& handle) override {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cannot reset \"", handle.path, "\""));
  }

  idx_t SeekPosition(duckdb::FileHandle& handle) override { return 0; }
};

}  // namespace

std::unique_ptr<duckdb::FileSystem> MakeCopyFileSystem() {
  return std::make_unique<ShellCopyFileSystem>();
}

}  // namespace duckdb_shell
