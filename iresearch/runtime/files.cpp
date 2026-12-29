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

#include "iresearch/runtime/files.hpp"

#include <absl/cleanup/cleanup.h>

#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/cache/external_file_cache_util.hpp"
#include "iresearch/io/files/memory_file_system.hpp"
#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/io/files/path.hpp"
#include "iresearch/io/files/virtual_file_system.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

Logger& RuntimeFileOpener::GetLogger() const {
  return irs::Runtime::Get().Logs().GlobalLogger();
}

SettingLookupResult RuntimeFileOpener::TryGetCurrentSetting(
  const Identifier& key, Value& result) {
  return irs::Runtime::Get().Config().TryGetCurrentSetting(key, result);
}

FileSystem& RuntimeFileSystem::GetFileSystem() const {
  return *irs::Runtime::Get().Config().file_system;
}

bool RuntimeFileSystem::IsRemote(std::string_view path) {
  return !path.starts_with(MemoryFileSystem::PREFIX) && Path::IsRemote(path);
}

void RuntimeFileSystem::ForgetRemoteFile(const std::string& path) {
  if (IsRemote(path)) {
    irs::Runtime::Get().FileCache().ForgetFile(path);
  }
}

std::shared_ptr<InputFile> RuntimeFileSystem::OpenBlockFile(
  const std::string& path, optional_ptr<const WrittenFile> written) {
  if (!IsRemote(path)) {
    return OpenerFileSystem::OpenBlockFile(path, written);
  }
  auto& cache = irs::Runtime::Get().FileCache();
  const auto flags =
    FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_PARALLEL_ACCESS;
  OpenFileInfo file(path);
  file.extended_info = std::make_shared<ExtendedOpenFileInfo>();
  auto& options = file.extended_info->options;
  options.emplace("validate_external_file_cache", Value::BOOLEAN(false));
  ExternalFileCacheFileInfo known;
  bool versioned =
    cache.TryGetFile(path, known) && !known.validation.version_tag.empty();
  if (!versioned && written && !written->version_tag.empty()) {
    known = ExternalFileCacheFileInfo();
    known.validation.file_size = written->size;
    known.validation.version_tag = written->version_tag;
    known.recorded = written->recorded;
    versioned = true;
  }
  if (versioned) {
    if (known.recorded) {
      options.emplace("recorded_version", Value::BOOLEAN(true));
    }
    file.extended_info->file_size = known.validation.file_size;
    file.extended_info->etag = known.validation.version_tag;
    file.extended_info->last_modified = known.validation.last_modified;
    return cache.OpenFile(path, known, false, OpenFile(file, flags));
  }
  const auto observed_at = Timestamp::GetCurrentTimestamp();
  std::shared_ptr<FileHandle> handle = OpenFile(file, flags);
  ExternalFileCacheFileInfo info;
  info.validation = ExternalFileCacheUtil::GetValidationInfo(handle->Stats());
  info.validation.observed_at = observed_at;
  info.can_seek = handle->CanSeek();
  info.on_disk = handle->OnDiskFile();
  return cache.OpenFile(path, info, false, std::move(handle));
}

namespace {

//! The remote files being written and the bytes written to them
std::atomic<idx_t> pending_upload_files{0};
std::atomic<idx_t> pending_upload_bytes{0};

class HeldBlock final : public FileWriteHold {
 public:
  explicit HeldBlock(FilePin pin_p) : pin(std::move(pin_p)) {}

 private:
  FilePin pin;
};

//! Uploads a remote file. With [file] it keeps the bytes in the cache blocks
//! they are written into, which the file's readers read once it closes; a
//! window that gets no block uploads its bytes without the cache, as does the
//! rest of the file
class RemoteFileWriter final : public FileWriter {
 public:
  RemoteFileWriter(std::unique_ptr<FileHandle> handle_p,
                   std::shared_ptr<InputFile> file)
    : handle(std::move(handle_p)) {
    if (file) {
      appender.emplace(std::move(file));
    }
    pending_upload_files.fetch_add(1, std::memory_order_relaxed);
  }
  ~RemoteFileWriter() override { RemoteFileWriter::Abort(); }

  FileWriteWindow Window() override {
    if (appender) {
      try {
        SDB_IF_FAILURE("remote_write_cache_block") {
          if (appender->Size() > 0) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_OUT_OF_MEMORY),
              ERR_MSG("Injected failure to get an external file cache block",
                      irs::pg::kOutOfMemoryAdvice));
          }
        }
        window = appender->Window();
        return window;
      } catch (const irs::InsufficientResources&) {
        appender->Abandon();
        appender.reset();
      }
    }
    if (!buffer) {
      buffer = std::make_unique_for_overwrite<data_t[]>(
        ExternalFileCache::DEFAULT_BLOCK_SIZE);
    }
    window = {buffer.get(), ExternalFileCache::DEFAULT_BLOCK_SIZE};
    return window;
  }

  void Commit(idx_t nr_bytes, uint32_t crc32c) override {
    D_ASSERT(nr_bytes <= window.size);
    if (nr_bytes == 0) {
      return;
    }
    if (appender) {
      handle->file_system.WriteHeld(
        *handle, window.data, nr_bytes, size, crc32c,
        std::make_unique<HeldBlock>(appender->ShareWindow(nr_bytes)));
      appender->Commit(nr_bytes);
    } else {
      handle->Write(QueryContext(), window.data, nr_bytes, size);
    }
    Written(nr_bytes);
    window = {window.data + nr_bytes, window.size - nr_bytes};
  }

  bool Append(const_data_ptr_t data, idx_t nr_bytes) override {
    if (appender) {
      return false;
    }
    handle->Write(QueryContext(), const_cast<data_ptr_t>(data), nr_bytes,
                  size);  // NOLINT: wrong API in Write
    Written(nr_bytes);
    return true;
  }

  std::string Close() override {
    if (!handle) {
      return {};
    }
    handle->Close();
    auto& fs = handle->file_system;
    auto version_tag = fs.GetVersionTag(*handle);
    if (appender) {
      try {
        appender->Finish(version_tag, fs.GetLastModifiedTime(*handle));
      } catch (std::exception&) {
        appender->Abandon();
      }
      appender.reset();
    }
    Finished();
    return version_tag;
  }

  void Abort() noexcept override {
    if (!handle) {
      return;
    }
    try {
      if (appender) {
        appender->Abandon();
      }
    } catch (std::exception&) {  // NOLINT
    }
    appender.reset();
    try {
      handle->AbortWrite();
    } catch (std::exception&) {  // NOLINT
    }
    Finished();
  }

 private:
  void Written(idx_t nr_bytes) {
    size += nr_bytes;
    pending_upload_bytes.fetch_add(nr_bytes, std::memory_order_relaxed);
  }
  //! The upload ended, completed or not
  void Finished() noexcept {
    handle.reset();
    pending_upload_files.fetch_sub(1, std::memory_order_relaxed);
    pending_upload_bytes.fetch_sub(size, std::memory_order_relaxed);
  }

 private:
  std::unique_ptr<FileHandle> handle;
  std::optional<ExternalFileCacheAppender> appender;
  //! The window of a write that got no block
  std::unique_ptr<data_t[]> buffer;
  FileWriteWindow window;
  idx_t size = 0;
};

}  // namespace

std::unique_ptr<FileWriter> RuntimeFileSystem::OpenFileWriter(
  const std::string& path, optional_ptr<FileOpener> opener) {
  if (!IsRemote(path)) {
    return OpenerFileSystem::OpenFileWriter(path, opener);
  }
  auto handle = OpenFile(
    path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
  auto& cache = irs::Runtime::Get().FileCache();
  std::shared_ptr<InputFile> cached;
  if (cache.IsEnabled()) {
    cached = cache.CreateWrittenFile(path);
  }
  return std::make_unique<RemoteFileWriter>(std::move(handle),
                                            std::move(cached));
}

PendingUploads RuntimeFileSystem::GetPendingUploads() {
  return {pending_upload_files.load(std::memory_order_relaxed),
          pending_upload_bytes.load(std::memory_order_relaxed)};
}

std::unique_ptr<FileHandle> RuntimeFileSystem::OpenFileExtended(
  const OpenFileInfo& file, FileOpenFlags flags,
  optional_ptr<FileOpener> opener) {
  if (flags.OpenForWriting()) {
    ForgetRemoteFile(file.path);
  }
  return OpenerFileSystem::OpenFileExtended(file, flags, opener);
}

void RuntimeFileSystem::MoveFile(const std::string& source,
                                 const std::string& target,
                                 optional_ptr<FileOpener> opener) {
  OpenerFileSystem::MoveFile(source, target, opener);
  ForgetRemoteFile(source);
  ForgetRemoteFile(target);
}

void RuntimeFileSystem::CopyFile(const std::string& source,
                                 const std::string& target,
                                 optional_ptr<FileOpener> opener) {
  OpenerFileSystem::CopyFile(source, target, opener);
  ForgetRemoteFile(target);
}

void RuntimeFileSystem::RemoveFile(const std::string& filename,
                                   optional_ptr<FileOpener> opener) {
  OpenerFileSystem::RemoveFile(filename, opener);
  ForgetRemoteFile(filename);
}

bool RuntimeFileSystem::TryRemoveFile(const std::string& filename,
                                      optional_ptr<FileOpener> opener) {
  if (!OpenerFileSystem::TryRemoveFile(filename, opener)) {
    return false;
  }
  ForgetRemoteFile(filename);
  return true;
}

void RuntimeFileSystem::RemoveFiles(std::span<const std::string> filenames,
                                    optional_ptr<FileOpener> opener) {
  // a removal that fails part way has removed some of the files: their cached
  // blocks go either way
  absl::Cleanup forget = [&] {
    for (const auto& filename : filenames) {
      ForgetRemoteFile(filename);
    }
  };
  OpenerFileSystem::RemoveFiles(filenames, opener);
}

bool RuntimeFileSystem::RemoveDirectoryExtended(
  const std::string& directory, const RemoveDirectoryOptions& options,
  optional_ptr<FileOpener> opener) {
  const auto removed =
    OpenerFileSystem::RemoveDirectoryExtended(directory, options, opener);
  if (IsRemote(directory)) {
    irs::Runtime::Get().FileCache().ForgetDirectory(directory);
  }
  return removed;
}

static FileSystem& ResolveLocalFileSystem(std::unique_ptr<FileSystem>& owned) {
  auto& vfs =
    static_cast<VirtualFileSystem&>(*irs::Runtime::Get().Config().file_system);
  auto& default_fs = vfs.GetDefaultFileSystem();
  if (default_fs.IsLocalFileSystem()) {
    return default_fs;
  }
  owned = std::make_unique<LocalFileSystem>();
  return *owned;
}

RuntimeLocalFileSystem::RuntimeLocalFileSystem()
  : local_fs(ResolveLocalFileSystem(owned_file_system)) {}

FileSystem& RuntimeLocalFileSystem::GetFileSystem() const { return local_fs; }

}  // namespace duckdb
